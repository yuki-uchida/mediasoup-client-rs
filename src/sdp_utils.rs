//! SDP helpers ported from mediasoup-client's handlers/sdp/commonUtils.ts.

use crate::error::{Error, Result};
use crate::ortc::{
    codec_capability_kind, codec_capability_parameters_mut, codec_capability_rtcp_feedback_mut,
};
use mediasoup_types::data_structures::{DtlsFingerprint, DtlsParameters, DtlsRole};
use mediasoup_types::rtp_parameters::{
    MediaKind, MimeType, RtcpFeedback, RtpCapabilities, RtpCodecCapability,
    RtpCodecParametersParameters, RtpCodecParametersParametersValue, RtpHeaderExtension,
    RtpHeaderExtensionDirection, RtpHeaderExtensionUri,
};
use std::collections::HashMap;
use std::num::{NonZeroU8, NonZeroU32};
use std::str::FromStr;

/// Simulcast declaration from a local SDP offer.
#[derive(Debug, Clone, Default)]
pub(crate) struct SimulcastOffer {
    pub list: String,
    pub rids: Vec<String>,
}

/// The parts of a local SDP offer media section needed to build its answer.
#[derive(Debug, Clone)]
pub(crate) struct OfferMediaSectionInfo {
    pub mid: String,
    pub kind: MediaKind,
    pub extmap_uris: Vec<String>,
    pub extmap_allow_mixed: bool,
    pub simulcast: Option<SimulcastOffer>,
    pub cname: Option<String>,
    pub msid: Option<String>,
}

/// Extracts the media section with the given MID from a local SDP offer.
pub(crate) fn parse_offer_media_section(sdp: &str, mid: &str) -> Result<OfferMediaSectionInfo> {
    let mut session_extmap_allow_mixed = false;
    let mut sections: Vec<(String, Vec<&str>)> = Vec::new();
    let mut current: Option<(String, Vec<&str>)> = None;

    for raw_line in sdp.lines() {
        let line = raw_line.trim_end_matches('\r').trim();
        if let Some(rest) = line.strip_prefix("m=") {
            if let Some(section) = current.take() {
                sections.push(section);
            }
            let media_type = rest.split_whitespace().next().unwrap_or("").to_owned();
            current = Some((media_type, Vec::new()));
        } else if let Some(section) = current.as_mut() {
            section.1.push(line);
        } else if line == "a=extmap-allow-mixed" {
            session_extmap_allow_mixed = true;
        }
    }
    if let Some(section) = current {
        sections.push(section);
    }

    let Some((media_type, lines)) = sections.into_iter().find(|(_, lines)| {
        lines
            .iter()
            .any(|line| line.strip_prefix("a=mid:") == Some(mid))
    }) else {
        return Err(Error::Sdp(format!(
            "no media section found with mid '{mid}'"
        )));
    };

    let kind = match media_type.as_str() {
        "audio" => MediaKind::Audio,
        "video" => MediaKind::Video,
        other => {
            return Err(Error::Sdp(format!(
                "unsupported media section type '{other}'"
            )));
        }
    };

    let mut info = OfferMediaSectionInfo {
        mid: mid.to_owned(),
        kind,
        extmap_uris: Vec::new(),
        extmap_allow_mixed: session_extmap_allow_mixed,
        simulcast: None,
        cname: None,
        msid: None,
    };
    let mut simulcast_list: Option<String> = None;
    let mut simulcast_rids: Vec<String> = Vec::new();

    for line in lines {
        if line == "a=extmap-allow-mixed" {
            info.extmap_allow_mixed = true;
        } else if let Some(rest) = line.strip_prefix("a=extmap:") {
            let mut tokens = rest.split_whitespace();
            let _id = tokens.next();
            if let Some(uri) = tokens.next()
                && !uri.contains("encrypt-uri")
            {
                info.extmap_uris.push(uri.to_owned());
            }
        } else if let Some(rest) = line.strip_prefix("a=ssrc:") {
            if let Some((_, attribute)) = rest.split_once(' ')
                && let Some((key, value)) = attribute.split_once(':')
                && key == "cname"
                && info.cname.is_none()
            {
                info.cname = Some(value.to_owned());
            }
        } else if let Some(rest) = line.strip_prefix("a=msid:") {
            if info.msid.is_none() {
                info.msid = Some(rest.trim().to_owned());
            }
        } else if let Some(rest) = line.strip_prefix("a=simulcast:") {
            let mut tokens = rest.split_whitespace();
            while let Some(token) = tokens.next() {
                if token == "send" {
                    simulcast_list = tokens.next().map(str::to_owned);
                    break;
                }
            }
        } else if let Some(rest) = line.strip_prefix("a=rid:") {
            let mut tokens = rest.split_whitespace();
            if let Some(id) = tokens.next()
                && tokens.next() == Some("send")
            {
                simulcast_rids.push(id.to_owned());
            }
        }
    }

    if let Some(list) = simulcast_list {
        info.simulcast = Some(SimulcastOffer {
            list,
            rids: simulcast_rids,
        });
    }

    Ok(info)
}

/// Formats codec parameters as an SDP fmtp config string.
pub(crate) fn format_parameters(params: &RtpCodecParametersParameters) -> String {
    let mut parts = Vec::new();
    for (key, value) in params.iter() {
        let value = match value {
            RtpCodecParametersParametersValue::String(value) => value.to_string(),
            RtpCodecParametersParametersValue::Number(value) => value.to_string(),
        };
        parts.push(format!("{key}={value}"));
    }
    parts.join(";")
}

fn parse_parameters(config: &str) -> RtpCodecParametersParameters {
    let mut parameters = RtpCodecParametersParameters::default();
    for token in config.split(';') {
        let token = token.trim();
        if token.is_empty() {
            continue;
        }
        let (key, value) = token.split_once('=').unwrap_or((token, ""));
        let value = if key == "profile-level-id" {
            RtpCodecParametersParametersValue::String(value.to_owned().into())
        } else if let Ok(number) = value.parse::<u32>() {
            RtpCodecParametersParametersValue::Number(number)
        } else {
            RtpCodecParametersParametersValue::String(value.to_owned().into())
        };
        parameters.insert(key.to_owned(), value);
    }
    parameters
}

/// Extracts RTP capabilities from the given SDP.
///
/// BUNDLE is assumed, as per spec all media sections in the SDP must share
/// the same ids for codecs and RTP extensions.
pub(crate) fn extract_rtp_capabilities(sdp: &str) -> RtpCapabilities {
    let mut capabilities = RtpCapabilities::default();
    let mut codecs_map: HashMap<u8, usize> = HashMap::new();

    let mut sections: Vec<(String, Vec<&str>)> = Vec::new();
    let mut current: Option<(String, Vec<&str>)> = None;

    for raw_line in sdp.lines() {
        let line = raw_line.trim_end_matches('\r').trim();
        if let Some(rest) = line.strip_prefix("m=") {
            if let Some(section) = current.take() {
                sections.push(section);
            }
            let media_type = rest.split_whitespace().next().unwrap_or("").to_owned();
            current = Some((media_type, Vec::new()));
        } else if let Some(section) = current.as_mut() {
            section.1.push(line);
        }
    }
    if let Some(section) = current {
        sections.push(section);
    }

    for (media_type, lines) in sections {
        let kind = match media_type.as_str() {
            "audio" => MediaKind::Audio,
            "video" => MediaKind::Video,
            _ => continue,
        };

        for line in &lines {
            let Some(rest) = line.strip_prefix("a=rtpmap:") else {
                continue;
            };
            let mut parts = rest.split_whitespace();
            let Some(payload_token) = parts.next() else {
                continue;
            };
            let Some(encoding) = parts.next() else {
                continue;
            };
            let Ok(payload_type) = payload_token.parse::<u8>() else {
                continue;
            };
            let mut encoding_parts = encoding.split('/');
            let Some(codec_name) = encoding_parts.next() else {
                continue;
            };
            let Some(clock_rate) = encoding_parts
                .next()
                .and_then(|value| value.parse::<u32>().ok())
            else {
                continue;
            };
            let Some(clock_rate) = NonZeroU32::new(clock_rate) else {
                continue;
            };
            let channels = encoding_parts
                .next()
                .and_then(|value| value.parse::<u8>().ok());
            let mime_type = format!("{media_type}/{codec_name}");
            let Ok(mime_type) = MimeType::from_str(&mime_type) else {
                continue;
            };
            let codec = match mime_type {
                MimeType::Audio(mime_type) => {
                    let channels = channels
                        .and_then(NonZeroU8::new)
                        .unwrap_or_else(|| NonZeroU8::new(1).expect("nonzero"));
                    RtpCodecCapability::Audio {
                        mime_type,
                        preferred_payload_type: Some(payload_type),
                        clock_rate,
                        channels,
                        parameters: RtpCodecParametersParameters::default(),
                        rtcp_feedback: Vec::new(),
                    }
                }
                MimeType::Video(mime_type) => RtpCodecCapability::Video {
                    mime_type,
                    preferred_payload_type: Some(payload_type),
                    clock_rate,
                    parameters: RtpCodecParametersParameters::default(),
                    rtcp_feedback: Vec::new(),
                },
            };
            if let Some(&index) = codecs_map.get(&payload_type) {
                capabilities.codecs[index] = codec;
            } else {
                codecs_map.insert(payload_type, capabilities.codecs.len());
                capabilities.codecs.push(codec);
            }
        }

        for line in &lines {
            if let Some(rest) = line.strip_prefix("a=fmtp:") {
                let Some((payload_token, config)) = rest.split_once(' ') else {
                    continue;
                };
                let Ok(payload_type) = payload_token.parse::<u8>() else {
                    continue;
                };
                let Some(&index) = codecs_map.get(&payload_type) else {
                    continue;
                };
                *codec_capability_parameters_mut(&mut capabilities.codecs[index]) =
                    parse_parameters(config);
            } else if let Some(rest) = line.strip_prefix("a=rtcp-fb:") {
                let tokens: Vec<&str> = rest.split_whitespace().collect();
                if tokens.len() < 2 {
                    continue;
                }
                let payload_token = tokens[0];
                let feedback_type = tokens[1];
                let feedback_parameter = tokens[2..].join(" ");
                let feedback =
                    RtcpFeedback::from_type_parameter(feedback_type, &feedback_parameter)
                        .unwrap_or(RtcpFeedback::Unsupported);
                if payload_token == "*" {
                    for codec in &mut capabilities.codecs {
                        if codec_capability_kind(codec) == kind && !is_rtx_capability(codec) {
                            codec_capability_rtcp_feedback_mut(codec).push(feedback);
                        }
                    }
                } else if let Ok(payload_type) = payload_token.parse::<u8>()
                    && let Some(&index) = codecs_map.get(&payload_type)
                {
                    codec_capability_rtcp_feedback_mut(&mut capabilities.codecs[index])
                        .push(feedback);
                }
            } else if let Some(rest) = line.strip_prefix("a=extmap:") {
                if rest.contains("encrypt-uri") {
                    continue;
                }
                let mut tokens = rest.split_whitespace();
                let Some(id_token) = tokens.next() else {
                    continue;
                };
                let Some(uri_token) = tokens.next() else {
                    continue;
                };
                let Some(id) = id_token
                    .split('/')
                    .next()
                    .and_then(|value| value.parse::<u16>().ok())
                else {
                    continue;
                };
                let Ok(uri) = RtpHeaderExtensionUri::from_str(uri_token) else {
                    continue;
                };
                let extension = RtpHeaderExtension {
                    kind,
                    uri,
                    preferred_id: id,
                    preferred_encrypt: false,
                    direction: RtpHeaderExtensionDirection::SendRecv,
                };
                if let Some(existing) = capabilities
                    .header_extensions
                    .iter_mut()
                    .find(|ext| ext.kind == kind && ext.preferred_id == id)
                {
                    *existing = extension;
                } else {
                    capabilities.header_extensions.push(extension);
                }
            }
        }
    }

    capabilities
}

fn is_rtx_capability(codec: &RtpCodecCapability) -> bool {
    matches!(
        codec.mime_type(),
        MimeType::Audio(mediasoup_types::rtp_parameters::MimeTypeAudio::Rtx)
            | MimeType::Video(mediasoup_types::rtp_parameters::MimeTypeVideo::Rtx)
    )
}

/// Extracts DTLS parameters from the given SDP.
pub(crate) fn extract_dtls_parameters(sdp: &str) -> Result<DtlsParameters> {
    let mut setup: Option<&str> = None;
    let mut fingerprint: Option<&str> = None;

    for raw_line in sdp.lines() {
        let line = raw_line.trim_end_matches('\r').trim();
        if setup.is_none()
            && let Some(rest) = line.strip_prefix("a=setup:")
        {
            setup = Some(rest.trim());
        }
        if fingerprint.is_none()
            && let Some(rest) = line.strip_prefix("a=fingerprint:")
        {
            fingerprint = Some(rest.trim());
        }
    }

    let Some(setup) = setup else {
        return Err(Error::Sdp(
            "no a=setup found at SDP session or media level".to_owned(),
        ));
    };
    let Some(fingerprint) = fingerprint else {
        return Err(Error::Sdp(
            "no a=fingerprint found at SDP session or media level".to_owned(),
        ));
    };

    let role = match setup.to_ascii_lowercase().as_str() {
        "active" => DtlsRole::Client,
        "passive" => DtlsRole::Server,
        "actpass" => DtlsRole::Auto,
        _ => {
            return Err(Error::Sdp(format!("invalid a=setup value '{setup}'")));
        }
    };

    let mut fingerprint_parts = fingerprint.split_whitespace();
    let Some(algorithm) = fingerprint_parts.next() else {
        return Err(Error::Sdp("invalid a=fingerprint value".to_owned()));
    };
    let Some(value) = fingerprint_parts.next() else {
        return Err(Error::Sdp("invalid a=fingerprint value".to_owned()));
    };

    Ok(DtlsParameters {
        role,
        fingerprints: vec![parse_fingerprint(algorithm, value)?],
    })
}

fn parse_fingerprint(algorithm: &str, value: &str) -> Result<DtlsFingerprint> {
    let bytes: Vec<u8> = value
        .split(':')
        .map(|part| u8::from_str_radix(part.trim(), 16))
        .collect::<std::result::Result<Vec<u8>, _>>()
        .map_err(|error| Error::Sdp(format!("invalid DTLS fingerprint: {error}")))?;

    fn into_fixed<const N: usize>(bytes: &[u8], algorithm: &str) -> Result<[u8; N]> {
        bytes
            .try_into()
            .map_err(|_| Error::Sdp(format!("invalid {algorithm} fingerprint length")))
    }

    match algorithm.to_ascii_lowercase().as_str() {
        "sha-1" => Ok(DtlsFingerprint::Sha1 {
            value: into_fixed(&bytes, algorithm)?,
        }),
        "sha-224" => Ok(DtlsFingerprint::Sha224 {
            value: into_fixed(&bytes, algorithm)?,
        }),
        "sha-256" => Ok(DtlsFingerprint::Sha256 {
            value: into_fixed(&bytes, algorithm)?,
        }),
        "sha-384" => Ok(DtlsFingerprint::Sha384 {
            value: into_fixed(&bytes, algorithm)?,
        }),
        "sha-512" => Ok(DtlsFingerprint::Sha512 {
            value: into_fixed(&bytes, algorithm)?,
        }),
        _ => Err(Error::Sdp(format!(
            "unsupported DTLS fingerprint algorithm '{algorithm}'"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_codecs_extensions_and_feedback() {
        let sdp = "v=0\r\n\
o=- 1 2 IN IP4 127.0.0.1\r\n\
s=-\r\n\
t=0 0\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n\
a=rtpmap:111 opus/48000/2\r\n\
a=fmtp:111 minptime=10;useinbandfec=1\r\n\
a=rtcp-fb:111 transport-cc\r\n\
a=extmap:1 urn:ietf:params:rtp-hdrext:sdes:mid\r\n\
m=video 9 UDP/TLS/RTP/SAVPF 102 103\r\n\
a=rtpmap:102 H264/90000\r\n\
a=fmtp:102 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f\r\n\
a=rtcp-fb:102 nack\r\n\
a=rtcp-fb:102 nack pli\r\n\
a=rtpmap:103 rtx/90000\r\n\
a=fmtp:103 apt=102\r\n\
a=extmap:1 urn:ietf:params:rtp-hdrext:sdes:mid\r\n";

        let capabilities = extract_rtp_capabilities(sdp);
        assert_eq!(capabilities.codecs.len(), 3);
        let opus = &capabilities.codecs[0];
        assert_eq!(opus.preferred_payload_type(), Some(111));
        assert_eq!(
            opus.parameters().get("minptime"),
            Some(&RtpCodecParametersParametersValue::Number(10))
        );
        let h264 = &capabilities.codecs[1];
        assert_eq!(h264.preferred_payload_type(), Some(102));
        assert_eq!(
            h264.parameters().get("profile-level-id"),
            Some(&RtpCodecParametersParametersValue::String("42e01f".into()))
        );
        assert_eq!(h264.rtcp_feedback().len(), 2);
        let rtx = &capabilities.codecs[2];
        assert!(is_rtx_capability(rtx));
        assert_eq!(
            rtx.parameters().get("apt"),
            Some(&RtpCodecParametersParametersValue::Number(102))
        );
        assert_eq!(capabilities.header_extensions.len(), 2);
    }

    #[test]
    fn extracts_dtls_parameters() {
        let sdp = "v=0\r\n\
a=fingerprint:sha-256 00:01:02:03:04:05:06:07:08:09:0A:0B:0C:0D:0E:0F:10:11:12:13:14:15:16:17:18:19:1A:1B:1C:1D:1E:1F\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n\
a=setup:passive\r\n";
        let parameters = extract_dtls_parameters(sdp).unwrap();
        assert_eq!(parameters.role, DtlsRole::Server);
        assert_eq_fingerprint(&parameters.fingerprints[0]);
    }

    #[test]
    fn parses_offer_media_section_with_simulcast() {
        let sdp = "v=0\r\n\
a=extmap-allow-mixed\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n\
a=mid:0\r\n\
m=video 9 UDP/TLS/RTP/SAVPF 102\r\n\
a=mid:1\r\n\
a=msid:stream track\r\n\
a=ssrc:1234 cname:my-cname\r\n\
a=extmap:1 urn:ietf:params:rtp-hdrext:sdes:mid\r\n\
a=extmap:2 urn:ietf:params:rtp-hdrext:sdes:rtp-stream-id\r\n\
a=rid:r0 send\r\n\
a=rid:r1 send\r\n\
a=simulcast:send r0;r1\r\n";

        let info = parse_offer_media_section(sdp, "1").unwrap();
        assert_eq!(info.kind, MediaKind::Video);
        assert!(info.extmap_allow_mixed);
        assert_eq!(
            info.extmap_uris,
            vec![
                "urn:ietf:params:rtp-hdrext:sdes:mid".to_owned(),
                "urn:ietf:params:rtp-hdrext:sdes:rtp-stream-id".to_owned(),
            ]
        );
        assert_eq!(info.cname.as_deref(), Some("my-cname"));
        assert_eq!(info.msid.as_deref(), Some("stream track"));
        let simulcast = info.simulcast.unwrap();
        assert_eq!(simulcast.list, "r0;r1");
        assert_eq!(simulcast.rids, vec!["r0".to_owned(), "r1".to_owned()]);
        assert!(parse_offer_media_section(sdp, "9").is_err());
    }

    fn assert_eq_fingerprint(fingerprint: &DtlsFingerprint) {
        assert_eq!(
            fingerprint.value_string(),
            "00:01:02:03:04:05:06:07:08:09:0A:0B:0C:0D:0E:0F:10:11:12:13:14:15:16:17:18:19:1A:1B:1C:1D:1E:1F"
        );
    }
}
