//! ORTC capability and parameter matching, ported from mediasoup-client's ortc.ts.

use crate::error::{Error, Result};
use h264_profile_level_id::ProfileLevelId;
use mediasoup_types::rtp_parameters::{
    MediaKind, MimeType, MimeTypeAudio, MimeTypeVideo, RtcpFeedback, RtpCapabilities,
    RtpCodecCapability, RtpCodecParameters, RtpCodecParametersParameters,
    RtpCodecParametersParametersValue, RtpHeaderExtension, RtpHeaderExtensionDirection,
    RtpParameters,
};

/// Extended RTP capabilities for sending and receiving.
#[derive(Debug, Clone, Default)]
pub(crate) struct ExtendedRtpCapabilities {
    pub codecs: Vec<ExtendedRtpCodecCapability>,
    pub header_extensions: Vec<ExtendedRtpHeaderExtension>,
}

/// Extended codec capability with local and remote payload types.
#[derive(Debug, Clone)]
pub(crate) struct ExtendedRtpCodecCapability {
    pub mime_type: MimeType,
    pub local_payload_type: u8,
    pub local_rtx_payload_type: Option<u8>,
    pub remote_payload_type: u8,
    pub remote_rtx_payload_type: Option<u8>,
    pub clock_rate: u32,
    pub channels: Option<u8>,
    pub local_parameters: RtpCodecParametersParameters,
    pub remote_parameters: RtpCodecParametersParameters,
    pub rtcp_feedback: Vec<RtcpFeedback>,
}

/// Extended RTP header extension with send and receive ids.
#[derive(Debug, Clone)]
pub(crate) struct ExtendedRtpHeaderExtension {
    pub kind: MediaKind,
    pub uri: mediasoup_types::rtp_parameters::RtpHeaderExtensionUri,
    pub send_id: u16,
    pub recv_id: u16,
    pub encrypt: bool,
    pub direction: RtpHeaderExtensionDirection,
}

pub(crate) fn codec_capability_kind(codec: &RtpCodecCapability) -> MediaKind {
    match codec {
        RtpCodecCapability::Audio { .. } => MediaKind::Audio,
        RtpCodecCapability::Video { .. } => MediaKind::Video,
    }
}

pub(crate) fn codec_capability_mime(codec: &RtpCodecCapability) -> MimeType {
    codec.mime_type()
}

pub(crate) fn codec_capability_mime_string(codec: &RtpCodecCapability) -> &'static str {
    codec.mime_type().as_str()
}

pub(crate) fn codec_capability_preferred_payload_type(codec: &RtpCodecCapability) -> Option<u8> {
    codec.preferred_payload_type()
}

pub(crate) fn codec_capability_clock_rate(codec: &RtpCodecCapability) -> u32 {
    match codec {
        RtpCodecCapability::Audio { clock_rate, .. } => clock_rate.get(),
        RtpCodecCapability::Video { clock_rate, .. } => clock_rate.get(),
    }
}

pub(crate) fn codec_capability_channels(codec: &RtpCodecCapability) -> Option<u8> {
    match codec {
        RtpCodecCapability::Audio { channels, .. } => Some(channels.get()),
        RtpCodecCapability::Video { .. } => None,
    }
}

pub(crate) fn codec_capability_parameters(
    codec: &RtpCodecCapability,
) -> &RtpCodecParametersParameters {
    codec.parameters()
}

pub(crate) fn codec_capability_parameters_mut(
    codec: &mut RtpCodecCapability,
) -> &mut RtpCodecParametersParameters {
    codec.parameters_mut()
}

pub(crate) fn codec_capability_rtcp_feedback(codec: &RtpCodecCapability) -> &Vec<RtcpFeedback> {
    codec.rtcp_feedback()
}

pub(crate) fn codec_capability_rtcp_feedback_mut(
    codec: &mut RtpCodecCapability,
) -> &mut Vec<RtcpFeedback> {
    match codec {
        RtpCodecCapability::Audio { rtcp_feedback, .. }
        | RtpCodecCapability::Video { rtcp_feedback, .. } => rtcp_feedback,
    }
}

pub(crate) fn codec_parameters_mime_string(codec: &RtpCodecParameters) -> &'static str {
    codec.mime_type().as_str()
}

pub(crate) fn codec_parameters_clock_rate(codec: &RtpCodecParameters) -> u32 {
    codec.clock_rate().get()
}

pub(crate) fn codec_parameters_channels(codec: &RtpCodecParameters) -> Option<u8> {
    match codec {
        RtpCodecParameters::Audio { channels, .. } => Some(channels.get()),
        RtpCodecParameters::Video { .. } => None,
    }
}

pub(crate) fn codec_parameters_parameters(
    codec: &RtpCodecParameters,
) -> &RtpCodecParametersParameters {
    codec.parameters()
}

pub(crate) fn parameter_str<'a>(
    params: &'a RtpCodecParametersParameters,
    key: &str,
) -> Option<&'a str> {
    match params.get(key) {
        Some(RtpCodecParametersParametersValue::String(value)) => Some(value.as_ref()),
        _ => None,
    }
}

pub(crate) fn parameter_u32(params: &RtpCodecParametersParameters, key: &str) -> Option<u32> {
    match params.get(key) {
        Some(RtpCodecParametersParametersValue::Number(value)) => Some(*value),
        _ => None,
    }
}

pub(crate) fn parameter_u8(params: &RtpCodecParametersParameters, key: &str) -> Option<u8> {
    parameter_u32(params, key).and_then(|value| u8::try_from(value).ok())
}

pub(crate) fn remove_parameter(params: &mut RtpCodecParametersParameters, key: &str) {
    if params.get(key).is_none() {
        return;
    }
    let old = std::mem::take(params);
    for (name, value) in old {
        if name.as_ref() != key {
            params.insert(name, value);
        }
    }
}

fn is_rtx_capability(codec: &RtpCodecCapability) -> bool {
    matches!(
        codec_capability_mime(codec),
        MimeType::Audio(MimeTypeAudio::Rtx) | MimeType::Video(MimeTypeVideo::Rtx)
    )
}

/// Validates RTP capabilities.
///
/// mediasoup-types already carries normalized values, so this checks the
/// invariants that mediasoup-client's validator enforces on top of the shape.
pub(crate) fn validate_and_normalize_rtp_capabilities(caps: &RtpCapabilities) -> Result<()> {
    for codec in &caps.codecs {
        if codec.preferred_payload_type().is_none() {
            return Err(Error::RtpCapabilities(
                "missing codec.preferredPayloadType".to_owned(),
            ));
        }
        if let Some(apt) = codec.parameters().get("apt")
            && !matches!(apt, RtpCodecParametersParametersValue::Number(_))
        {
            return Err(Error::RtpCapabilities(
                "invalid codec apt parameter".to_owned(),
            ));
        }
    }
    Ok(())
}

/// Validates RTP parameters.
pub(crate) fn validate_and_normalize_rtp_parameters(params: &RtpParameters) -> Result<()> {
    for codec in &params.codecs {
        if let Some(apt) = codec.parameters().get("apt")
            && !matches!(apt, RtpCodecParametersParametersValue::Number(_))
        {
            return Err(Error::RtpParameters(
                "invalid codec apt parameter".to_owned(),
            ));
        }
    }
    Ok(())
}

/// Generate extended RTP capabilities for receiving and sending.
///
/// Codec order follows the remote capabilities, matching mediasoup-client's
/// default (`preferLocalCodecsOrder: false`).
pub(crate) fn get_extended_rtp_capabilities(
    local_caps: &RtpCapabilities,
    remote_caps: &RtpCapabilities,
) -> ExtendedRtpCapabilities {
    let mut local_codecs = local_caps.codecs.clone();
    let mut remote_codecs = remote_caps.codecs.clone();
    let mut extended = ExtendedRtpCapabilities::default();

    for remote_codec in &mut remote_codecs {
        if is_rtx_capability(remote_codec) {
            continue;
        }
        let mut local_index = None;
        for (index, local_codec) in local_codecs.iter_mut().enumerate() {
            if match_codecs(local_codec, &mut *remote_codec, true, false) {
                local_index = Some(index);
                break;
            }
        }
        let Some(local_index) = local_index else {
            continue;
        };
        if !match_codecs(
            &mut local_codecs[local_index],
            &mut *remote_codec,
            true,
            true,
        ) {
            continue;
        }
        let local_codec = &local_codecs[local_index];
        extended.codecs.push(ExtendedRtpCodecCapability {
            mime_type: codec_capability_mime(local_codec),
            local_payload_type: codec_capability_preferred_payload_type(local_codec)
                .expect("validated preferred payload type"),
            local_rtx_payload_type: None,
            remote_payload_type: codec_capability_preferred_payload_type(remote_codec)
                .expect("validated preferred payload type"),
            remote_rtx_payload_type: None,
            clock_rate: codec_capability_clock_rate(local_codec),
            channels: codec_capability_channels(local_codec),
            local_parameters: codec_capability_parameters(local_codec).clone(),
            remote_parameters: codec_capability_parameters(remote_codec).clone(),
            rtcp_feedback: reduce_rtcp_feedback(
                codec_capability_rtcp_feedback(local_codec),
                codec_capability_rtcp_feedback(remote_codec),
            ),
        });
    }

    for extended_codec in &mut extended.codecs {
        let matching_local_rtx = local_codecs.iter().find(|local_codec| {
            is_rtx_capability(local_codec)
                && parameter_u8(codec_capability_parameters(local_codec), "apt")
                    == Some(extended_codec.local_payload_type)
        });
        let matching_remote_rtx = remote_codecs.iter().find(|remote_codec| {
            is_rtx_capability(remote_codec)
                && parameter_u8(codec_capability_parameters(remote_codec), "apt")
                    == Some(extended_codec.remote_payload_type)
        });
        if let (Some(local_rtx), Some(remote_rtx)) = (matching_local_rtx, matching_remote_rtx) {
            extended_codec.local_rtx_payload_type =
                codec_capability_preferred_payload_type(local_rtx);
            extended_codec.remote_rtx_payload_type =
                codec_capability_preferred_payload_type(remote_rtx);
        }
    }

    for remote_ext in &remote_caps.header_extensions {
        let Some(local_ext) = local_caps
            .header_extensions
            .iter()
            .find(|local_ext| match_header_extensions(local_ext, remote_ext))
        else {
            continue;
        };
        let direction = match remote_ext.direction {
            RtpHeaderExtensionDirection::SendRecv => RtpHeaderExtensionDirection::SendRecv,
            RtpHeaderExtensionDirection::RecvOnly => RtpHeaderExtensionDirection::SendOnly,
            RtpHeaderExtensionDirection::SendOnly => RtpHeaderExtensionDirection::RecvOnly,
            RtpHeaderExtensionDirection::Inactive => RtpHeaderExtensionDirection::Inactive,
        };
        extended.header_extensions.push(ExtendedRtpHeaderExtension {
            kind: remote_ext.kind,
            uri: remote_ext.uri,
            send_id: local_ext.preferred_id,
            recv_id: remote_ext.preferred_id,
            encrypt: local_ext.preferred_encrypt,
            direction,
        });
    }

    extended
}

/// Generate RTP capabilities for receiving media.
pub(crate) fn get_recv_rtp_capabilities(
    extended_caps: &ExtendedRtpCapabilities,
) -> RtpCapabilities {
    get_rtp_capabilities(false, extended_caps)
}

/// Generate RTP capabilities for sending media.
pub(crate) fn get_send_rtp_capabilities(
    extended_caps: &ExtendedRtpCapabilities,
) -> RtpCapabilities {
    get_rtp_capabilities(true, extended_caps)
}

fn get_rtp_capabilities(
    is_sending: bool,
    extended_caps: &ExtendedRtpCapabilities,
) -> RtpCapabilities {
    let mut capabilities = RtpCapabilities::default();

    for extended_codec in &extended_caps.codecs {
        let preferred_payload_type = if is_sending {
            extended_codec.local_payload_type
        } else {
            extended_codec.remote_payload_type
        };
        let channels = extended_codec
            .channels
            .map(|channels| std::num::NonZeroU8::new(channels).expect("validated channels"));
        let clock_rate =
            std::num::NonZeroU32::new(extended_codec.clock_rate).expect("validated clock rate");

        match extended_codec.mime_type {
            MimeType::Audio(mime_type) => {
                capabilities.codecs.push(RtpCodecCapability::Audio {
                    mime_type,
                    preferred_payload_type: Some(preferred_payload_type),
                    clock_rate,
                    channels: channels.expect("audio codec channels"),
                    parameters: extended_codec.local_parameters.clone(),
                    rtcp_feedback: extended_codec.rtcp_feedback.clone(),
                });
            }
            MimeType::Video(mime_type) => {
                capabilities.codecs.push(RtpCodecCapability::Video {
                    mime_type,
                    preferred_payload_type: Some(preferred_payload_type),
                    clock_rate,
                    parameters: extended_codec.local_parameters.clone(),
                    rtcp_feedback: extended_codec.rtcp_feedback.clone(),
                });
            }
        }

        if extended_codec.local_rtx_payload_type.is_none()
            || extended_codec.remote_rtx_payload_type.is_none()
        {
            continue;
        }
        let rtx_payload_type = if is_sending {
            extended_codec.local_rtx_payload_type
        } else {
            extended_codec.remote_rtx_payload_type
        }
        .expect("checked rtx payload types");
        let apt_payload_type = if is_sending {
            extended_codec.local_payload_type
        } else {
            extended_codec.remote_payload_type
        };
        let mut parameters = RtpCodecParametersParameters::default();
        parameters.insert("apt", apt_payload_type);

        match extended_codec.mime_type {
            MimeType::Audio(_) => {
                capabilities.codecs.push(RtpCodecCapability::Audio {
                    mime_type: MimeTypeAudio::Rtx,
                    preferred_payload_type: Some(rtx_payload_type),
                    clock_rate,
                    channels: channels.expect("audio codec channels"),
                    parameters,
                    rtcp_feedback: Vec::new(),
                });
            }
            MimeType::Video(_) => {
                capabilities.codecs.push(RtpCodecCapability::Video {
                    mime_type: MimeTypeVideo::Rtx,
                    preferred_payload_type: Some(rtx_payload_type),
                    clock_rate,
                    parameters,
                    rtcp_feedback: Vec::new(),
                });
            }
        }
    }

    for extended_extension in &extended_caps.header_extensions {
        let valid_direction = if is_sending {
            matches!(
                extended_extension.direction,
                RtpHeaderExtensionDirection::SendRecv | RtpHeaderExtensionDirection::SendOnly
            )
        } else {
            matches!(
                extended_extension.direction,
                RtpHeaderExtensionDirection::SendRecv | RtpHeaderExtensionDirection::RecvOnly
            )
        };
        if !valid_direction {
            continue;
        }
        capabilities.header_extensions.push(RtpHeaderExtension {
            kind: extended_extension.kind,
            uri: extended_extension.uri,
            preferred_id: if is_sending {
                extended_extension.send_id
            } else {
                extended_extension.recv_id
            },
            preferred_encrypt: extended_extension.encrypt,
            direction: extended_extension.direction,
        });
    }

    capabilities
}

/// Whether media can be sent based on the given RTP capabilities.
pub(crate) fn can_send(kind: MediaKind, rtp_capabilities: &RtpCapabilities) -> bool {
    rtp_capabilities
        .codecs
        .iter()
        .any(|codec| codec_capability_kind(codec) == kind)
}

/// Generates RTP parameters of the given kind for sending media.
pub(crate) fn get_sending_rtp_parameters(
    kind: MediaKind,
    extended_capabilities: &ExtendedRtpCapabilities,
) -> RtpParameters {
    get_sending_rtp_parameters_inner(kind, extended_capabilities, false)
}

/// Generates RTP parameters of the given kind suitable for the remote SDP answer.
pub(crate) fn get_sending_remote_rtp_parameters(
    kind: MediaKind,
    extended_capabilities: &ExtendedRtpCapabilities,
) -> RtpParameters {
    get_sending_rtp_parameters_inner(kind, extended_capabilities, true)
}

fn get_sending_rtp_parameters_inner(
    kind: MediaKind,
    extended_capabilities: &ExtendedRtpCapabilities,
    use_remote_parameters: bool,
) -> RtpParameters {
    let mut rtp_parameters = RtpParameters::default();

    for extended_codec in &extended_capabilities.codecs {
        let codec_kind = match extended_codec.mime_type {
            MimeType::Audio(_) => MediaKind::Audio,
            MimeType::Video(_) => MediaKind::Video,
        };
        if codec_kind != kind {
            continue;
        }

        let clock_rate = std::num::NonZeroU32::new(extended_codec.clock_rate)
            .expect("validated codec clock rate");
        let parameters = if use_remote_parameters {
            extended_codec.remote_parameters.clone()
        } else {
            extended_codec.local_parameters.clone()
        };
        let rtcp_feedback = extended_codec.rtcp_feedback.clone();

        match extended_codec.mime_type {
            MimeType::Audio(mime_type) => {
                let channels = std::num::NonZeroU8::new(extended_codec.channels.unwrap_or(1))
                    .expect("validated audio codec channels");
                rtp_parameters.codecs.push(RtpCodecParameters::Audio {
                    mime_type,
                    payload_type: extended_codec.local_payload_type,
                    clock_rate,
                    channels,
                    parameters,
                    rtcp_feedback,
                });
                if let Some(rtx_payload_type) = extended_codec.local_rtx_payload_type {
                    let mut rtx_parameters = RtpCodecParametersParameters::default();
                    rtx_parameters.insert("apt", extended_codec.local_payload_type);
                    rtp_parameters.codecs.push(RtpCodecParameters::Audio {
                        mime_type: MimeTypeAudio::Rtx,
                        payload_type: rtx_payload_type,
                        clock_rate,
                        channels,
                        parameters: rtx_parameters,
                        rtcp_feedback: Vec::new(),
                    });
                }
            }
            MimeType::Video(mime_type) => {
                rtp_parameters.codecs.push(RtpCodecParameters::Video {
                    mime_type,
                    payload_type: extended_codec.local_payload_type,
                    clock_rate,
                    parameters,
                    rtcp_feedback,
                });
                if let Some(rtx_payload_type) = extended_codec.local_rtx_payload_type {
                    let mut rtx_parameters = RtpCodecParametersParameters::default();
                    rtx_parameters.insert("apt", extended_codec.local_payload_type);
                    rtp_parameters.codecs.push(RtpCodecParameters::Video {
                        mime_type: MimeTypeVideo::Rtx,
                        payload_type: rtx_payload_type,
                        clock_rate,
                        parameters: rtx_parameters,
                        rtcp_feedback: Vec::new(),
                    });
                }
            }
        }
    }

    for extended_extension in &extended_capabilities.header_extensions {
        if extended_extension.kind != kind
            || !matches!(
                extended_extension.direction,
                RtpHeaderExtensionDirection::SendRecv | RtpHeaderExtensionDirection::SendOnly
            )
        {
            continue;
        }
        rtp_parameters.header_extensions.push(
            mediasoup_types::rtp_parameters::RtpHeaderExtensionParameters {
                uri: extended_extension.uri,
                id: extended_extension.send_id,
                encrypt: extended_extension.encrypt,
            },
        );
    }

    if use_remote_parameters {
        let has_transport_cc = rtp_parameters.header_extensions.iter().any(|extension| {
            extension.uri
                == mediasoup_types::rtp_parameters::RtpHeaderExtensionUri::TransportWideCcDraft01
        });
        let has_abs_send_time = rtp_parameters.header_extensions.iter().any(|extension| {
            extension.uri == mediasoup_types::rtp_parameters::RtpHeaderExtensionUri::AbsSendTime
        });
        for codec in &mut rtp_parameters.codecs {
            let feedback = codec.rtcp_feedback_mut();
            if has_transport_cc {
                feedback.retain(|feedback| feedback.as_type_parameter().0 != "goog-remb");
            } else if has_abs_send_time {
                feedback.retain(|feedback| feedback.as_type_parameter().0 != "transport-cc");
            } else {
                feedback.retain(|feedback| {
                    let (typ, _) = feedback.as_type_parameter();
                    typ != "transport-cc" && typ != "goog-remb"
                });
            }
        }
    }

    rtp_parameters
}

/// Reduces codecs to the one matching `cap_codec`, or the first one when no
/// capability codec is given. The returned list includes the RTX codec when
/// present.
pub(crate) fn reduce_codecs(
    codecs: Vec<RtpCodecParameters>,
    cap_codec: Option<&RtpCodecCapability>,
) -> Result<Vec<RtpCodecParameters>> {
    let Some(cap_codec) = cap_codec else {
        let Some(first) = codecs.first().cloned() else {
            return Err(Error::RtpParameters("no matching codec found".to_owned()));
        };
        let mut reduced = vec![first];
        if let Some(second) = codecs.get(1)
            && second.is_rtx()
        {
            reduced.push(second.clone());
        }
        return Ok(reduced);
    };

    for (index, codec) in codecs.iter().enumerate() {
        if !match_codec_parameters_with_capability(codec, cap_codec) {
            continue;
        }
        let mut reduced = vec![codec.clone()];
        if let Some(rtx) = codecs.get(index + 1)
            && rtx.is_rtx()
        {
            reduced.push(rtx.clone());
        }
        return Ok(reduced);
    }
    Err(Error::RtpParameters("no matching codec found".to_owned()))
}

/// Whether the given RTP parameters can be received with the given RTP
/// capabilities.
pub(crate) fn can_receive(
    rtp_parameters: &RtpParameters,
    rtp_capabilities: &RtpCapabilities,
) -> Result<bool> {
    validate_and_normalize_rtp_parameters(rtp_parameters)?;

    let Some(first_media_codec) = rtp_parameters.codecs.first() else {
        return Ok(false);
    };
    let payload_type = first_media_codec.payload_type();

    Ok(rtp_capabilities
        .codecs
        .iter()
        .any(|codec| codec.preferred_payload_type() == Some(payload_type)))
}

fn match_codecs(
    a_codec: &mut RtpCodecCapability,
    b_codec: &mut RtpCodecCapability,
    strict: bool,
    modify: bool,
) -> bool {
    let a_mime = codec_capability_mime_string(a_codec).to_ascii_lowercase();
    let b_mime = codec_capability_mime_string(b_codec).to_ascii_lowercase();
    if a_mime != b_mime {
        return false;
    }
    if codec_capability_clock_rate(a_codec) != codec_capability_clock_rate(b_codec) {
        return false;
    }
    if codec_capability_channels(a_codec) != codec_capability_channels(b_codec) {
        return false;
    }

    if strict {
        match a_mime.as_str() {
            "video/h264" => {
                let Some(selected_profile) = match_h264_strict(
                    codec_capability_parameters(a_codec),
                    codec_capability_parameters(b_codec),
                ) else {
                    return false;
                };
                if modify {
                    if let Some(value) = selected_profile {
                        codec_capability_parameters_mut(a_codec)
                            .insert("profile-level-id", value.clone());
                        codec_capability_parameters_mut(b_codec).insert("profile-level-id", value);
                    } else {
                        remove_parameter(
                            codec_capability_parameters_mut(a_codec),
                            "profile-level-id",
                        );
                        remove_parameter(
                            codec_capability_parameters_mut(b_codec),
                            "profile-level-id",
                        );
                    }
                }
            }
            "video/vp9"
                if !match_vp9_strict(
                    codec_capability_parameters(a_codec),
                    codec_capability_parameters(b_codec),
                ) =>
            {
                return false;
            }
            _ => {}
        }
    }

    true
}

fn match_codec_parameters_with_capability(
    codec: &RtpCodecParameters,
    cap_codec: &RtpCodecCapability,
) -> bool {
    let codec_mime = codec_parameters_mime_string(codec).to_ascii_lowercase();
    let cap_mime = codec_capability_mime_string(cap_codec).to_ascii_lowercase();
    if codec_mime != cap_mime {
        return false;
    }
    if codec_parameters_clock_rate(codec) != codec_capability_clock_rate(cap_codec) {
        return false;
    }
    if codec_parameters_channels(codec) != codec_capability_channels(cap_codec) {
        return false;
    }

    match codec_mime.as_str() {
        "video/h264" => match_h264_strict(
            codec_parameters_parameters(codec),
            codec_capability_parameters(cap_codec),
        )
        .is_some(),
        "video/vp9" => match_vp9_strict(
            codec_parameters_parameters(codec),
            codec_capability_parameters(cap_codec),
        ),
        _ => true,
    }
}

fn match_h264_strict(
    a_parameters: &RtpCodecParametersParameters,
    b_parameters: &RtpCodecParametersParameters,
) -> Option<Option<String>> {
    let a_packetization_mode = parameter_u32(a_parameters, "packetization-mode").unwrap_or(0);
    let b_packetization_mode = parameter_u32(b_parameters, "packetization-mode").unwrap_or(0);
    if a_packetization_mode != b_packetization_mode {
        return None;
    }

    let a_profile = parameter_str(a_parameters, "profile-level-id").map(str::to_owned);
    let b_profile = parameter_str(b_parameters, "profile-level-id").map(str::to_owned);
    h264_profile_level_id::is_same_profile(a_profile.as_deref(), b_profile.as_deref())?;

    let a_level_asymmetry =
        parameter_u32(a_parameters, "level-asymmetry-allowed").unwrap_or(0) == 1;
    let b_level_asymmetry =
        parameter_u32(b_parameters, "level-asymmetry-allowed").unwrap_or(0) == 1;

    let parse_profile = |value: Option<&str>| -> Option<ProfileLevelId> {
        value.and_then(|value| value.parse::<ProfileLevelId>().ok())
    };
    let a_profile_id = parse_profile(a_profile.as_deref());
    let b_profile_id = parse_profile(b_profile.as_deref());
    if (a_profile.is_some() && a_profile_id.is_none())
        || (b_profile.is_some() && b_profile_id.is_none())
    {
        return None;
    }
    let selected = h264_profile_level_id::generate_profile_level_id_for_answer(
        a_profile_id,
        a_level_asymmetry,
        b_profile_id,
        b_level_asymmetry,
    )
    .ok()?;

    if a_profile.is_some() && b_profile.is_some() {
        Some(Some(selected.to_string()))
    } else {
        Some(None)
    }
}

fn match_vp9_strict(
    a_parameters: &RtpCodecParametersParameters,
    b_parameters: &RtpCodecParametersParameters,
) -> bool {
    parameter_u32(a_parameters, "profile-id").unwrap_or(0)
        == parameter_u32(b_parameters, "profile-id").unwrap_or(0)
}

fn match_header_extensions(a_ext: &RtpHeaderExtension, b_ext: &RtpHeaderExtension) -> bool {
    if a_ext.kind != b_ext.kind {
        return false;
    }
    a_ext.uri == b_ext.uri
}

fn reduce_rtcp_feedback(codec_a: &[RtcpFeedback], codec_b: &[RtcpFeedback]) -> Vec<RtcpFeedback> {
    let mut reduced = Vec::new();
    for a_feedback in codec_a {
        let (a_type, a_parameter) = a_feedback.as_type_parameter();
        if let Some(b_feedback) = codec_b.iter().find(|b_feedback| {
            let (b_type, b_parameter) = b_feedback.as_type_parameter();
            b_type == a_type
                && (b_parameter == a_parameter
                    || (b_parameter.is_empty() && a_parameter.is_empty()))
        }) {
            reduced.push(*b_feedback);
        }
    }
    reduced
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::num::{NonZeroU8, NonZeroU32};

    fn h264_capability(payload_type: u8, profile: &str) -> RtpCodecCapability {
        let mut parameters = RtpCodecParametersParameters::default();
        parameters.insert("level-asymmetry-allowed", 1_u8);
        parameters.insert("packetization-mode", 1_u8);
        parameters.insert("profile-level-id", profile.to_owned());
        RtpCodecCapability::Video {
            mime_type: MimeTypeVideo::H264,
            preferred_payload_type: Some(payload_type),
            clock_rate: NonZeroU32::new(90_000).unwrap(),
            parameters,
            rtcp_feedback: vec![RtcpFeedback::Nack, RtcpFeedback::NackPli],
        }
    }

    fn opus_capability(payload_type: u8) -> RtpCodecCapability {
        RtpCodecCapability::Audio {
            mime_type: MimeTypeAudio::Opus,
            preferred_payload_type: Some(payload_type),
            clock_rate: NonZeroU32::new(48_000).unwrap(),
            channels: NonZeroU8::new(2).unwrap(),
            parameters: RtpCodecParametersParameters::default(),
            rtcp_feedback: vec![RtcpFeedback::TransportCc],
        }
    }

    #[test]
    fn recv_capabilities_map_remote_payload_types_and_rtx() {
        let mut local_codecs = vec![opus_capability(111), h264_capability(102, "42e01f")];
        let mut rtx_parameters = RtpCodecParametersParameters::default();
        rtx_parameters.insert("apt", 102_u8);
        local_codecs.push(RtpCodecCapability::Video {
            mime_type: MimeTypeVideo::Rtx,
            preferred_payload_type: Some(103),
            clock_rate: NonZeroU32::new(90_000).unwrap(),
            parameters: rtx_parameters,
            rtcp_feedback: Vec::new(),
        });
        let local = RtpCapabilities {
            codecs: local_codecs,
            header_extensions: vec![RtpHeaderExtension {
                kind: MediaKind::Video,
                uri: mediasoup_types::rtp_parameters::RtpHeaderExtensionUri::Mid,
                preferred_id: 4,
                preferred_encrypt: false,
                direction: RtpHeaderExtensionDirection::SendRecv,
            }],
        };

        let mut remote_rtx_parameters = RtpCodecParametersParameters::default();
        remote_rtx_parameters.insert("apt", 101_u8);
        let remote = RtpCapabilities {
            codecs: vec![
                opus_capability(100),
                h264_capability(101, "42e01f"),
                RtpCodecCapability::Video {
                    mime_type: MimeTypeVideo::Rtx,
                    preferred_payload_type: Some(102),
                    clock_rate: NonZeroU32::new(90_000).unwrap(),
                    parameters: remote_rtx_parameters,
                    rtcp_feedback: Vec::new(),
                },
            ],
            header_extensions: vec![RtpHeaderExtension {
                kind: MediaKind::Video,
                uri: mediasoup_types::rtp_parameters::RtpHeaderExtensionUri::Mid,
                preferred_id: 1,
                preferred_encrypt: false,
                direction: RtpHeaderExtensionDirection::SendRecv,
            }],
        };

        let extended = get_extended_rtp_capabilities(&local, &remote);
        assert_eq!(extended.codecs.len(), 2);

        let recv = get_recv_rtp_capabilities(&extended);
        let opus = recv
            .codecs
            .iter()
            .find(|codec| {
                matches!(
                    codec,
                    RtpCodecCapability::Audio {
                        mime_type: MimeTypeAudio::Opus,
                        ..
                    }
                )
            })
            .unwrap();
        assert_eq!(opus.preferred_payload_type(), Some(100));
        let h264 = recv
            .codecs
            .iter()
            .find(|codec| {
                matches!(
                    codec,
                    RtpCodecCapability::Video {
                        mime_type: MimeTypeVideo::H264,
                        ..
                    }
                )
            })
            .unwrap();
        assert_eq!(h264.preferred_payload_type(), Some(101));
        let rtx = recv
            .codecs
            .iter()
            .find(|codec| {
                matches!(
                    codec,
                    RtpCodecCapability::Video {
                        mime_type: MimeTypeVideo::Rtx,
                        ..
                    }
                )
            })
            .unwrap();
        assert_eq!(rtx.preferred_payload_type(), Some(102));
        assert_eq!(parameter_u8(rtx.parameters(), "apt"), Some(101));
        assert_eq!(recv.header_extensions[0].preferred_id, 1);
    }

    #[test]
    fn h264_profiles_must_match() {
        let mut a = h264_capability(102, "42e01f");
        let mut b = h264_capability(101, "640032");
        assert!(!match_codecs(&mut a, &mut b, true, true));
    }

    #[test]
    fn can_receive_checks_payload_type() {
        let caps = RtpCapabilities {
            codecs: vec![opus_capability(100)],
            header_extensions: Vec::new(),
        };
        let mut parameters = RtpParameters::default();
        parameters.codecs.push(RtpCodecParameters::Audio {
            mime_type: MimeTypeAudio::Opus,
            payload_type: 100,
            clock_rate: NonZeroU32::new(48_000).unwrap(),
            channels: NonZeroU8::new(2).unwrap(),
            parameters: RtpCodecParametersParameters::default(),
            rtcp_feedback: Vec::new(),
        });
        assert!(can_receive(&parameters, &caps).unwrap());
        parameters.codecs[0] = RtpCodecParameters::Audio {
            mime_type: MimeTypeAudio::Opus,
            payload_type: 111,
            clock_rate: NonZeroU32::new(48_000).unwrap(),
            channels: NonZeroU8::new(2).unwrap(),
            parameters: RtpCodecParametersParameters::default(),
            rtcp_feedback: Vec::new(),
        };
        assert!(!can_receive(&parameters, &caps).unwrap());
    }

    #[test]
    fn capability_without_payload_type_is_rejected() {
        let mut codec = opus_capability(111);
        if let RtpCodecCapability::Audio {
            preferred_payload_type,
            ..
        } = &mut codec
        {
            *preferred_payload_type = None;
        }
        let caps = RtpCapabilities {
            codecs: vec![codec],
            header_extensions: Vec::new(),
        };
        assert!(validate_and_normalize_rtp_capabilities(&caps).is_err());
    }
}
