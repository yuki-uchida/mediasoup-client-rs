//! Remote SDP builder for receiving media, ported from mediasoup-client's
//! handlers/sdp/RemoteSdp.ts and RemoteMediaSection.ts.

use crate::error::{Error, Result};
use crate::ortc::{
    codec_parameters_channels, codec_parameters_clock_rate, codec_parameters_mime_string,
    codec_parameters_parameters,
};
use crate::sdp_utils::{OfferMediaSectionInfo, format_parameters};
use mediasoup_types::data_structures::{
    DtlsFingerprint, DtlsParameters, DtlsRole, IceCandidate, IceCandidateTcpType, IceCandidateType,
    IceParameters, Protocol,
};
use mediasoup_types::rtp_parameters::{MediaKind, RtpParameters};
use std::collections::HashMap;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Direction {
    SendOnly,
    RecvOnly,
    Inactive,
}

impl Direction {
    fn as_str(self) -> &'static str {
        match self {
            Self::SendOnly => "sendonly",
            Self::RecvOnly => "recvonly",
            Self::Inactive => "inactive",
        }
    }
}

#[derive(Debug, Clone)]
struct RtpLine {
    payload: u8,
    codec: String,
    clock_rate: u32,
    channels: Option<u8>,
}

#[derive(Debug, Clone)]
struct RemoteOfferMediaSection {
    mid: String,
    kind: MediaKind,
    port: u16,
    direction: Direction,
    ice_ufrag: Option<String>,
    ice_pwd: Option<String>,
    payloads: Vec<u8>,
    rtp: Vec<RtpLine>,
    fmtp: Vec<(u8, String)>,
    rtcp_fb: Vec<(u8, String, Option<String>)>,
    extmap: Vec<(u16, String)>,
    ssrcs: Vec<(u32, String, String)>,
    ssrc_groups: Vec<(String, String)>,
    msid: Option<(String, String)>,
    extmap_allow_mixed: bool,
}

impl RemoteOfferMediaSection {
    fn new(
        ice_parameters: &IceParameters,
        mid: &str,
        kind: MediaKind,
        offer_rtp_parameters: &RtpParameters,
        stream_id: &str,
        track_id: &str,
    ) -> Self {
        let mut section = Self {
            mid: mid.to_owned(),
            kind,
            port: 7,
            direction: Direction::SendOnly,
            ice_ufrag: Some(ice_parameters.username_fragment.clone()),
            ice_pwd: Some(ice_parameters.password.clone()),
            payloads: Vec::new(),
            rtp: Vec::new(),
            fmtp: Vec::new(),
            rtcp_fb: Vec::new(),
            extmap: Vec::new(),
            ssrcs: Vec::new(),
            ssrc_groups: Vec::new(),
            msid: Some((stream_id.to_owned(), track_id.to_owned())),
            extmap_allow_mixed: true,
        };

        for codec in &offer_rtp_parameters.codecs {
            let payload_type = codec.payload_type();
            let mime_type = codec_parameters_mime_string(codec);
            let codec_name = mime_type
                .split_once('/')
                .map_or(mime_type, |(_, name)| name)
                .to_owned();
            section.rtp.push(RtpLine {
                payload: payload_type,
                codec: codec_name,
                clock_rate: codec_parameters_clock_rate(codec),
                channels: codec_parameters_channels(codec),
            });
            section.payloads.push(payload_type);

            let config = format_parameters(codec_parameters_parameters(codec));
            if !config.is_empty() {
                section.fmtp.push((payload_type, config));
            }
            for feedback in codec.rtcp_feedback() {
                let (feedback_type, parameter) = feedback.as_type_parameter();
                section.rtcp_fb.push((
                    payload_type,
                    feedback_type.to_owned(),
                    if parameter.is_empty() {
                        None
                    } else {
                        Some(parameter.to_owned())
                    },
                ));
            }
        }

        for extension in &offer_rtp_parameters.header_extensions {
            section
                .extmap
                .push((extension.id, extension.uri.as_str().to_owned()));
        }

        if let Some(encoding) = offer_rtp_parameters.encodings.first() {
            let ssrc = encoding.ssrc;
            let rtx_ssrc = encoding.rtx.map(|rtx| rtx.ssrc);
            let cname = offer_rtp_parameters.rtcp.cname.as_deref();

            if let (Some(ssrc), Some(cname)) = (ssrc, cname) {
                section
                    .ssrcs
                    .push((ssrc, "cname".to_owned(), cname.to_owned()));
            }
            if let Some(rtx_ssrc) = rtx_ssrc {
                if let Some(cname) = cname {
                    section
                        .ssrcs
                        .push((rtx_ssrc, "cname".to_owned(), cname.to_owned()));
                }
                if let Some(ssrc) = ssrc {
                    section
                        .ssrc_groups
                        .push(("FID".to_owned(), format!("{ssrc} {rtx_ssrc}")));
                }
            }
        }

        section
    }

    fn closed(&self) -> bool {
        self.port == 0
    }

    fn pause(&mut self) {
        self.direction = Direction::Inactive;
    }

    fn resume(&mut self) {
        self.direction = Direction::SendOnly;
    }

    fn close(&mut self) {
        self.pause();
        self.port = 0;
        self.ice_ufrag = None;
        self.ice_pwd = None;
        // Payload type 0 marks the closed section without rtpmap lines.
        self.payloads = vec![0];
        self.rtp.clear();
        self.fmtp.clear();
        self.rtcp_fb.clear();
        self.ssrcs.clear();
        self.ssrc_groups.clear();
        self.extmap_allow_mixed = false;
    }

    fn render(&self, candidates: &[IceCandidate], out: &mut String) {
        let kind = match self.kind {
            MediaKind::Audio => "audio",
            MediaKind::Video => "video",
        };
        out.push_str(&format!("m={kind} {} UDP/TLS/RTP/SAVPF", self.port));
        for payload_type in &self.payloads {
            out.push_str(&format!(" {payload_type}"));
        }
        out.push_str("\r\n");
        out.push_str("c=IN IP4 127.0.0.1\r\n");
        out.push_str(&format!("a=mid:{}\r\n", self.mid));
        out.push_str("a=setup:actpass\r\n");

        if !self.closed() {
            if let (Some(ufrag), Some(pwd)) = (&self.ice_ufrag, &self.ice_pwd) {
                out.push_str(&format!("a=ice-ufrag:{ufrag}\r\n"));
                out.push_str(&format!("a=ice-pwd:{pwd}\r\n"));
            }
            for candidate in candidates {
                out.push_str(&candidate_line(candidate));
                out.push_str("\r\n");
            }
            out.push_str("a=end-of-candidates\r\n");
            out.push_str("a=ice-options:renomination\r\n");
        }

        out.push_str(&format!("a={}\r\n", self.direction.as_str()));
        if let Some((stream_id, track_id)) = &self.msid {
            out.push_str(&format!("a=msid:{stream_id} {track_id}\r\n"));
        }

        if !self.closed() {
            for rtp in &self.rtp {
                out.push_str(&format!(
                    "a=rtpmap:{} {}/{}",
                    rtp.payload, rtp.codec, rtp.clock_rate
                ));
                if let Some(channels) = rtp.channels
                    && channels > 1
                {
                    out.push_str(&format!("/{channels}"));
                }
                out.push_str("\r\n");
            }
            for (payload_type, config) in &self.fmtp {
                out.push_str(&format!("a=fmtp:{payload_type} {config}\r\n"));
            }
            for (payload_type, feedback_type, parameter) in &self.rtcp_fb {
                match parameter {
                    Some(parameter) => out.push_str(&format!(
                        "a=rtcp-fb:{payload_type} {feedback_type} {parameter}\r\n"
                    )),
                    None => out.push_str(&format!("a=rtcp-fb:{payload_type} {feedback_type}\r\n")),
                }
            }
            for (ssrc, attribute, value) in &self.ssrcs {
                out.push_str(&format!("a=ssrc:{ssrc} {attribute}:{value}\r\n"));
            }
            for (semantics, ssrcs) in &self.ssrc_groups {
                out.push_str(&format!("a=ssrc-group:{semantics} {ssrcs}\r\n"));
            }
            out.push_str("a=rtcp-mux\r\n");
            out.push_str("a=rtcp-rsize\r\n");
        }

        for (id, uri) in &self.extmap {
            out.push_str(&format!("a=extmap:{id} {uri}\r\n"));
        }
        if self.extmap_allow_mixed {
            out.push_str("a=extmap-allow-mixed\r\n");
        }
    }
}

#[derive(Debug, Clone)]
struct RemoteAnswerMediaSection {
    mid: String,
    kind: MediaKind,
    port: u16,
    direction: Direction,
    dtls_role: DtlsRole,
    ice_ufrag: Option<String>,
    ice_pwd: Option<String>,
    payloads: Vec<u8>,
    rtp: Vec<RtpLine>,
    fmtp: Vec<(u8, String)>,
    rtcp_fb: Vec<(u8, String, Option<String>)>,
    extmap: Vec<(u16, String)>,
    simulcast: Option<(String, Vec<String>)>,
    extmap_allow_mixed: bool,
}

impl RemoteAnswerMediaSection {
    fn new(
        ice_parameters: &IceParameters,
        dtls_parameters: &DtlsParameters,
        offer_info: &OfferMediaSectionInfo,
        answer_rtp_parameters: &RtpParameters,
    ) -> Self {
        let mut section = Self {
            mid: offer_info.mid.clone(),
            kind: offer_info.kind,
            port: 7,
            direction: Direction::RecvOnly,
            dtls_role: dtls_parameters.role,
            ice_ufrag: Some(ice_parameters.username_fragment.clone()),
            ice_pwd: Some(ice_parameters.password.clone()),
            payloads: Vec::new(),
            rtp: Vec::new(),
            fmtp: Vec::new(),
            rtcp_fb: Vec::new(),
            extmap: Vec::new(),
            simulcast: None,
            extmap_allow_mixed: offer_info.extmap_allow_mixed,
        };

        for codec in &answer_rtp_parameters.codecs {
            let payload_type = codec.payload_type();
            let mime_type = codec_parameters_mime_string(codec);
            let codec_name = mime_type
                .split_once('/')
                .map_or(mime_type, |(_, name)| name)
                .to_owned();
            section.rtp.push(RtpLine {
                payload: payload_type,
                codec: codec_name,
                clock_rate: codec_parameters_clock_rate(codec),
                channels: codec_parameters_channels(codec),
            });
            section.payloads.push(payload_type);

            let config = format_parameters(codec_parameters_parameters(codec));
            if !config.is_empty() {
                section.fmtp.push((payload_type, config));
            }
            for feedback in codec.rtcp_feedback() {
                let (feedback_type, parameter) = feedback.as_type_parameter();
                section.rtcp_fb.push((
                    payload_type,
                    feedback_type.to_owned(),
                    if parameter.is_empty() {
                        None
                    } else {
                        Some(parameter.to_owned())
                    },
                ));
            }
        }

        for extension in &answer_rtp_parameters.header_extensions {
            if !offer_info
                .extmap_uris
                .iter()
                .any(|uri| uri == extension.uri.as_str())
            {
                continue;
            }
            section
                .extmap
                .push((extension.id, extension.uri.as_str().to_owned()));
        }

        if let Some(simulcast) = &offer_info.simulcast {
            section.simulcast = Some((simulcast.list.clone(), simulcast.rids.clone()));
        }

        section
    }

    fn closed(&self) -> bool {
        self.port == 0
    }

    fn pause(&mut self) {
        self.direction = Direction::Inactive;
    }

    fn resume(&mut self) {
        self.direction = Direction::RecvOnly;
    }

    fn close(&mut self) {
        self.pause();
        self.port = 0;
        self.ice_ufrag = None;
        self.ice_pwd = None;
        // Payload type 0 marks the closed section without rtpmap lines.
        self.payloads = vec![0];
        self.rtp.clear();
        self.fmtp.clear();
        self.rtcp_fb.clear();
        self.simulcast = None;
        self.extmap_allow_mixed = false;
    }

    fn set_dtls_role(&mut self, role: DtlsRole) {
        self.dtls_role = role;
    }

    fn render(&self, candidates: &[IceCandidate], out: &mut String) {
        let kind = match self.kind {
            MediaKind::Audio => "audio",
            MediaKind::Video => "video",
        };
        out.push_str(&format!("m={kind} {} UDP/TLS/RTP/SAVPF", self.port));
        for payload_type in &self.payloads {
            out.push_str(&format!(" {payload_type}"));
        }
        out.push_str("\r\n");
        out.push_str("c=IN IP4 127.0.0.1\r\n");
        out.push_str(&format!("a=mid:{}\r\n", self.mid));
        out.push_str(&format!("a=setup:{}\r\n", setup_string(self.dtls_role)));

        if !self.closed() {
            if let (Some(ufrag), Some(pwd)) = (&self.ice_ufrag, &self.ice_pwd) {
                out.push_str(&format!("a=ice-ufrag:{ufrag}\r\n"));
                out.push_str(&format!("a=ice-pwd:{pwd}\r\n"));
            }
            for candidate in candidates {
                out.push_str(&candidate_line(candidate));
                out.push_str("\r\n");
            }
            out.push_str("a=end-of-candidates\r\n");
            out.push_str("a=ice-options:renomination\r\n");
        }

        out.push_str(&format!("a={}\r\n", self.direction.as_str()));

        if !self.closed() {
            for rtp in &self.rtp {
                out.push_str(&format!(
                    "a=rtpmap:{} {}/{}",
                    rtp.payload, rtp.codec, rtp.clock_rate
                ));
                if let Some(channels) = rtp.channels
                    && channels > 1
                {
                    out.push_str(&format!("/{channels}"));
                }
                out.push_str("\r\n");
            }
            for (payload_type, config) in &self.fmtp {
                out.push_str(&format!("a=fmtp:{payload_type} {config}\r\n"));
            }
            for (payload_type, feedback_type, parameter) in &self.rtcp_fb {
                match parameter {
                    Some(parameter) => out.push_str(&format!(
                        "a=rtcp-fb:{payload_type} {feedback_type} {parameter}\r\n"
                    )),
                    None => out.push_str(&format!("a=rtcp-fb:{payload_type} {feedback_type}\r\n")),
                }
            }
            if let Some((list, rids)) = &self.simulcast {
                out.push_str(&format!("a=simulcast:recv {list}\r\n"));
                for rid in rids {
                    out.push_str(&format!("a=rid:{rid} recv\r\n"));
                }
            }
            out.push_str("a=rtcp-mux\r\n");
            out.push_str("a=rtcp-rsize\r\n");
        }

        for (id, uri) in &self.extmap {
            out.push_str(&format!("a=extmap:{id} {uri}\r\n"));
        }
        if self.extmap_allow_mixed {
            out.push_str("a=extmap-allow-mixed\r\n");
        }
    }
}

fn setup_string(role: DtlsRole) -> &'static str {
    match role {
        DtlsRole::Client => "active",
        DtlsRole::Server => "passive",
        DtlsRole::Auto => "actpass",
    }
}

#[derive(Debug)]
enum MediaSection {
    Offer(RemoteOfferMediaSection),
    Answer(RemoteAnswerMediaSection),
}

impl MediaSection {
    fn mid(&self) -> &str {
        match self {
            Self::Offer(section) => &section.mid,
            Self::Answer(section) => &section.mid,
        }
    }

    fn kind(&self) -> MediaKind {
        match self {
            Self::Offer(section) => section.kind,
            Self::Answer(section) => section.kind,
        }
    }

    fn closed(&self) -> bool {
        match self {
            Self::Offer(section) => section.closed(),
            Self::Answer(section) => section.closed(),
        }
    }

    fn pause(&mut self) {
        match self {
            Self::Offer(section) => section.pause(),
            Self::Answer(section) => section.pause(),
        }
    }

    fn resume(&mut self) {
        match self {
            Self::Offer(section) => section.resume(),
            Self::Answer(section) => section.resume(),
        }
    }

    fn close(&mut self) {
        match self {
            Self::Offer(section) => section.close(),
            Self::Answer(section) => section.close(),
        }
    }

    fn set_dtls_role(&mut self, role: DtlsRole) {
        match self {
            Self::Offer(_) => {}
            Self::Answer(section) => section.set_dtls_role(role),
        }
    }

    fn render(&self, candidates: &[IceCandidate], out: &mut String) {
        match self {
            Self::Offer(section) => section.render(candidates, out),
            Self::Answer(section) => section.render(candidates, out),
        }
    }
}

fn candidate_line(candidate: &IceCandidate) -> String {
    let protocol = match candidate.protocol {
        Protocol::Udp => "udp",
        Protocol::Tcp => "tcp",
    };
    let candidate_type = match candidate.r#type {
        IceCandidateType::Host => "host",
        IceCandidateType::Srflx => "srflx",
        IceCandidateType::Prflx => "prflx",
        IceCandidateType::Relay => "relay",
    };
    let mut line = format!(
        "a=candidate:{} 1 {protocol} {} {} {} typ {candidate_type}",
        candidate.foundation, candidate.priority, candidate.address, candidate.port
    );
    if let Some(tcp_type) = candidate.tcp_type {
        match tcp_type {
            IceCandidateTcpType::Passive => line.push_str(" tcptype passive"),
        }
    }
    line
}

fn fingerprint_algorithm(fingerprint: &DtlsFingerprint) -> &'static str {
    match fingerprint {
        DtlsFingerprint::Sha1 { .. } => "sha-1",
        DtlsFingerprint::Sha224 { .. } => "sha-224",
        DtlsFingerprint::Sha256 { .. } => "sha-256",
        DtlsFingerprint::Sha384 { .. } => "sha-384",
        DtlsFingerprint::Sha512 { .. } => "sha-512",
    }
}

/// Remote SDP used to build offers for consuming media from mediasoup.
#[derive(Debug)]
pub(crate) struct RemoteSdp {
    ice_parameters: IceParameters,
    ice_candidates: Vec<IceCandidate>,
    dtls_parameters: DtlsParameters,
    media_sections: Vec<MediaSection>,
    mid_to_index: HashMap<String, usize>,
    first_mid: Option<String>,
    session_version: u64,
    extmap_allow_mixed: bool,
}

impl RemoteSdp {
    pub(crate) fn new(
        ice_parameters: IceParameters,
        ice_candidates: Vec<IceCandidate>,
        dtls_parameters: DtlsParameters,
    ) -> Self {
        Self {
            ice_parameters,
            ice_candidates,
            dtls_parameters,
            media_sections: Vec::new(),
            mid_to_index: HashMap::new(),
            first_mid: None,
            session_version: 0,
            extmap_allow_mixed: false,
        }
    }

    pub(crate) fn has_mid(&self, mid: &str) -> bool {
        self.mid_to_index.contains_key(mid)
    }

    pub(crate) fn set_session_extmap_allow_mixed(&mut self) {
        self.extmap_allow_mixed = true;
    }

    pub(crate) fn update_dtls_role(&mut self, role: DtlsRole) {
        self.dtls_parameters.role = role;
        for section in &mut self.media_sections {
            section.set_dtls_role(role);
        }
    }

    pub(crate) fn receive(
        &mut self,
        mid: &str,
        kind: MediaKind,
        offer_rtp_parameters: &RtpParameters,
        stream_id: &str,
        track_id: &str,
    ) {
        // Allow both 1 byte and 2 bytes length header extensions since
        // mediasoup can send both at any time.
        self.extmap_allow_mixed = true;

        let section = MediaSection::Offer(RemoteOfferMediaSection::new(
            &self.ice_parameters,
            mid,
            kind,
            offer_rtp_parameters,
            stream_id,
            track_id,
        ));

        // Recycle a closed media section of the same kind when possible.
        if let Some(index) = self
            .media_sections
            .iter()
            .position(|section| section.closed() && section.kind() == kind)
        {
            let old_mid = self.media_sections[index].mid().to_owned();
            self.media_sections[index] = section;
            self.mid_to_index.remove(&old_mid);
            self.mid_to_index.insert(mid.to_owned(), index);
        } else {
            if self.first_mid.is_none() {
                self.first_mid = Some(mid.to_owned());
            }
            let index = self.media_sections.len();
            self.media_sections.push(section);
            self.mid_to_index.insert(mid.to_owned(), index);
        }
    }

    pub(crate) fn send(
        &mut self,
        offer_info: &OfferMediaSectionInfo,
        answer_rtp_parameters: &RtpParameters,
    ) -> Result<()> {
        let section = MediaSection::Answer(RemoteAnswerMediaSection::new(
            &self.ice_parameters,
            &self.dtls_parameters,
            offer_info,
            answer_rtp_parameters,
        ));

        if let Some(index) = self.mid_to_index.get(&offer_info.mid).copied() {
            self.media_sections[index] = section;
        } else {
            if self.first_mid.is_none() {
                self.first_mid = Some(offer_info.mid.clone());
            }
            let index = self.media_sections.len();
            self.media_sections.push(section);
            self.mid_to_index.insert(offer_info.mid.clone(), index);
        }
        Ok(())
    }

    pub(crate) fn pause_media_section(&mut self, mid: &str) -> Result<()> {
        let section = self.find_media_section_mut(mid)?;
        section.pause();
        Ok(())
    }

    pub(crate) fn resume_receiving_media_section(&mut self, mid: &str) -> Result<()> {
        let section = self.find_media_section_mut(mid)?;
        section.resume();
        Ok(())
    }

    pub(crate) fn resume_sending_media_section(&mut self, mid: &str) -> Result<()> {
        let section = self.find_media_section_mut(mid)?;
        section.resume();
        Ok(())
    }

    /// Closes a media section. Returns true if the media section was closed,
    /// false if it was only disabled because it is the first media section.
    pub(crate) fn close_media_section(&mut self, mid: &str) -> Result<bool> {
        let index = self.find_media_section_index(mid)?;
        if self.first_mid.as_deref() == Some(mid) {
            // Closing the first m section invalidates the bundled transport,
            // so disable it instead.
            self.media_sections[index].pause();
            return Ok(false);
        }
        self.media_sections[index].close();
        Ok(true)
    }

    pub(crate) fn get_sdp(&mut self) -> String {
        self.session_version += 1;

        let mut sdp = String::new();
        sdp.push_str("v=0\r\n");
        sdp.push_str(&format!(
            "o=mediasoup-client-rs 10000 {} IN IP4 0.0.0.0\r\n",
            self.session_version
        ));
        sdp.push_str("s=-\r\n");
        sdp.push_str("t=0 0\r\n");
        sdp.push_str("a=ice-options:ice2\r\n");
        if self.ice_parameters.ice_lite == Some(true) {
            sdp.push_str("a=ice-lite\r\n");
        }
        sdp.push_str("a=msid-semantic: WMS *\r\n");
        if let Some(fingerprint) = self.preferred_fingerprint() {
            sdp.push_str(&format!(
                "a=fingerprint:{} {}\r\n",
                fingerprint_algorithm(fingerprint),
                fingerprint.value_string()
            ));
        }
        let bundle_mids: Vec<&str> = self
            .media_sections
            .iter()
            .filter(|section| !section.closed())
            .map(|section| section.mid())
            .collect();
        if !bundle_mids.is_empty() {
            sdp.push_str(&format!("a=group:BUNDLE {}\r\n", bundle_mids.join(" ")));
        }
        if self.extmap_allow_mixed {
            sdp.push_str("a=extmap-allow-mixed\r\n");
        }
        for section in &self.media_sections {
            section.render(&self.ice_candidates, &mut sdp);
        }
        sdp
    }

    fn preferred_fingerprint(&self) -> Option<&DtlsFingerprint> {
        // rtc-dtls verifies SHA-256 fingerprints only, so prefer it when
        // mediasoup provides multiple fingerprint algorithms.
        self.dtls_parameters
            .fingerprints
            .iter()
            .find(|fingerprint| matches!(fingerprint, DtlsFingerprint::Sha256 { .. }))
            .or_else(|| self.dtls_parameters.fingerprints.last())
    }

    fn find_media_section_index(&self, mid: &str) -> Result<usize> {
        self.mid_to_index
            .get(mid)
            .copied()
            .ok_or_else(|| Error::Sdp(format!("no media section found with mid '{mid}'")))
    }

    fn find_media_section_mut(&mut self, mid: &str) -> Result<&mut MediaSection> {
        let index = self.find_media_section_index(mid)?;
        Ok(&mut self.media_sections[index])
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mediasoup_types::rtp_parameters::{
        MimeTypeAudio, RtcpParameters, RtpCodecParameters, RtpCodecParametersParameters,
    };
    use std::num::{NonZeroU8, NonZeroU32};

    fn ice_parameters() -> IceParameters {
        IceParameters {
            username_fragment: "ufrag".to_owned(),
            password: "pwd".to_owned(),
            ice_lite: Some(true),
        }
    }

    fn dtls_parameters() -> DtlsParameters {
        DtlsParameters {
            role: mediasoup_types::data_structures::DtlsRole::Auto,
            fingerprints: vec![DtlsFingerprint::Sha256 { value: [0; 32] }],
        }
    }

    fn opus_parameters() -> RtpParameters {
        let mut parameters = RtpParameters::default();
        parameters.codecs.push(RtpCodecParameters::Audio {
            mime_type: MimeTypeAudio::Opus,
            payload_type: 100,
            clock_rate: NonZeroU32::new(48_000).unwrap(),
            channels: NonZeroU8::new(2).unwrap(),
            parameters: RtpCodecParametersParameters::default(),
            rtcp_feedback: Vec::new(),
        });
        parameters
            .encodings
            .push(mediasoup_types::rtp_parameters::RtpEncodingParameters {
                ssrc: Some(1234),
                ..Default::default()
            });
        parameters.rtcp = RtcpParameters {
            cname: Some("cname".to_owned()),
            reduced_size: true,
        };
        parameters
    }

    fn video_parameters() -> RtpParameters {
        let mut parameters = RtpParameters::default();
        parameters.codecs.push(RtpCodecParameters::Video {
            mime_type: mediasoup_types::rtp_parameters::MimeTypeVideo::H264,
            payload_type: 102,
            clock_rate: NonZeroU32::new(90_000).unwrap(),
            parameters: RtpCodecParametersParameters::default(),
            rtcp_feedback: Vec::new(),
        });
        parameters.header_extensions.push(
            mediasoup_types::rtp_parameters::RtpHeaderExtensionParameters {
                uri: mediasoup_types::rtp_parameters::RtpHeaderExtensionUri::Mid,
                id: 1,
                encrypt: false,
            },
        );
        parameters
    }

    #[test]
    fn builds_offer_and_recycles_closed_section() {
        let mut remote_sdp = RemoteSdp::new(
            ice_parameters(),
            vec![IceCandidate {
                foundation: "f".to_owned(),
                priority: 1,
                address: "127.0.0.1".to_owned(),
                protocol: Protocol::Udp,
                port: 4444,
                r#type: IceCandidateType::Host,
                tcp_type: None,
            }],
            dtls_parameters(),
        );
        remote_sdp.receive("0", MediaKind::Audio, &opus_parameters(), "stream", "track");
        let sdp = remote_sdp.get_sdp();
        assert!(sdp.contains("a=ice-lite\r\n"));
        assert!(sdp.contains("m=audio 7 UDP/TLS/RTP/SAVPF 100\r\n"));
        assert!(sdp.contains("a=rtpmap:100 opus/48000/2\r\n"));
        assert!(sdp.contains("a=ssrc:1234 cname:cname\r\n"));
        assert!(sdp.contains("a=group:BUNDLE 0\r\n"));

        assert!(!remote_sdp.close_media_section("0").unwrap());
        remote_sdp.receive(
            "1",
            MediaKind::Video,
            &opus_parameters(),
            "stream",
            "track2",
        );
        assert!(remote_sdp.has_mid("1"));
        assert!(remote_sdp.close_media_section("1").unwrap());
        assert!(
            remote_sdp
                .get_sdp()
                .contains("m=video 0 UDP/TLS/RTP/SAVPF 0\r\n")
        );
        remote_sdp.receive(
            "2",
            MediaKind::Video,
            &opus_parameters(),
            "stream",
            "track3",
        );
        assert!(!remote_sdp.has_mid("1"));
        assert!(remote_sdp.has_mid("2"));
        let sdp = remote_sdp.get_sdp();
        assert!(sdp.contains("a=group:BUNDLE 0 2\r\n"));
    }

    #[test]
    fn builds_answer_with_simulcast_and_pause_resume() {
        let mut remote_sdp = RemoteSdp::new(ice_parameters(), vec![], dtls_parameters());
        remote_sdp.update_dtls_role(DtlsRole::Server);
        remote_sdp.set_session_extmap_allow_mixed();
        let offer_info = OfferMediaSectionInfo {
            mid: "0".to_owned(),
            kind: MediaKind::Video,
            extmap_uris: vec!["urn:ietf:params:rtp-hdrext:sdes:mid".to_owned()],
            extmap_allow_mixed: true,
            simulcast: Some(crate::sdp_utils::SimulcastOffer {
                list: "r0;r1".to_owned(),
                rids: vec!["r0".to_owned(), "r1".to_owned()],
            }),
            cname: Some("cname".to_owned()),
            msid: Some("stream track".to_owned()),
        };
        remote_sdp.send(&offer_info, &video_parameters()).unwrap();

        let sdp = remote_sdp.get_sdp();
        assert!(sdp.contains("a=group:BUNDLE 0\r\n"));
        assert!(sdp.contains("m=video 7 UDP/TLS/RTP/SAVPF 102\r\n"));
        assert!(sdp.contains("a=mid:0\r\n"));
        assert!(sdp.contains("a=setup:passive\r\n"));
        assert!(sdp.contains("a=recvonly\r\n"));
        assert!(sdp.contains("a=simulcast:recv r0;r1\r\n"));
        assert!(sdp.contains("a=rid:r0 recv\r\n"));
        assert!(sdp.contains("a=rid:r1 recv\r\n"));
        assert!(sdp.contains("a=extmap:1 urn:ietf:params:rtp-hdrext:sdes:mid\r\n"));
        assert!(sdp.contains("a=extmap-allow-mixed\r\n"));

        remote_sdp.pause_media_section("0").unwrap();
        assert!(remote_sdp.get_sdp().contains("a=inactive\r\n"));
        remote_sdp.resume_sending_media_section("0").unwrap();
        assert!(remote_sdp.get_sdp().contains("a=recvonly\r\n"));
        assert!(!remote_sdp.close_media_section("0").unwrap());
        assert!(remote_sdp.get_sdp().contains("a=inactive\r\n"));
    }

    #[test]
    fn closes_second_answer_media_section_with_payload_type_zero() {
        let mut remote_sdp = RemoteSdp::new(ice_parameters(), vec![], dtls_parameters());
        let audio_offer = OfferMediaSectionInfo {
            mid: "0".to_owned(),
            kind: MediaKind::Audio,
            extmap_uris: vec![],
            extmap_allow_mixed: false,
            simulcast: None,
            cname: Some("audio-cname".to_owned()),
            msid: Some("stream audio".to_owned()),
        };
        let video_offer = OfferMediaSectionInfo {
            mid: "1".to_owned(),
            kind: MediaKind::Video,
            extmap_uris: vec![],
            extmap_allow_mixed: false,
            simulcast: None,
            cname: Some("video-cname".to_owned()),
            msid: Some("stream video".to_owned()),
        };
        remote_sdp.send(&audio_offer, &opus_parameters()).unwrap();
        remote_sdp.send(&video_offer, &video_parameters()).unwrap();

        assert!(remote_sdp.close_media_section("1").unwrap());

        let sdp = remote_sdp.get_sdp();
        assert!(sdp.contains("m=video 0 UDP/TLS/RTP/SAVPF 0\r\n"));
        assert!(!sdp.contains("m=video 0 UDP/TLS/RTP/SAVPF 102\r\n"));
    }
}
