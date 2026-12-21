//! webrtc 0.21 handler for receiving media from mediasoup.

use crate::error::{Error, Result};
use crate::ortc::{self, ExtendedRtpCapabilities};
use crate::remote_sdp::RemoteSdp;
use crate::sdp_utils::{
    extract_dtls_parameters, extract_rtp_capabilities, format_parameters, parse_offer_media_section,
};
use crate::transport::TransportState;
use async_trait::async_trait;
use futures::channel::oneshot;
use mediasoup_types::data_structures::{DtlsParameters, DtlsRole, IceCandidate, IceParameters};
use mediasoup_types::rtp_parameters::{
    MediaKind, RtpCapabilities, RtpCodecCapability, RtpCodecParameters, RtpEncodingParameters,
    RtpParameters,
};
use rtc::interceptor::{
    Attribute, Interceptor, Packet as InterceptorPacket, Slot, StreamInfo, TaggedPacket,
};
use rtc::rtcp::payload_feedbacks::full_intra_request::FullIntraRequest;
use rtc::rtcp::payload_feedbacks::picture_loss_indication::PictureLossIndication;
use rtc::rtp_transceiver::rtp_sender::{
    RTCPFeedback, RTCRtpCodec, RTCRtpCodecParameters, RTCRtpCodingParameters,
    RTCRtpEncodingParameters as WebRtcEncodingParameters, RTCRtpHeaderExtensionCapability,
    RtpCodecKind,
};
use rtc::sansio::Protocol;
use rtc::shared::error::Error as RtcError;
use std::collections::{HashMap, VecDeque};
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use webrtc::media_stream::track_local::TrackLocal;
use webrtc::media_stream::track_remote::TrackRemote;
use webrtc::peer_connection::{
    MediaEngine, PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler,
    RTCConfiguration, RTCConfigurationBuilder, RTCIceServer, RTCIceTransportPolicy,
    RTCPeerConnectionState, RTCSessionDescription, Registry, register_default_interceptors,
};
use webrtc::rtp_transceiver::{RTCRtpTransceiverDirection, RTCRtpTransceiverInit, RtpTransceiver};
use webrtc::runtime::{Runtime, default_runtime};

pub(crate) type ConnectFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
pub(crate) type ConnectCallback = Arc<dyn Fn(DtlsParameters) -> ConnectFuture + Send + Sync>;

pub(crate) struct ReceiveResult {
    pub local_id: String,
    pub track_rx: oneshot::Receiver<Arc<dyn TrackRemote>>,
}

pub(crate) struct SendResult {
    pub local_id: String,
    pub rtp_parameters: RtpParameters,
}

pub(crate) struct HandlerConfig {
    pub ice_parameters: IceParameters,
    pub ice_candidates: Vec<IceCandidate>,
    pub dtls_parameters: DtlsParameters,
    pub listen_ip: Option<IpAddr>,
    pub ice_servers: Vec<RTCIceServer>,
    pub ice_transport_policy: RTCIceTransportPolicy,
}

#[derive(Default)]
struct TrackRegistry {
    tracks: HashMap<String, Arc<dyn TrackRemote>>,
    waiters: HashMap<String, Vec<oneshot::Sender<Arc<dyn TrackRemote>>>>,
}

impl TrackRegistry {
    fn register_waiter(&mut self, track_id: &str) -> oneshot::Receiver<Arc<dyn TrackRemote>> {
        let (tx, rx) = oneshot::channel();
        if let Some(track) = self.tracks.get(track_id) {
            let _ = tx.send(Arc::clone(track));
        } else {
            self.waiters
                .entry(track_id.to_owned())
                .or_default()
                .push(tx);
        }
        rx
    }

    fn remove_waiter(&mut self, track_id: &str) {
        self.waiters.remove(track_id);
    }

    fn remove_track(&mut self, track_id: &str) -> Option<Arc<dyn TrackRemote>> {
        self.waiters.remove(track_id);
        self.tracks.remove(track_id)
    }

    fn on_track(&mut self, track_id: String, track: Arc<dyn TrackRemote>) {
        self.tracks.insert(track_id.clone(), Arc::clone(&track));
        if let Some(waiters) = self.waiters.remove(&track_id) {
            for waiter in waiters {
                let _ = waiter.send(Arc::clone(&track));
            }
        }
    }

    fn close(&mut self) {
        self.waiters.clear();
        self.tracks.clear();
    }
}

#[derive(Clone)]
struct NoopEventHandler;

#[async_trait]
impl PeerConnectionEventHandler for NoopEventHandler {}

struct KeyframeRequestInterceptor {
    read_queue: VecDeque<TaggedPacket>,
    write_queue: VecDeque<TaggedPacket>,
}

impl KeyframeRequestInterceptor {
    fn new() -> Self {
        Self {
            read_queue: VecDeque::new(),
            write_queue: VecDeque::new(),
        }
    }
}

pub(crate) fn is_keyframe_request(packet: &dyn rtc::rtcp::Packet) -> bool {
    let payload = packet.as_any();
    payload.is::<PictureLossIndication>() || payload.is::<FullIntraRequest>()
}

impl Protocol<TaggedPacket, TaggedPacket, ()> for KeyframeRequestInterceptor {
    type Rout = TaggedPacket;
    type Wout = TaggedPacket;
    type Eout = ();
    type Error = RtcError;
    type Time = std::time::Instant;

    fn handle_read(&mut self, mut msg: TaggedPacket) -> std::result::Result<(), Self::Error> {
        if let InterceptorPacket::Rtcp(packets) = &msg.message.packet
            && packets
                .iter()
                .any(|packet| is_keyframe_request(packet.as_ref()))
        {
            msg.message.add(Attribute::DeliverToApplication);
        }
        self.read_queue.push_back(msg);
        Ok(())
    }

    fn poll_read(&mut self) -> Option<Self::Rout> {
        self.read_queue.pop_front()
    }

    fn handle_write(&mut self, msg: TaggedPacket) -> std::result::Result<(), Self::Error> {
        self.write_queue.push_back(msg);
        Ok(())
    }

    fn poll_write(&mut self) -> Option<Self::Wout> {
        self.write_queue.pop_front()
    }
}

impl Interceptor for KeyframeRequestInterceptor {
    fn bind_local_stream(&mut self, _info: &StreamInfo) {}
    fn unbind_local_stream(&mut self, _info: &StreamInfo) {}
    fn bind_remote_stream(&mut self, _info: &StreamInfo) {}
    fn unbind_remote_stream(&mut self, _info: &StreamInfo) {}
}

struct EventSink {
    state: Arc<Mutex<TransportState>>,
    tracks: Arc<Mutex<TrackRegistry>>,
}

#[async_trait]
impl PeerConnectionEventHandler for EventSink {
    async fn on_connection_state_change(&self, state: RTCPeerConnectionState) {
        let mapped = match state {
            RTCPeerConnectionState::New => TransportState::New,
            RTCPeerConnectionState::Connecting => TransportState::Connecting,
            RTCPeerConnectionState::Connected => TransportState::Connected,
            RTCPeerConnectionState::Disconnected => TransportState::Disconnected,
            RTCPeerConnectionState::Failed => TransportState::Failed,
            RTCPeerConnectionState::Closed => TransportState::Closed,
            _ => return,
        };
        let mut current = self.state.lock().expect("transport state lock");
        if *current != TransportState::Closed {
            *current = mapped;
        }
    }

    async fn on_track(&self, track: Arc<dyn TrackRemote>) {
        let track_id = track.track_id().await;
        self.tracks
            .lock()
            .expect("track registry lock")
            .on_track(track_id, track);
    }
}

fn configure_media_engine(
    media_engine: &mut MediaEngine,
    capabilities: &RtpCapabilities,
) -> Result<()> {
    for codec in &capabilities.codecs {
        let kind = ortc::codec_capability_kind(codec);
        let Some(payload_type) = ortc::codec_capability_preferred_payload_type(codec) else {
            return Err(Error::RtpCapabilities(
                "missing codec.preferredPayloadType".to_owned(),
            ));
        };
        let channels = match kind {
            MediaKind::Audio => u16::from(ortc::codec_capability_channels(codec).unwrap_or(1)),
            MediaKind::Video => 0,
        };
        let rtcp_feedback = ortc::codec_capability_rtcp_feedback(codec)
            .iter()
            .map(|feedback| {
                let (typ, parameter) = feedback.as_type_parameter();
                RTCPFeedback {
                    typ: typ.to_owned(),
                    parameter: parameter.to_owned(),
                }
            })
            .collect();
        let rtp_codec = RTCRtpCodec {
            mime_type: ortc::codec_capability_mime_string(codec).to_owned(),
            clock_rate: ortc::codec_capability_clock_rate(codec),
            channels,
            sdp_fmtp_line: format_parameters(ortc::codec_capability_parameters(codec)),
            rtcp_feedback,
        };
        let codec_kind = match kind {
            MediaKind::Audio => RtpCodecKind::Audio,
            MediaKind::Video => RtpCodecKind::Video,
        };
        media_engine.register_codec(
            RTCRtpCodecParameters {
                rtp_codec,
                payload_type,
            },
            codec_kind,
        )?;
    }

    for extension in &capabilities.header_extensions {
        let kind = match extension.kind {
            MediaKind::Audio => RtpCodecKind::Audio,
            MediaKind::Video => RtpCodecKind::Video,
        };
        media_engine.register_header_extension(
            RTCRtpHeaderExtensionCapability {
                uri: extension.uri.as_str().to_owned(),
            },
            kind,
            None,
        )?;
    }

    Ok(())
}

/// Queries the RTP capabilities of webrtc 0.21 by creating a temporary offer.
pub(crate) async fn get_native_rtp_capabilities() -> Result<RtpCapabilities> {
    let mut media_engine = MediaEngine::default();
    media_engine.register_default_codecs()?;
    let registry = register_default_interceptors(Registry::new(), &mut media_engine)?;
    let addr = SocketAddr::from(([127, 0, 0, 1], 0));
    let pc = PeerConnectionBuilder::new()
        .with_configuration(RTCConfigurationBuilder::new().build())
        .with_media_engine(media_engine)
        .with_interceptor_registry(registry)
        .with_handler(Arc::new(NoopEventHandler))
        .with_udp_addrs(vec![addr])
        .build()
        .await?;

    let init = RTCRtpTransceiverInit {
        direction: RTCRtpTransceiverDirection::Recvonly,
        ..Default::default()
    };
    pc.add_transceiver_from_kind(RtpCodecKind::Audio, Some(init.clone()))
        .await?;
    pc.add_transceiver_from_kind(RtpCodecKind::Video, Some(init))
        .await?;
    let offer = pc.create_offer(None).await?;
    pc.close().await?;

    let capabilities = extract_rtp_capabilities(&offer.sdp);
    ortc::validate_and_normalize_rtp_capabilities(&capabilities)?;
    Ok(capabilities)
}

pub(crate) struct Handler {
    pc: Arc<dyn PeerConnection>,
    runtime: Arc<dyn Runtime>,
    remote_sdp: Mutex<RemoteSdp>,
    state: Arc<Mutex<TransportState>>,
    tracks: Arc<Mutex<TrackRegistry>>,
    send_extended_rtp_capabilities: Option<ExtendedRtpCapabilities>,
    connect_callback: Mutex<Option<ConnectCallback>>,
    dtls_setup_done: AtomicBool,
    next_mid: AtomicUsize,
    op_lock: futures::lock::Mutex<()>,
}

impl Handler {
    pub(crate) async fn new(
        config: HandlerConfig,
        recv_rtp_capabilities: &RtpCapabilities,
        state: Arc<Mutex<TransportState>>,
    ) -> Result<Self> {
        Self::build(config, recv_rtp_capabilities, None, state).await
    }

    pub(crate) async fn new_send(
        config: HandlerConfig,
        send_rtp_capabilities: &RtpCapabilities,
        extended_rtp_capabilities: ExtendedRtpCapabilities,
        state: Arc<Mutex<TransportState>>,
    ) -> Result<Self> {
        Self::build(
            config,
            send_rtp_capabilities,
            Some(extended_rtp_capabilities),
            state,
        )
        .await
    }

    async fn build(
        config: HandlerConfig,
        capabilities: &RtpCapabilities,
        send_extended_rtp_capabilities: Option<ExtendedRtpCapabilities>,
        state: Arc<Mutex<TransportState>>,
    ) -> Result<Self> {
        let mut media_engine = MediaEngine::default();
        configure_media_engine(&mut media_engine, capabilities)?;
        let mut registry = register_default_interceptors(Registry::new(), &mut media_engine)?;
        if send_extended_rtp_capabilities.is_some() {
            registry = registry.with(Slot::from(14_000), KeyframeRequestInterceptor::new());
        }

        let tracks = Arc::new(Mutex::new(TrackRegistry::default()));
        let sink = Arc::new(EventSink {
            state: Arc::clone(&state),
            tracks: Arc::clone(&tracks),
        });
        let ip = config
            .listen_ip
            .unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        let addr = SocketAddr::new(ip, 0);
        let runtime = default_runtime().ok_or_else(|| {
            Error::WebRtc(webrtc::error::Error::Other(
                "no async runtime found".to_owned(),
            ))
        })?;
        let pc = PeerConnectionBuilder::new()
            .with_configuration(build_rtc_configuration(
                config.ice_servers,
                config.ice_transport_policy,
            ))
            .with_media_engine(media_engine)
            .with_interceptor_registry(registry)
            .with_handler(sink)
            .with_udp_addrs(vec![addr])
            .with_runtime(Arc::clone(&runtime))
            .build()
            .await?;
        let pc: Arc<dyn PeerConnection> = Arc::new(pc);

        Ok(Self {
            pc,
            runtime,
            remote_sdp: Mutex::new(RemoteSdp::new(
                config.ice_parameters,
                config.ice_candidates,
                config.dtls_parameters,
            )),
            state,
            tracks,
            send_extended_rtp_capabilities,
            connect_callback: Mutex::new(None),
            dtls_setup_done: AtomicBool::new(false),
            next_mid: AtomicUsize::new(0),
            op_lock: futures::lock::Mutex::new(()),
        })
    }

    pub(crate) fn set_connect_callback(&self, callback: ConnectCallback) {
        *self.connect_callback.lock().expect("connect callback lock") = Some(callback);
    }

    pub(crate) fn has_connect_callback(&self) -> bool {
        self.connect_callback
            .lock()
            .expect("connect callback lock")
            .is_some()
    }

    pub(crate) fn is_transport_ready(&self) -> bool {
        self.dtls_setup_done.load(Ordering::SeqCst)
    }

    pub(crate) fn is_closed(&self) -> bool {
        *self.state.lock().expect("transport state lock") == TransportState::Closed
    }

    pub(crate) async fn receive(
        &self,
        track_id: &str,
        kind: MediaKind,
        rtp_parameters: RtpParameters,
        stream_id: Option<String>,
    ) -> Result<ReceiveResult> {
        let _guard = self.op_lock.lock().await;
        if self.is_closed() {
            return Err(Error::InvalidState("closed"));
        }

        let (local_id, offer_sdp) = {
            let mut remote_sdp = self.remote_sdp.lock().expect("remote sdp lock");
            let local_id = match &rtp_parameters.mid {
                Some(mid) => mid.clone(),
                None => loop {
                    let candidate = self.next_mid.fetch_add(1, Ordering::SeqCst).to_string();
                    if !remote_sdp.has_mid(&candidate) {
                        break candidate;
                    }
                },
            };
            let stream_id = stream_id
                .or_else(|| msid_stream_id(&rtp_parameters))
                .or_else(|| rtp_parameters.rtcp.cname.clone())
                .unwrap_or_else(|| "-".to_owned());
            remote_sdp.receive(&local_id, kind, &rtp_parameters, &stream_id, track_id);
            (local_id, remote_sdp.get_sdp())
        };

        let offer = RTCSessionDescription::offer(offer_sdp)?;
        self.pc.set_remote_description(offer).await?;
        let answer = self.pc.create_answer(None).await?;

        if !self.is_transport_ready() {
            self.setup_transport(&answer.sdp, None).await?;
        }

        let track_rx = self
            .tracks
            .lock()
            .expect("track registry lock")
            .register_waiter(track_id);
        if let Err(error) = self.pc.set_local_description(answer).await {
            self.tracks
                .lock()
                .expect("track registry lock")
                .remove_waiter(track_id);
            return Err(error.into());
        }

        Ok(ReceiveResult { local_id, track_rx })
    }

    pub(crate) async fn send(
        &self,
        kind: MediaKind,
        track: Arc<dyn TrackLocal>,
        encodings: Vec<RtpEncodingParameters>,
        codec: Option<&RtpCodecCapability>,
    ) -> Result<SendResult> {
        let _guard = self.op_lock.lock().await;
        if self.is_closed() {
            return Err(Error::InvalidState("closed"));
        }
        let extended = self
            .send_extended_rtp_capabilities
            .as_ref()
            .ok_or(Error::Unsupported("not a sending transport"))?;

        let mut sending_rtp_parameters = ortc::get_sending_rtp_parameters(kind, extended);
        sending_rtp_parameters.codecs = ortc::reduce_codecs(sending_rtp_parameters.codecs, codec)?;
        let mut sending_remote_rtp_parameters =
            ortc::get_sending_remote_rtp_parameters(kind, extended);
        sending_remote_rtp_parameters.codecs =
            ortc::reduce_codecs(sending_remote_rtp_parameters.codecs, codec)?;
        let selected_codec = sending_rtp_parameters
            .codecs
            .first()
            .ok_or_else(|| Error::RtpParameters("no matching codec found".to_owned()))?;
        let webrtc_codec = to_webrtc_codec(selected_codec);

        let track_media = track.track().await;
        let (ms_encodings, webrtc_encodings) =
            normalize_send_encodings(encodings, track_media.codings(), webrtc_codec);
        let init = RTCRtpTransceiverInit {
            direction: RTCRtpTransceiverDirection::Sendonly,
            streams: Vec::new(),
            send_encodings: webrtc_encodings,
        };
        let transceiver = self
            .pc
            .add_transceiver_from_track(track.clone(), Some(init))
            .await?;

        let result = async {
            let offer = self.pc.create_offer(None).await?;
            if !self.is_transport_ready() {
                self.setup_transport(&offer.sdp, Some(DtlsRole::Client))
                    .await?;
                self.remote_sdp
                    .lock()
                    .expect("remote sdp lock")
                    .update_dtls_role(DtlsRole::Server);
            }
            self.pc.set_local_description(offer.clone()).await?;
            let local_id = transceiver
                .mid()
                .await?
                .ok_or_else(|| Error::Sdp("missing mid in offer".to_owned()))?;
            let local_sdp = self
                .pc
                .local_description()
                .await
                .map(|description| description.sdp)
                .unwrap_or(offer.sdp);
            let offer_info = parse_offer_media_section(&local_sdp, &local_id)?;
            if offer_info.extmap_allow_mixed {
                self.remote_sdp
                    .lock()
                    .expect("remote sdp lock")
                    .set_session_extmap_allow_mixed();
            }

            sending_rtp_parameters.mid = Some(local_id.clone());
            sending_rtp_parameters.rtcp.cname = offer_info
                .cname
                .clone()
                .or_else(|| Some(track_media.stream_id().to_string()));
            sending_rtp_parameters.msid = offer_info.msid.clone().or_else(|| {
                Some(format!(
                    "{} {}",
                    track_media.stream_id(),
                    track_media.track_id()
                ))
            });
            sending_rtp_parameters.encodings = ms_encodings;

            let answer_sdp = {
                let mut remote_sdp = self.remote_sdp.lock().expect("remote sdp lock");
                remote_sdp.send(&offer_info, &sending_remote_rtp_parameters)?;
                remote_sdp.get_sdp()
            };
            let answer = RTCSessionDescription::answer(answer_sdp)?;
            self.pc.set_remote_description(answer).await?;
            Ok(SendResult {
                local_id,
                rtp_parameters: sending_rtp_parameters,
            })
        }
        .await;

        if result.is_err() {
            let _ = transceiver.stop().await;
        }
        result
    }

    pub(crate) async fn pause_receiving(&self, mid: &str) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        if self.is_closed() {
            return Err(Error::InvalidState("closed"));
        }
        let offer_sdp = {
            let mut remote_sdp = self.remote_sdp.lock().expect("remote sdp lock");
            remote_sdp.pause_media_section(mid)?;
            remote_sdp.get_sdp()
        };
        self.renegotiate(offer_sdp).await
    }

    pub(crate) async fn resume_receiving(&self, mid: &str) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        if self.is_closed() {
            return Err(Error::InvalidState("closed"));
        }
        let offer_sdp = {
            let mut remote_sdp = self.remote_sdp.lock().expect("remote sdp lock");
            remote_sdp.resume_receiving_media_section(mid)?;
            remote_sdp.get_sdp()
        };
        self.renegotiate(offer_sdp).await
    }

    pub(crate) async fn stop_receiving(&self, mid: &str, track_id: &str) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        let removed_track = self
            .tracks
            .lock()
            .expect("track registry lock")
            .remove_track(track_id);
        if let Some(track) = removed_track {
            track.stop().await;
        }
        if self.is_closed() {
            return Ok(());
        }
        let offer_sdp = {
            let mut remote_sdp = self.remote_sdp.lock().expect("remote sdp lock");
            remote_sdp.close_media_section(mid)?;
            remote_sdp.get_sdp()
        };
        self.renegotiate(offer_sdp).await
    }

    pub(crate) async fn pause_sending(&self, mid: &str) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        if self.is_closed() {
            return Err(Error::InvalidState("closed"));
        }
        let transceiver = self.find_transceiver(mid).await?;
        transceiver
            .set_direction(RTCRtpTransceiverDirection::Inactive)
            .await?;
        self.remote_sdp
            .lock()
            .expect("remote sdp lock")
            .pause_media_section(mid)?;
        self.renegotiate_sending().await
    }

    pub(crate) async fn resume_sending(&self, mid: &str) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        if self.is_closed() {
            return Err(Error::InvalidState("closed"));
        }
        let transceiver = self.find_transceiver(mid).await?;
        transceiver
            .set_direction(RTCRtpTransceiverDirection::Sendonly)
            .await?;
        self.remote_sdp
            .lock()
            .expect("remote sdp lock")
            .resume_sending_media_section(mid)?;
        self.renegotiate_sending().await
    }

    pub(crate) async fn stop_sending(&self, mid: &str) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        if self.is_closed() {
            return Ok(());
        }
        let transceiver = self.find_transceiver(mid).await?;
        if let Some(sender) = transceiver.sender().await? {
            self.pc.remove_track(&sender).await?;
        }
        let closed = self
            .remote_sdp
            .lock()
            .expect("remote sdp lock")
            .close_media_section(mid)?;
        if closed {
            let _ = transceiver.stop().await;
        }
        self.renegotiate_sending().await
    }

    pub(crate) async fn close(&self) -> Result<()> {
        let _guard = self.op_lock.lock().await;
        if self.is_closed() {
            return Ok(());
        }
        {
            *self.state.lock().expect("transport state lock") = TransportState::Closed;
        }
        self.tracks.lock().expect("track registry lock").close();
        self.pc.close().await?;
        Ok(())
    }

    /// Closes the shared PeerConnection from `Drop` even if Consumers or
    /// Producers outlive the Transport. The transport also marks those handles
    /// closed synchronously; their tracks are not stopped here because closing
    /// the PeerConnection releases them.
    pub(crate) fn close_on_drop(&self) {
        if self.is_closed() {
            return;
        }
        *self.state.lock().expect("transport state lock") = TransportState::Closed;
        self.tracks.lock().expect("track registry lock").close();
        let pc = Arc::clone(&self.pc);
        // `Drop` cannot await, so run the async close on the runtime's reactor
        // pool, which also works when the transport is dropped outside an
        // ambient executor.
        let _ = self.runtime.spawn_reactor(
            1,
            Box::pin(async move {
                let _ = pc.close().await;
            }),
        );
    }

    async fn setup_transport(&self, local_sdp: &str, forced_role: Option<DtlsRole>) -> Result<()> {
        let mut dtls_parameters = extract_dtls_parameters(local_sdp)?;
        if let Some(role) = forced_role {
            dtls_parameters.role = role;
        }
        let callback = self
            .connect_callback
            .lock()
            .expect("connect callback lock")
            .clone();
        let Some(callback) = callback else {
            return Err(Error::InvalidState("no connect handler set on transport"));
        };
        callback(dtls_parameters).await?;
        self.dtls_setup_done.store(true, Ordering::SeqCst);
        Ok(())
    }

    async fn find_transceiver(&self, mid: &str) -> Result<Arc<dyn RtpTransceiver>> {
        for transceiver in self.pc.get_transceivers().await {
            if transceiver.mid().await?.as_deref() == Some(mid) {
                return Ok(transceiver);
            }
        }
        Err(Error::InvalidState("associated transceiver not found"))
    }

    async fn renegotiate_sending(&self) -> Result<()> {
        let offer = self.pc.create_offer(None).await?;
        self.pc.set_local_description(offer).await?;
        let answer_sdp = self.remote_sdp.lock().expect("remote sdp lock").get_sdp();
        let answer = RTCSessionDescription::answer(answer_sdp)?;
        self.pc.set_remote_description(answer).await?;
        Ok(())
    }

    async fn renegotiate(&self, offer_sdp: String) -> Result<()> {
        let offer = RTCSessionDescription::offer(offer_sdp)?;
        self.pc.set_remote_description(offer).await?;
        let answer = self.pc.create_answer(None).await?;
        self.pc.set_local_description(answer).await?;
        Ok(())
    }
}

fn msid_stream_id(rtp_parameters: &RtpParameters) -> Option<String> {
    let msid = rtp_parameters.msid.as_deref()?;
    msid.split_whitespace()
        .next()
        .filter(|stream_id| !stream_id.is_empty())
        .map(str::to_owned)
}

fn normalize_send_encodings(
    encodings: Vec<RtpEncodingParameters>,
    track_codings: &[WebRtcEncodingParameters],
    codec: RTCRtpCodec,
) -> (Vec<RtpEncodingParameters>, Vec<WebRtcEncodingParameters>) {
    let mut ms_encodings = if encodings.is_empty() {
        if track_codings.is_empty() {
            vec![RtpEncodingParameters {
                ssrc: Some(rand::random::<u32>()),
                ..Default::default()
            }]
        } else {
            track_codings
                .iter()
                .map(|coding| {
                    let mut encoding = RtpEncodingParameters {
                        ssrc: coding
                            .rtp_coding_parameters
                            .ssrc
                            .or_else(|| Some(rand::random::<u32>())),
                        rid: Some(coding.rtp_coding_parameters.rid.clone())
                            .filter(|rid| !rid.is_empty()),
                        ..Default::default()
                    };
                    if coding.max_bitrate > 0 {
                        encoding.max_bitrate = Some(u64::from(coding.max_bitrate));
                    }
                    encoding
                })
                .collect()
        }
    } else {
        let input_len = encodings.len();
        encodings
            .into_iter()
            .enumerate()
            .map(|(index, mut encoding)| {
                let track_coding = track_codings.get(index);
                if encoding.ssrc.is_none() {
                    encoding.ssrc = track_coding
                        .and_then(|coding| coding.rtp_coding_parameters.ssrc)
                        .or_else(|| Some(rand::random::<u32>()));
                }
                let track_rid = track_coding
                    .map(|coding| coding.rtp_coding_parameters.rid.clone())
                    .filter(|rid| !rid.is_empty());
                encoding.rid = encoding
                    .rid
                    .filter(|rid| !rid.is_empty())
                    .or(track_rid)
                    .or_else(|| (input_len > 1).then(|| format!("r{index}")));
                encoding
            })
            .collect()
    };

    if ms_encodings.len() > 1 {
        for (index, encoding) in ms_encodings.iter_mut().enumerate() {
            if encoding.rid.is_none() {
                encoding.rid = Some(format!("r{index}"));
            }
        }
    }

    let webrtc_encodings = ms_encodings
        .iter()
        .map(|encoding| WebRtcEncodingParameters {
            rtp_coding_parameters: RTCRtpCodingParameters {
                rid: encoding.rid.clone().unwrap_or_default(),
                ssrc: encoding.ssrc,
                rtx: None,
                fec: None,
            },
            active: true,
            codec: codec.clone(),
            max_bitrate: encoding
                .max_bitrate
                .map(|bitrate| bitrate.min(u64::from(u32::MAX)) as u32)
                .unwrap_or(0),
            max_framerate: None,
            scale_resolution_down_by: None,
        })
        .collect();

    (ms_encodings, webrtc_encodings)
}

fn to_webrtc_codec(codec: &RtpCodecParameters) -> RTCRtpCodec {
    let channels = match codec {
        RtpCodecParameters::Audio { channels, .. } => u16::from(channels.get()),
        RtpCodecParameters::Video { .. } => 0,
    };
    let rtcp_feedback = codec
        .rtcp_feedback()
        .iter()
        .map(|feedback| {
            let (typ, parameter) = feedback.as_type_parameter();
            RTCPFeedback {
                typ: typ.to_owned(),
                parameter: parameter.to_owned(),
            }
        })
        .collect();
    RTCRtpCodec {
        mime_type: ortc::codec_parameters_mime_string(codec).to_owned(),
        clock_rate: ortc::codec_parameters_clock_rate(codec),
        channels,
        sdp_fmtp_line: format_parameters(codec.parameters()),
        rtcp_feedback,
    }
}

fn build_rtc_configuration(
    ice_servers: Vec<RTCIceServer>,
    ice_transport_policy: RTCIceTransportPolicy,
) -> RTCConfiguration {
    RTCConfigurationBuilder::new()
        .with_ice_servers(ice_servers)
        .with_ice_transport_policy(ice_transport_policy)
        .build()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::consumer::{Consumer, ConsumerInit};
    use crate::producer::{Producer, ProducerInit};
    use mediasoup_types::data_structures::{DtlsFingerprint, IceCandidateType, Protocol};
    use mediasoup_types::rtp_parameters::{
        MimeTypeAudio, RtcpParameters, RtpCodecCapability, RtpCodecParameters,
        RtpCodecParametersParameters,
    };
    use rtc::interceptor::AttributedPacket;
    use rtc::rtcp::receiver_report::ReceiverReport;
    use rtc::sansio::Protocol as _;
    use rtc::shared::TransportContext;
    use std::net::Ipv4Addr;
    use std::num::{NonZeroU8, NonZeroU32};
    use std::time::Duration;
    use webrtc::media_stream::MediaStreamTrack;
    use webrtc::media_stream::track_local::static_rtp::TrackLocalStaticRTP;

    fn ice_parameters() -> IceParameters {
        IceParameters {
            username_fragment: "ufrag".to_owned(),
            password: "passwordpasswordpassword".to_owned(),
            ice_lite: Some(true),
        }
    }

    fn ice_candidates() -> Vec<IceCandidate> {
        vec![IceCandidate {
            foundation: "f".to_owned(),
            priority: 1,
            address: "127.0.0.1".to_owned(),
            protocol: Protocol::Udp,
            port: 9999,
            r#type: IceCandidateType::Host,
            tcp_type: None,
        }]
    }

    fn dtls_parameters() -> DtlsParameters {
        DtlsParameters {
            role: DtlsRole::Auto,
            fingerprints: vec![DtlsFingerprint::Sha256 { value: [0; 32] }],
        }
    }

    fn rtcp_packet(packets: Vec<Box<dyn rtc::rtcp::Packet>>) -> TaggedPacket {
        TaggedPacket {
            now: std::time::Instant::now(),
            transport: TransportContext::default(),
            message: AttributedPacket::new(InterceptorPacket::Rtcp(packets)),
        }
    }

    fn recv_capabilities() -> RtpCapabilities {
        RtpCapabilities {
            codecs: vec![RtpCodecCapability::Audio {
                mime_type: MimeTypeAudio::Opus,
                preferred_payload_type: Some(100),
                clock_rate: NonZeroU32::new(48_000).unwrap(),
                channels: NonZeroU8::new(2).unwrap(),
                parameters: RtpCodecParametersParameters::default(),
                rtcp_feedback: vec![],
            }],
            header_extensions: vec![],
        }
    }

    fn consumer_rtp_parameters() -> RtpParameters {
        RtpParameters {
            mid: None,
            codecs: vec![RtpCodecParameters::Audio {
                mime_type: MimeTypeAudio::Opus,
                payload_type: 100,
                clock_rate: NonZeroU32::new(48_000).unwrap(),
                channels: NonZeroU8::new(2).unwrap(),
                parameters: RtpCodecParametersParameters::default(),
                rtcp_feedback: vec![],
            }],
            header_extensions: vec![],
            encodings: vec![mediasoup_types::rtp_parameters::RtpEncodingParameters {
                ssrc: Some(0x1234_5678),
                ..Default::default()
            }],
            rtcp: RtcpParameters {
                cname: Some("cname".to_owned()),
                reduced_size: true,
            },
            msid: None,
        }
    }

    async fn create_consumer() -> (Arc<Handler>, Consumer) {
        let state = Arc::new(Mutex::new(TransportState::New));
        let handler = Arc::new(
            Handler::new(
                HandlerConfig {
                    ice_parameters: ice_parameters(),
                    ice_candidates: ice_candidates(),
                    dtls_parameters: dtls_parameters(),
                    listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
                    ice_servers: Vec::new(),
                    ice_transport_policy: RTCIceTransportPolicy::All,
                },
                &recv_capabilities(),
                state,
            )
            .await
            .expect("failed to create handler"),
        );
        handler.set_connect_callback(Arc::new(|_| Box::pin(async { Ok(()) })));
        let receive = handler
            .receive(
                "consumer-1",
                MediaKind::Audio,
                consumer_rtp_parameters(),
                None,
            )
            .await
            .expect("failed to receive media");
        let consumer = Consumer::new(ConsumerInit {
            id: "consumer-1".to_owned(),
            producer_id: "producer-1".to_owned(),
            kind: MediaKind::Audio,
            rtp_parameters: consumer_rtp_parameters(),
            local_id: receive.local_id,
            track_rx: receive.track_rx,
            handler: Arc::clone(&handler),
            transport_consumers: Arc::downgrade(&Arc::new(Mutex::new(
                std::collections::HashMap::new(),
            ))),
        });
        (handler, consumer)
    }

    async fn create_producer() -> (Arc<Handler>, Producer) {
        let native_capabilities = get_native_rtp_capabilities()
            .await
            .expect("failed to query native capabilities");
        let extended =
            ortc::get_extended_rtp_capabilities(&native_capabilities, &recv_capabilities());
        let send_capabilities = ortc::get_send_rtp_capabilities(&extended);
        let state = Arc::new(Mutex::new(TransportState::New));
        let handler = Arc::new(
            Handler::new_send(
                HandlerConfig {
                    ice_parameters: ice_parameters(),
                    ice_candidates: ice_candidates(),
                    dtls_parameters: dtls_parameters(),
                    listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
                    ice_servers: Vec::new(),
                    ice_transport_policy: RTCIceTransportPolicy::All,
                },
                &send_capabilities,
                extended,
                state,
            )
            .await
            .expect("failed to create send handler"),
        );
        handler.set_connect_callback(Arc::new(|_| Box::pin(async { Ok(()) })));
        let track: Arc<dyn TrackLocal> = Arc::new(TrackLocalStaticRTP::new(MediaStreamTrack::new(
            "stream-1".to_owned(),
            "track-1".to_owned(),
            "audio".to_owned(),
            RtpCodecKind::Audio,
            vec![],
        )));
        let send = handler
            .send(MediaKind::Audio, Arc::clone(&track), Vec::new(), None)
            .await
            .expect("failed to send media");
        let producer = Producer::new(ProducerInit {
            id: "producer-1".to_owned(),
            local_id: send.local_id,
            kind: MediaKind::Audio,
            rtp_parameters: send.rtp_parameters,
            track,
            handler: Arc::clone(&handler),
            transport_producers: Arc::downgrade(&Arc::new(Mutex::new(
                std::collections::HashMap::new(),
            ))),
        });
        (handler, producer)
    }

    #[test]
    fn builds_rtc_configuration_with_ice_options() {
        let ice_servers = vec![RTCIceServer {
            urls: vec!["turn:127.0.0.1:3478".to_owned()],
            username: "user".to_owned(),
            credential: "pass".to_owned(),
        }];

        let configuration =
            build_rtc_configuration(ice_servers.clone(), RTCIceTransportPolicy::Relay);

        assert_eq!(configuration.ice_servers(), ice_servers.as_slice());
        assert_eq!(
            configuration.ice_transport_policy(),
            RTCIceTransportPolicy::Relay
        );
    }

    #[test]
    fn forwards_rtcp_without_keyframe_requests() {
        // Arrange: an interceptor and a compound packet with only a Receiver Report.
        let mut interceptor = KeyframeRequestInterceptor::new();
        let packet = rtcp_packet(vec![Box::new(ReceiverReport::default())]);

        // Act: feed the packet into the interceptor's read path.
        interceptor
            .handle_read(packet)
            .expect("failed to handle read");

        // Assert: the Receiver Report is forwarded unchanged and not marked for the application.
        let forwarded = interceptor
            .poll_read()
            .expect("Receiver Report was dropped");
        let InterceptorPacket::Rtcp(packets) = &forwarded.message.packet else {
            panic!("expected an RTCP packet");
        };
        assert_eq!(packets.len(), 1);
        assert!(packets[0].as_any().is::<ReceiverReport>());
        assert!(!forwarded.message.has(&Attribute::DeliverToApplication));
    }

    #[test]
    fn marks_compound_keyframe_request_for_application_delivery() {
        // Arrange: an interceptor and a compound packet carrying a PLI and a Receiver Report.
        let mut interceptor = KeyframeRequestInterceptor::new();
        let packet = rtcp_packet(vec![
            Box::new(PictureLossIndication::default()),
            Box::new(ReceiverReport::default()),
        ]);

        // Act: feed the compound packet into the interceptor's read path.
        interceptor
            .handle_read(packet)
            .expect("failed to handle read");

        // Assert: both RTCP packets remain and the packet is marked for application delivery.
        let forwarded = interceptor
            .poll_read()
            .expect("compound RTCP packet was dropped");
        let InterceptorPacket::Rtcp(packets) = &forwarded.message.packet else {
            panic!("expected an RTCP packet");
        };
        assert_eq!(packets.len(), 2);
        assert!(packets[0].as_any().is::<PictureLossIndication>());
        assert!(packets[1].as_any().is::<ReceiverReport>());
        assert!(forwarded.message.has(&Attribute::DeliverToApplication));
    }

    #[tokio::test]
    async fn pause_does_not_overwrite_closed_state() {
        let (handler, consumer) = create_consumer().await;
        let guard = handler.op_lock.lock().await;

        let pause_consumer = consumer.clone();
        let pause_task = tokio::spawn(async move { pause_consumer.pause().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let close_consumer = consumer.clone();
        let close_task = tokio::spawn(async move { close_consumer.close().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(guard);

        let close_result = close_task.await.expect("close task panicked");
        let _pause_result = pause_task.await.expect("pause task panicked");
        assert!(close_result.is_ok());
        assert!(consumer.closed());
        assert!(!consumer.paused());
    }

    #[tokio::test]
    async fn resume_does_not_overwrite_closed_state() {
        let (handler, consumer) = create_consumer().await;
        consumer.pause().await.expect("failed to pause consumer");
        let guard = handler.op_lock.lock().await;

        let resume_consumer = consumer.clone();
        let resume_task = tokio::spawn(async move { resume_consumer.resume().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let close_consumer = consumer.clone();
        let close_task = tokio::spawn(async move { close_consumer.close().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(guard);

        let close_result = close_task.await.expect("close task panicked");
        let _resume_result = resume_task.await.expect("resume task panicked");
        assert!(close_result.is_ok());
        assert!(consumer.closed());
        assert!(!consumer.paused());
    }

    #[tokio::test]
    async fn producer_pause_does_not_overwrite_closed_state() {
        let (handler, producer) = create_producer().await;
        let guard = handler.op_lock.lock().await;

        let close_producer = producer.clone();
        let close_task = tokio::spawn(async move { close_producer.close().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let pause_producer = producer.clone();
        let pause_task = tokio::spawn(async move { pause_producer.pause().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(guard);

        let close_result = close_task.await.expect("close task panicked");
        let _pause_result = pause_task.await.expect("pause task panicked");
        assert!(close_result.is_ok());
        assert!(producer.closed());
        assert!(!producer.paused());
    }

    #[tokio::test]
    async fn producer_resume_does_not_overwrite_closed_state() {
        let (handler, producer) = create_producer().await;
        producer.pause().await.expect("failed to pause producer");
        let guard = handler.op_lock.lock().await;

        let close_producer = producer.clone();
        let close_task = tokio::spawn(async move { close_producer.close().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        let resume_producer = producer.clone();
        let resume_task = tokio::spawn(async move { resume_producer.resume().await });
        tokio::time::sleep(Duration::from_millis(20)).await;
        drop(guard);

        let close_result = close_task.await.expect("close task panicked");
        let _resume_result = resume_task.await.expect("resume task panicked");
        assert!(close_result.is_ok());
        assert!(producer.closed());
        assert!(!producer.paused());
    }
}
