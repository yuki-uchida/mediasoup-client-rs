//! webrtc 0.21 handler for receiving media from mediasoup.

use crate::error::{Error, Result};
use crate::ortc;
use crate::remote_sdp::RemoteSdp;
use crate::sdp_utils::{extract_dtls_parameters, extract_rtp_capabilities, format_parameters};
use crate::transport::TransportState;
use async_trait::async_trait;
use futures::channel::oneshot;
use mediasoup_types::data_structures::{DtlsParameters, IceCandidate, IceParameters};
use mediasoup_types::rtp_parameters::{MediaKind, RtpCapabilities, RtpParameters};
use rtc::rtp_transceiver::rtp_sender::{
    RTCPFeedback, RTCRtpCodec, RTCRtpCodecParameters, RTCRtpHeaderExtensionCapability, RtpCodecKind,
};
use std::collections::HashMap;
use std::future::Future;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use webrtc::media_stream::track_remote::TrackRemote;
use webrtc::peer_connection::{
    MediaEngine, PeerConnection, PeerConnectionBuilder, PeerConnectionEventHandler,
    RTCConfigurationBuilder, RTCPeerConnectionState, RTCSessionDescription, Registry,
    register_default_interceptors,
};
use webrtc::rtp_transceiver::{RTCRtpTransceiverDirection, RTCRtpTransceiverInit};

pub(crate) type ConnectFuture = Pin<Box<dyn Future<Output = Result<()>> + Send>>;
pub(crate) type ConnectCallback = Arc<dyn Fn(DtlsParameters) -> ConnectFuture + Send + Sync>;

pub(crate) struct ReceiveResult {
    pub local_id: String,
    pub track_rx: oneshot::Receiver<Arc<dyn TrackRemote>>,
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
    remote_sdp: Mutex<RemoteSdp>,
    state: Arc<Mutex<TransportState>>,
    tracks: Arc<Mutex<TrackRegistry>>,
    connect_callback: Mutex<Option<ConnectCallback>>,
    dtls_setup_done: AtomicBool,
    next_mid: AtomicUsize,
    op_lock: futures::lock::Mutex<()>,
}

impl Handler {
    pub(crate) async fn new(
        ice_parameters: IceParameters,
        ice_candidates: Vec<IceCandidate>,
        dtls_parameters: DtlsParameters,
        recv_rtp_capabilities: &RtpCapabilities,
        listen_ip: Option<IpAddr>,
        state: Arc<Mutex<TransportState>>,
    ) -> Result<Self> {
        let mut media_engine = MediaEngine::default();
        configure_media_engine(&mut media_engine, recv_rtp_capabilities)?;
        let registry = register_default_interceptors(Registry::new(), &mut media_engine)?;

        let tracks = Arc::new(Mutex::new(TrackRegistry::default()));
        let sink = Arc::new(EventSink {
            state: Arc::clone(&state),
            tracks: Arc::clone(&tracks),
        });
        let ip = listen_ip.unwrap_or(IpAddr::V4(Ipv4Addr::UNSPECIFIED));
        let addr = SocketAddr::new(ip, 0);
        let pc = PeerConnectionBuilder::new()
            .with_configuration(RTCConfigurationBuilder::new().build())
            .with_media_engine(media_engine)
            .with_interceptor_registry(registry)
            .with_handler(sink)
            .with_udp_addrs(vec![addr])
            .build()
            .await?;
        let pc: Arc<dyn PeerConnection> = Arc::new(pc);

        Ok(Self {
            pc,
            remote_sdp: Mutex::new(RemoteSdp::new(
                ice_parameters,
                ice_candidates,
                dtls_parameters,
            )),
            state,
            tracks,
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
            self.setup_transport(&answer.sdp).await?;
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

    pub(crate) async fn stop_receiving(&self, mid: &str) -> Result<()> {
        let _guard = self.op_lock.lock().await;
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

    async fn setup_transport(&self, local_sdp: &str) -> Result<()> {
        let dtls_parameters = extract_dtls_parameters(local_sdp)?;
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
