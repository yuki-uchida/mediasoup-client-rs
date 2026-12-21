//! Send transport.

use crate::error::{Error, Result};
use crate::handler::{ConnectCallback, Handler, HandlerConfig};
use crate::ortc;
use crate::producer::{Producer, ProducerInit};
use crate::transport::TransportState;
use mediasoup_types::data_structures::{DtlsParameters, IceCandidate, IceParameters};
use mediasoup_types::rtp_parameters::{
    MediaKind, RtpCapabilities, RtpCodecCapability, RtpEncodingParameters, RtpParameters,
};
use rtc::rtp_transceiver::rtp_sender::RtpCodecKind;
use std::collections::HashMap;
use std::future::Future;
use std::net::IpAddr;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use webrtc::media_stream::track_local::TrackLocal;
use webrtc::peer_connection::{RTCIceServer, RTCIceTransportPolicy};

pub(crate) type ProduceFuture = Pin<Box<dyn Future<Output = Result<String>> + Send>>;
pub(crate) type ProduceCallback =
    Arc<dyn Fn(MediaKind, RtpParameters) -> ProduceFuture + Send + Sync>;

/// Options for creating a send transport.
#[derive(Debug, Clone)]
pub struct SendTransportOptions {
    /// Transport id assigned by the mediasoup server.
    pub id: String,
    /// ICE parameters of the remote transport.
    pub ice_parameters: IceParameters,
    /// ICE candidates of the remote transport.
    pub ice_candidates: Vec<IceCandidate>,
    /// DTLS parameters of the remote transport.
    pub dtls_parameters: DtlsParameters,
    /// Local IP address to bind for ICE.
    ///
    /// When `None`, webrtc binds `0.0.0.0` and gathers candidates on all
    /// non-loopback interfaces. Set this to `127.0.0.1` for local tests.
    pub listen_ip: Option<IpAddr>,
    /// ICE servers (STUN and TURN) used for candidate gathering.
    pub ice_servers: Vec<RTCIceServer>,
    /// ICE transport policy.
    pub ice_transport_policy: RTCIceTransportPolicy,
}

impl SendTransportOptions {
    /// Creates options with default listening address.
    pub fn new(
        id: impl Into<String>,
        ice_parameters: IceParameters,
        ice_candidates: Vec<IceCandidate>,
        dtls_parameters: DtlsParameters,
    ) -> Self {
        Self {
            id: id.into(),
            ice_parameters,
            ice_candidates,
            dtls_parameters,
            listen_ip: None,
            ice_servers: Vec::new(),
            ice_transport_policy: RTCIceTransportPolicy::All,
        }
    }
}

/// Options for producing a local track.
pub struct ProduceOptions {
    /// Local track that writes RTP packets or encoded samples.
    pub track: Arc<dyn TrackLocal>,
    /// RTP encodings for signaling. Multiple encodings select simulcast.
    pub encodings: Vec<RtpEncodingParameters>,
    /// Codec capability to produce with. When `None`, the first matching codec
    /// is used.
    pub codec: Option<RtpCodecCapability>,
}

impl ProduceOptions {
    /// Creates options for producing the given track with default encodings.
    pub fn new(track: Arc<dyn TrackLocal>) -> Self {
        Self {
            track,
            encodings: Vec::new(),
            codec: None,
        }
    }
}

/// A transport for sending media to mediasoup.
pub struct SendTransport {
    id: String,
    handler: Arc<Handler>,
    state: Arc<Mutex<TransportState>>,
    send_rtp_capabilities: RtpCapabilities,
    produce_callback: Mutex<Option<ProduceCallback>>,
    producers: Arc<Mutex<HashMap<String, Producer>>>,
}

impl SendTransport {
    pub(crate) async fn new(
        options: SendTransportOptions,
        send_rtp_capabilities: RtpCapabilities,
        extended_rtp_capabilities: ortc::ExtendedRtpCapabilities,
    ) -> Result<Self> {
        let state = Arc::new(Mutex::new(TransportState::New));
        let handler = Handler::new_send(
            HandlerConfig {
                ice_parameters: options.ice_parameters,
                ice_candidates: options.ice_candidates,
                dtls_parameters: options.dtls_parameters,
                listen_ip: options.listen_ip,
                ice_servers: options.ice_servers,
                ice_transport_policy: options.ice_transport_policy,
            },
            &send_rtp_capabilities,
            extended_rtp_capabilities,
            Arc::clone(&state),
        )
        .await?;

        Ok(Self {
            id: options.id,
            handler: Arc::new(handler),
            state,
            send_rtp_capabilities,
            produce_callback: Mutex::new(None),
            producers: Arc::new(Mutex::new(HashMap::new())),
        })
    }

    /// Transport id.
    pub fn id(&self) -> &str {
        &self.id
    }

    /// Current transport state.
    pub fn state(&self) -> TransportState {
        *self.state.lock().expect("transport state lock")
    }

    /// Sets the callback invoked when the transport needs DTLS parameters
    /// signaled to the mediasoup server.
    pub fn on_connect<F, Fut>(&self, callback: F)
    where
        F: Fn(DtlsParameters) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let callback: ConnectCallback =
            Arc::new(move |dtls_parameters| Box::pin(callback(dtls_parameters)));
        self.handler.set_connect_callback(callback);
    }

    /// Sets the callback invoked when a new Producer must be created on the
    /// mediasoup server. It returns the server-side Producer id.
    pub fn on_produce<F, Fut>(&self, callback: F)
    where
        F: Fn(MediaKind, RtpParameters) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<String>> + Send + 'static,
    {
        let callback: ProduceCallback =
            Arc::new(move |kind, rtp_parameters| Box::pin(callback(kind, rtp_parameters)));
        *self.produce_callback.lock().expect("produce callback lock") = Some(callback);
    }

    /// Creates a Producer to send a local track.
    pub async fn produce(&self, options: ProduceOptions) -> Result<Producer> {
        if self.state() == TransportState::Closed {
            return Err(Error::InvalidState("closed"));
        }
        if !self.handler.is_transport_ready() && !self.handler.has_connect_callback() {
            return Err(Error::InvalidState("no connect handler set on transport"));
        }
        let produce_callback = self
            .produce_callback
            .lock()
            .expect("produce callback lock")
            .clone()
            .ok_or(Error::InvalidState("no produce handler set on transport"))?;
        let kind = match options.track.kind().await {
            RtpCodecKind::Audio => MediaKind::Audio,
            RtpCodecKind::Video => MediaKind::Video,
            _ => return Err(Error::Unsupported("unsupported track kind")),
        };
        if !ortc::can_send(kind, &self.send_rtp_capabilities) {
            return Err(Error::Unsupported("cannot produce this kind"));
        }

        let send_result = self
            .handler
            .send(
                kind,
                Arc::clone(&options.track),
                options.encodings,
                options.codec.as_ref(),
            )
            .await?;
        let id = match produce_callback(kind, send_result.rtp_parameters.clone()).await {
            Ok(id) => id,
            Err(error) => {
                let _ = self.handler.stop_sending(&send_result.local_id).await;
                return Err(error);
            }
        };
        let producer = Producer::new(ProducerInit {
            id,
            local_id: send_result.local_id,
            kind,
            rtp_parameters: send_result.rtp_parameters,
            track: options.track,
            handler: Arc::clone(&self.handler),
            transport_producers: Arc::downgrade(&self.producers),
        });
        self.producers
            .lock()
            .expect("producers lock")
            .insert(producer.id().to_owned(), producer.clone());
        Ok(producer)
    }

    /// Closes the transport and all its Producers.
    pub async fn close(&self) -> Result<()> {
        if self.state() == TransportState::Closed {
            return Ok(());
        }
        let result = self.handler.close().await;
        let producers: Vec<Producer> = {
            let mut producers = self.producers.lock().expect("producers lock");
            producers.drain().map(|(_, producer)| producer).collect()
        };
        for producer in producers {
            producer.transport_closed().await;
        }
        result
    }
}

impl Drop for SendTransport {
    fn drop(&mut self) {
        // Dropping the transport closes the shared PeerConnection even if Producers outlive it.
        self.handler.close_on_drop();
        let producers: Vec<Producer> = {
            let producers = self.producers.lock().expect("producers lock");
            producers.values().cloned().collect()
        };
        for producer in producers {
            producer.mark_closed();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::handler::get_native_rtp_capabilities;
    use mediasoup_types::data_structures::{DtlsFingerprint, DtlsRole, IceCandidateType, Protocol};
    use mediasoup_types::rtp_parameters::{
        MimeTypeAudio, RtpCodecCapability, RtpCodecParametersParameters,
    };
    use std::net::Ipv4Addr;
    use std::num::{NonZeroU8, NonZeroU32};
    use webrtc::media_stream::MediaStreamTrack;
    use webrtc::media_stream::track_local::static_rtp::TrackLocalStaticRTP;

    fn router_capabilities() -> RtpCapabilities {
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

    async fn create_send_transport() -> SendTransport {
        let router_capabilities = router_capabilities();
        let native_capabilities = get_native_rtp_capabilities()
            .await
            .expect("failed to query native capabilities");
        let extended =
            ortc::get_extended_rtp_capabilities(&native_capabilities, &router_capabilities);
        let send_rtp_capabilities = ortc::get_send_rtp_capabilities(&extended);
        let transport = SendTransport::new(
            SendTransportOptions {
                id: "transport".to_owned(),
                ice_parameters: IceParameters {
                    username_fragment: "ufrag".to_owned(),
                    password: "passwordpasswordpassword".to_owned(),
                    ice_lite: Some(true),
                },
                ice_candidates: vec![IceCandidate {
                    foundation: "f".to_owned(),
                    priority: 1,
                    address: "127.0.0.1".to_owned(),
                    protocol: Protocol::Udp,
                    port: 9999,
                    r#type: IceCandidateType::Host,
                    tcp_type: None,
                }],
                dtls_parameters: DtlsParameters {
                    role: DtlsRole::Auto,
                    fingerprints: vec![DtlsFingerprint::Sha256 { value: [0; 32] }],
                },
                listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
                ice_servers: Vec::new(),
                ice_transport_policy: RTCIceTransportPolicy::All,
            },
            send_rtp_capabilities,
            extended,
        )
        .await
        .expect("failed to create send transport");
        transport.on_connect(|_| async { Ok(()) });
        transport.on_produce(|_, _| async { Ok("producer-1".to_owned()) });
        transport
    }

    #[tokio::test]
    async fn closing_producer_removes_it_from_transport() {
        let transport = create_send_transport().await;
        let track: Arc<dyn TrackLocal> = Arc::new(TrackLocalStaticRTP::new(MediaStreamTrack::new(
            "stream-1".to_owned(),
            "track-1".to_owned(),
            "audio".to_owned(),
            RtpCodecKind::Audio,
            vec![],
        )));
        let producer = transport
            .produce(ProduceOptions::new(track))
            .await
            .expect("failed to produce audio");
        assert_eq!(transport.producers.lock().expect("producers lock").len(), 1);

        producer.close().await.expect("failed to close producer");

        assert!(
            transport
                .producers
                .lock()
                .expect("producers lock")
                .is_empty()
        );
        transport.close().await.expect("failed to close transport");
    }
}
