//! Receive transport.

use crate::consumer::{Consumer, ConsumerInit};
use crate::error::{Error, Result};
use crate::handler::{ConnectCallback, Handler, HandlerConfig};
use crate::ortc;
use mediasoup_types::data_structures::{DtlsParameters, IceCandidate, IceParameters};
use mediasoup_types::rtp_parameters::{MediaKind, RtpCapabilities, RtpParameters};
use std::collections::HashMap;
use std::future::Future;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use webrtc::peer_connection::{RTCIceServer, RTCIceTransportPolicy};

/// Transport connection state.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum TransportState {
    /// Transport is new and has not started connecting.
    New,
    /// Transport is connecting.
    Connecting,
    /// Transport is connected.
    Connected,
    /// Transport was connected but has been disconnected.
    Disconnected,
    /// Transport connection failed.
    Failed,
    /// Transport is closed.
    Closed,
}

/// Options for creating a receive transport.
#[derive(Debug, Clone)]
pub struct RecvTransportOptions {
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

impl RecvTransportOptions {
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

/// Options for consuming a remote Producer.
#[derive(Debug, Clone)]
pub struct ConsumeOptions {
    /// Consumer id assigned by the mediasoup server.
    pub id: String,
    /// Associated Producer id.
    pub producer_id: String,
    /// Media kind.
    pub kind: MediaKind,
    /// RTP parameters of the Consumer.
    pub rtp_parameters: RtpParameters,
    /// Stream id used in the SDP `a=msid` attribute.
    pub stream_id: Option<String>,
}

impl ConsumeOptions {
    /// Creates options for consuming a remote Producer.
    pub fn new(
        id: impl Into<String>,
        producer_id: impl Into<String>,
        kind: MediaKind,
        rtp_parameters: RtpParameters,
    ) -> Self {
        Self {
            id: id.into(),
            producer_id: producer_id.into(),
            kind,
            rtp_parameters,
            stream_id: None,
        }
    }
}

/// A transport for receiving media from mediasoup.
pub struct RecvTransport {
    id: String,
    handler: Arc<Handler>,
    state: Arc<Mutex<TransportState>>,
    recv_rtp_capabilities: RtpCapabilities,
    consumers: Arc<Mutex<HashMap<String, Consumer>>>,
}

impl RecvTransport {
    pub(crate) async fn new(
        options: RecvTransportOptions,
        recv_rtp_capabilities: RtpCapabilities,
    ) -> Result<Self> {
        let state = Arc::new(Mutex::new(TransportState::New));
        let handler = Handler::new(
            HandlerConfig {
                ice_parameters: options.ice_parameters,
                ice_candidates: options.ice_candidates,
                dtls_parameters: options.dtls_parameters,
                listen_ip: options.listen_ip,
                ice_servers: options.ice_servers,
                ice_transport_policy: options.ice_transport_policy,
            },
            &recv_rtp_capabilities,
            Arc::clone(&state),
        )
        .await?;

        Ok(Self {
            id: options.id,
            handler: Arc::new(handler),
            state,
            recv_rtp_capabilities,
            consumers: Arc::new(Mutex::new(HashMap::new())),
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
    ///
    /// An async callback is used instead of returning a Future from `consume()`
    /// because the handler waits for the app's signaling to complete while
    /// keeping transport construction synchronous.
    pub fn on_connect<F, Fut>(&self, callback: F)
    where
        F: Fn(DtlsParameters) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = Result<()>> + Send + 'static,
    {
        let callback: ConnectCallback =
            Arc::new(move |dtls_parameters| Box::pin(callback(dtls_parameters)));
        self.handler.set_connect_callback(callback);
    }

    /// Creates a Consumer to consume a remote Producer.
    pub async fn consume(&self, options: ConsumeOptions) -> Result<Consumer> {
        if self.state() == TransportState::Closed {
            return Err(Error::InvalidState("closed"));
        }
        if !self.handler.is_transport_ready() && !self.handler.has_connect_callback() {
            return Err(Error::InvalidState("no connect handler set on transport"));
        }
        if !ortc::can_receive(&options.rtp_parameters, &self.recv_rtp_capabilities)? {
            return Err(Error::Unsupported("cannot consume this Producer"));
        }

        let receive = self
            .handler
            .receive(
                &options.id,
                options.kind,
                options.rtp_parameters.clone(),
                options.stream_id,
            )
            .await?;
        let consumer = Consumer::new(ConsumerInit {
            id: options.id,
            producer_id: options.producer_id,
            kind: options.kind,
            rtp_parameters: options.rtp_parameters,
            local_id: receive.local_id,
            track_rx: receive.track_rx,
            handler: Arc::clone(&self.handler),
            transport_consumers: Arc::downgrade(&self.consumers),
        });
        self.consumers
            .lock()
            .expect("consumers lock")
            .insert(consumer.id().to_owned(), consumer.clone());
        Ok(consumer)
    }

    /// Closes the transport and all its Consumers.
    pub async fn close(&self) -> Result<()> {
        if self.state() == TransportState::Closed {
            return Ok(());
        }
        let result = self.handler.close().await;
        let consumers: Vec<Consumer> = {
            let mut consumers = self.consumers.lock().expect("consumers lock");
            consumers.drain().map(|(_, consumer)| consumer).collect()
        };
        for consumer in consumers {
            consumer.transport_closed().await;
        }
        result
    }
}

impl Drop for RecvTransport {
    fn drop(&mut self) {
        // Dropping the transport closes the shared PeerConnection even if Consumers outlive it.
        self.handler.close_on_drop();
        let consumers: Vec<Consumer> = {
            let consumers = self.consumers.lock().expect("consumers lock");
            consumers.values().cloned().collect()
        };
        for consumer in consumers {
            consumer.mark_closed();
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mediasoup_types::data_structures::{DtlsFingerprint, DtlsRole, IceCandidateType, Protocol};
    use mediasoup_types::rtp_parameters::{
        MimeTypeAudio, RtcpParameters, RtpCodecCapability, RtpCodecParameters,
        RtpCodecParametersParameters, RtpEncodingParameters,
    };
    use std::net::Ipv4Addr;
    use std::num::{NonZeroU8, NonZeroU32};
    use std::time::Duration;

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
            encodings: vec![RtpEncodingParameters {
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

    async fn create_recv_transport() -> RecvTransport {
        let transport = RecvTransport::new(
            RecvTransportOptions {
                id: "transport".to_owned(),
                ice_parameters: ice_parameters(),
                ice_candidates: ice_candidates(),
                dtls_parameters: dtls_parameters(),
                listen_ip: Some(IpAddr::V4(Ipv4Addr::LOCALHOST)),
                ice_servers: Vec::new(),
                ice_transport_policy: RTCIceTransportPolicy::All,
            },
            recv_capabilities(),
        )
        .await
        .expect("failed to create recv transport");
        transport.on_connect(|_| async { Ok(()) });
        transport
    }

    async fn consume_audio(transport: &RecvTransport, id: &str) -> Consumer {
        transport
            .consume(ConsumeOptions::new(
                id,
                "producer",
                MediaKind::Audio,
                consumer_rtp_parameters(),
            ))
            .await
            .expect("failed to consume audio")
    }

    #[tokio::test]
    async fn closing_consumer_resolves_pending_track_with_error() {
        let transport = create_recv_transport().await;
        let consumer = consume_audio(&transport, "consumer-1").await;

        let consumer_for_track = consumer.clone();
        let track_task = tokio::spawn(async move { consumer_for_track.track().await });
        tokio::time::sleep(Duration::from_millis(50)).await;

        consumer.close().await.expect("failed to close consumer");

        let result = tokio::time::timeout(Duration::from_secs(2), track_task)
            .await
            .expect("track() did not resolve after close")
            .expect("track task panicked");
        assert!(result.is_err());

        transport.close().await.expect("failed to close transport");
    }

    #[tokio::test]
    async fn closing_consumer_removes_it_from_transport() {
        let transport = create_recv_transport().await;
        let consumer = consume_audio(&transport, "consumer-1").await;
        assert_eq!(transport.consumers.lock().expect("consumers lock").len(), 1);

        consumer.close().await.expect("failed to close consumer");

        assert!(
            transport
                .consumers
                .lock()
                .expect("consumers lock")
                .is_empty()
        );
        transport.close().await.expect("failed to close transport");
    }
}
