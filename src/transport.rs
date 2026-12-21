//! Receive transport.

use crate::consumer::Consumer;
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
    consumers: Mutex<HashMap<String, Consumer>>,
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
            consumers: Mutex::new(HashMap::new()),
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
        let consumer = Consumer::new(
            options.id,
            options.producer_id,
            options.kind,
            options.rtp_parameters,
            receive.local_id,
            receive.track_rx,
            Arc::clone(&self.handler),
        );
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
