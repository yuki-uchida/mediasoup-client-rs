//! Send transport.

use crate::error::{Error, Result};
use crate::handler::{ConnectCallback, Handler, HandlerConfig};
use crate::ortc;
use crate::producer::Producer;
use crate::transport::TransportState;
use mediasoup_types::data_structures::{DtlsParameters, IceCandidate, IceParameters};
use mediasoup_types::rtp_parameters::{
    MediaKind, RtpCapabilities, RtpEncodingParameters, RtpParameters,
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
}

impl ProduceOptions {
    /// Creates options for producing the given track with default encodings.
    pub fn new(track: Arc<dyn TrackLocal>) -> Self {
        Self {
            track,
            encodings: Vec::new(),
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
    producers: Mutex<HashMap<String, Producer>>,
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
            producers: Mutex::new(HashMap::new()),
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
            .send(kind, Arc::clone(&options.track), options.encodings)
            .await?;
        let id = match produce_callback(kind, send_result.rtp_parameters.clone()).await {
            Ok(id) => id,
            Err(error) => {
                let _ = self.handler.stop_sending(&send_result.local_id).await;
                return Err(error);
            }
        };
        let producer = Producer::new(
            id,
            send_result.local_id,
            kind,
            send_result.rtp_parameters,
            options.track,
            Arc::clone(&self.handler),
        );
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
