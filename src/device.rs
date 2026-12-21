//! Device entry point, ported from mediasoup-client's Device.ts.

use crate::error::{Error, Result};
use crate::handler::get_native_rtp_capabilities;
use crate::ortc;
use crate::send_transport::{SendTransport, SendTransportOptions};
use crate::transport::{RecvTransport, RecvTransportOptions};
use mediasoup_types::rtp_parameters::{MediaKind, RtpCapabilities};

#[derive(Debug, Clone)]
struct CanProduceByKind {
    audio: bool,
    video: bool,
}

#[derive(Debug)]
struct LoadedDevice {
    recv_rtp_capabilities: RtpCapabilities,
    send_rtp_capabilities: RtpCapabilities,
    send_extended_rtp_capabilities: ortc::ExtendedRtpCapabilities,
    can_produce_by_kind: CanProduceByKind,
}

/// Device to connect to a mediasoup server.
#[derive(Debug, Default)]
pub struct Device {
    loaded: Option<LoadedDevice>,
}

impl Device {
    /// Creates a new unloaded Device.
    pub fn new() -> Self {
        Self::default()
    }

    /// Loads the Device with the router RTP capabilities.
    pub async fn load(&mut self, router_rtp_capabilities: RtpCapabilities) -> Result<()> {
        if self.loaded.is_some() {
            return Err(Error::InvalidState("already loaded"));
        }
        ortc::validate_and_normalize_rtp_capabilities(&router_rtp_capabilities)?;

        // webrtc-rs exposes the same codecs for both directions, so one probe
        // is enough for both receive and send capability matching.
        let native_capabilities = get_native_rtp_capabilities().await?;

        let recv_extended =
            ortc::get_extended_rtp_capabilities(&native_capabilities, &router_rtp_capabilities);
        let recv_rtp_capabilities = ortc::get_recv_rtp_capabilities(&recv_extended);
        ortc::validate_and_normalize_rtp_capabilities(&recv_rtp_capabilities)?;

        let send_extended =
            ortc::get_extended_rtp_capabilities(&native_capabilities, &router_rtp_capabilities);
        let send_rtp_capabilities = ortc::get_send_rtp_capabilities(&send_extended);
        ortc::validate_and_normalize_rtp_capabilities(&send_rtp_capabilities)?;

        let can_produce_by_kind = CanProduceByKind {
            audio: ortc::can_send(MediaKind::Audio, &send_rtp_capabilities),
            video: ortc::can_send(MediaKind::Video, &send_rtp_capabilities),
        };

        self.loaded = Some(LoadedDevice {
            recv_rtp_capabilities,
            send_rtp_capabilities,
            send_extended_rtp_capabilities: send_extended,
            can_produce_by_kind,
        });
        Ok(())
    }

    /// RTP capabilities of the Device for receiving media.
    pub fn rtp_capabilities(&self) -> Result<&RtpCapabilities> {
        let loaded = self
            .loaded
            .as_ref()
            .ok_or(Error::InvalidState("not loaded"))?;
        Ok(&loaded.recv_rtp_capabilities)
    }

    /// Whether the Device can produce media of the given kind.
    pub fn can_produce(&self, kind: MediaKind) -> Result<bool> {
        let loaded = self
            .loaded
            .as_ref()
            .ok_or(Error::InvalidState("not loaded"))?;
        Ok(match kind {
            MediaKind::Audio => loaded.can_produce_by_kind.audio,
            MediaKind::Video => loaded.can_produce_by_kind.video,
        })
    }

    /// Creates a Transport for receiving media.
    pub async fn create_recv_transport(
        &self,
        options: RecvTransportOptions,
    ) -> Result<RecvTransport> {
        let loaded = self
            .loaded
            .as_ref()
            .ok_or(Error::InvalidState("not loaded"))?;
        RecvTransport::new(options, loaded.recv_rtp_capabilities.clone()).await
    }

    /// Creates a Transport for sending media.
    pub async fn create_send_transport(
        &self,
        options: SendTransportOptions,
    ) -> Result<SendTransport> {
        let loaded = self
            .loaded
            .as_ref()
            .ok_or(Error::InvalidState("not loaded"))?;
        SendTransport::new(
            options,
            loaded.send_rtp_capabilities.clone(),
            loaded.send_extended_rtp_capabilities.clone(),
        )
        .await
    }
}
