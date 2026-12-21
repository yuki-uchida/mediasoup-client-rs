//! Rust port of mediasoup-client on top of webrtc-rs.
//!
//! This crate implements receiving and sending media over webrtc 0.21:
//! [`Device`], [`RecvTransport`], [`Consumer`], [`SendTransport`], and
//! [`Producer`].

mod consumer;
mod device;
mod error;
mod handler;
mod ortc;
mod producer;
mod remote_sdp;
mod sdp_utils;
mod send_transport;
mod transport;

pub use consumer::Consumer;
pub use device::Device;
pub use error::{Error, Result};
pub use mediasoup_types;
pub use producer::Producer;
pub use send_transport::{ProduceOptions, SendTransport, SendTransportOptions};
pub use transport::{ConsumeOptions, RecvTransport, RecvTransportOptions, TransportState};
pub use webrtc;
