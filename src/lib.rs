//! Rust port of mediasoup-client on top of webrtc-rs.
//!
//! This crate currently implements the receive side (M1): [`Device`],
//! [`RecvTransport`], and [`Consumer`] over webrtc 0.21.

mod consumer;
mod device;
mod error;
mod handler;
mod ortc;
mod remote_sdp;
mod sdp_utils;
mod transport;

pub use consumer::Consumer;
pub use device::Device;
pub use error::{Error, Result};
pub use mediasoup_types;
pub use transport::{ConsumeOptions, RecvTransport, RecvTransportOptions, TransportState};
pub use webrtc;
