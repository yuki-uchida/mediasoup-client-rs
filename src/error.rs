//! Error type for mediasoup-client-rs.

use thiserror::Error;

/// Errors returned by mediasoup-client-rs.
#[derive(Debug, Error)]
pub enum Error {
    /// The requested operation is not valid in the current state.
    #[error("invalid state: {0}")]
    InvalidState(&'static str),
    /// The requested operation or media is not supported.
    #[error("unsupported: {0}")]
    Unsupported(&'static str),
    /// An argument is invalid.
    #[error("invalid argument: {0}")]
    InvalidArgument(String),
    /// RTP capabilities are invalid.
    #[error("RTP capabilities error: {0}")]
    RtpCapabilities(String),
    /// RTP parameters are invalid.
    #[error("RTP parameters error: {0}")]
    RtpParameters(String),
    /// SDP processing failed.
    #[error("SDP error: {0}")]
    Sdp(String),
    /// The transport connect callback failed.
    #[error("connect handler error: {0}")]
    ConnectHandler(String),
    /// The transport produce callback failed.
    #[error("produce handler error: {0}")]
    ProduceHandler(String),
    /// An error from the underlying webrtc crate.
    #[error("webrtc error: {0}")]
    WebRtc(#[from] webrtc::error::Error),
}

/// Result alias used by mediasoup-client-rs.
pub type Result<T> = std::result::Result<T, Error>;
