//! Producer handle for a local media track sent over a SendTransport.

use crate::error::{Error, Result};
use crate::handler::Handler;
use mediasoup_types::rtp_parameters::{MediaKind, RtpParameters};
use std::fmt;
use std::sync::{Arc, Mutex};
use webrtc::media_stream::track_local::TrackLocal;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ProducerState {
    Active,
    Paused,
    Closed,
}

struct ProducerInner {
    id: String,
    local_id: String,
    kind: MediaKind,
    rtp_parameters: RtpParameters,
    track: Arc<dyn TrackLocal>,
    state: Mutex<ProducerState>,
    handler: Arc<Handler>,
}

/// A Producer represents a local media source sent over a transport.
#[derive(Clone)]
pub struct Producer {
    inner: Arc<ProducerInner>,
}

impl fmt::Debug for Producer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Producer")
            .field("id", &self.inner.id)
            .field("kind", &self.inner.kind)
            .finish()
    }
}

impl Producer {
    pub(crate) fn new(
        id: String,
        local_id: String,
        kind: MediaKind,
        rtp_parameters: RtpParameters,
        track: Arc<dyn TrackLocal>,
        handler: Arc<Handler>,
    ) -> Self {
        Self {
            inner: Arc::new(ProducerInner {
                id,
                local_id,
                kind,
                rtp_parameters,
                track,
                state: Mutex::new(ProducerState::Active),
                handler,
            }),
        }
    }

    /// Producer id.
    pub fn id(&self) -> &str {
        &self.inner.id
    }

    /// Media kind.
    pub fn kind(&self) -> MediaKind {
        self.inner.kind
    }

    /// RTP parameters of the producer.
    pub fn rtp_parameters(&self) -> &RtpParameters {
        &self.inner.rtp_parameters
    }

    /// Local track written by the application.
    pub fn track(&self) -> Arc<dyn TrackLocal> {
        Arc::clone(&self.inner.track)
    }

    /// Whether the Producer is paused.
    pub fn paused(&self) -> bool {
        *self.inner.state.lock().expect("producer state lock") == ProducerState::Paused
    }

    /// Whether the Producer is closed.
    pub fn closed(&self) -> bool {
        *self.inner.state.lock().expect("producer state lock") == ProducerState::Closed
    }

    /// Pauses sending media.
    pub async fn pause(&self) -> Result<()> {
        {
            let state = self.inner.state.lock().expect("producer state lock");
            match *state {
                ProducerState::Closed => return Err(Error::InvalidState("closed")),
                ProducerState::Paused => return Ok(()),
                ProducerState::Active => {}
            }
        }
        self.inner
            .handler
            .pause_sending(&self.inner.local_id)
            .await?;
        self.inner.track.set_enabled(false).await;
        *self.inner.state.lock().expect("producer state lock") = ProducerState::Paused;
        Ok(())
    }

    /// Resumes sending media.
    pub async fn resume(&self) -> Result<()> {
        {
            let state = self.inner.state.lock().expect("producer state lock");
            match *state {
                ProducerState::Closed => return Err(Error::InvalidState("closed")),
                ProducerState::Active => return Ok(()),
                ProducerState::Paused => {}
            }
        }
        self.inner
            .handler
            .resume_sending(&self.inner.local_id)
            .await?;
        self.inner.track.set_enabled(true).await;
        *self.inner.state.lock().expect("producer state lock") = ProducerState::Active;
        Ok(())
    }

    /// Closes the Producer.
    pub async fn close(&self) -> Result<()> {
        if self.closed() {
            return Ok(());
        }
        let result = self.inner.handler.stop_sending(&self.inner.local_id).await;
        *self.inner.state.lock().expect("producer state lock") = ProducerState::Closed;
        self.inner.track.stop().await;
        result
    }

    pub(crate) async fn transport_closed(&self) {
        let should_stop = {
            let mut state = self.inner.state.lock().expect("producer state lock");
            if *state == ProducerState::Closed {
                false
            } else {
                *state = ProducerState::Closed;
                true
            }
        };
        if should_stop {
            self.inner.track.stop().await;
        }
    }
}
