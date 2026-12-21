//! Producer handle for a local media track sent over a SendTransport.

use crate::error::{Error, Result};
use crate::handler::{Handler, is_keyframe_request};
use mediasoup_types::rtp_parameters::{MediaKind, RtpParameters};
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, Weak};
use webrtc::media_stream::track_local::{TrackLocal, TrackLocalEvent};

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
    lifecycle_lock: futures::lock::Mutex<()>,
    state: Mutex<ProducerState>,
    handler: Arc<Handler>,
    transport_producers: Weak<Mutex<HashMap<String, Producer>>>,
}

/// A Producer represents a local media source sent over a transport.
#[derive(Clone)]
pub struct Producer {
    inner: Arc<ProducerInner>,
}

pub(crate) struct ProducerInit {
    pub id: String,
    pub local_id: String,
    pub kind: MediaKind,
    pub rtp_parameters: RtpParameters,
    pub track: Arc<dyn TrackLocal>,
    pub handler: Arc<Handler>,
    pub transport_producers: Weak<Mutex<HashMap<String, Producer>>>,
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
    pub(crate) fn new(init: ProducerInit) -> Self {
        let ProducerInit {
            id,
            local_id,
            kind,
            rtp_parameters,
            track,
            handler,
            transport_producers,
        } = init;
        Self {
            inner: Arc::new(ProducerInner {
                id,
                local_id,
                kind,
                rtp_parameters,
                track,
                lifecycle_lock: futures::lock::Mutex::new(()),
                state: Mutex::new(ProducerState::Active),
                handler,
                transport_producers,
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

    /// Waits until the mediasoup server requests a key frame (PLI or FIR).
    pub async fn keyframe_requested(&self) -> Result<()> {
        loop {
            match self.inner.track.poll().await {
                Some(TrackLocalEvent::OnRtcpPacket(packets))
                    if packets
                        .iter()
                        .any(|packet| is_keyframe_request(packet.as_ref())) =>
                {
                    return Ok(());
                }
                Some(_) => {}
                None => return Err(Error::InvalidState("closed")),
            }
        }
    }

    /// Pauses sending media.
    pub async fn pause(&self) -> Result<()> {
        let _guard = self.inner.lifecycle_lock.lock().await;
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
        let mut state = self.inner.state.lock().expect("producer state lock");
        if *state == ProducerState::Closed {
            return Err(Error::InvalidState("closed"));
        }
        *state = ProducerState::Paused;
        Ok(())
    }

    /// Resumes sending media.
    pub async fn resume(&self) -> Result<()> {
        let _guard = self.inner.lifecycle_lock.lock().await;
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
        let mut state = self.inner.state.lock().expect("producer state lock");
        if *state == ProducerState::Closed {
            return Err(Error::InvalidState("closed"));
        }
        *state = ProducerState::Active;
        Ok(())
    }

    /// Closes the Producer.
    pub async fn close(&self) -> Result<()> {
        let _guard = self.inner.lifecycle_lock.lock().await;
        if self.closed() {
            return Ok(());
        }
        let result = self.inner.handler.stop_sending(&self.inner.local_id).await;
        *self.inner.state.lock().expect("producer state lock") = ProducerState::Closed;
        self.inner.track.stop().await;
        if let Some(producers) = self.inner.transport_producers.upgrade() {
            producers
                .lock()
                .expect("producers lock")
                .remove(&self.inner.id);
        }
        result
    }

    pub(crate) async fn transport_closed(&self) {
        let _guard = self.inner.lifecycle_lock.lock().await;
        if self.mark_closed() {
            self.inner.track.stop().await;
        }
    }

    pub(crate) fn mark_closed(&self) -> bool {
        let mut state = self.inner.state.lock().expect("producer state lock");
        if *state == ProducerState::Closed {
            false
        } else {
            *state = ProducerState::Closed;
            true
        }
    }
}
