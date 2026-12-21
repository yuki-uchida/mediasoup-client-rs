//! Consumer handle for a received media track.

use crate::error::{Error, Result};
use crate::handler::Handler;
use futures::channel::oneshot;
use mediasoup_types::rtp_parameters::{MediaKind, RtpParameters};
use std::collections::HashMap;
use std::fmt;
use std::sync::{Arc, Mutex, Weak};
use webrtc::media_stream::track_remote::TrackRemote;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ConsumerState {
    Active,
    Paused,
    Closed,
}

struct ConsumerInner {
    id: String,
    producer_id: String,
    kind: MediaKind,
    rtp_parameters: RtpParameters,
    local_id: String,
    track: Mutex<Option<Arc<dyn TrackRemote>>>,
    track_rx: Mutex<Option<oneshot::Receiver<Arc<dyn TrackRemote>>>>,
    track_lock: futures::lock::Mutex<()>,
    lifecycle_lock: futures::lock::Mutex<()>,
    state: Mutex<ConsumerState>,
    handler: Arc<Handler>,
    transport_consumers: Weak<Mutex<HashMap<String, Consumer>>>,
}

/// A Consumer represents a remote media source received over a transport.
#[derive(Clone)]
pub struct Consumer {
    inner: Arc<ConsumerInner>,
}

pub(crate) struct ConsumerInit {
    pub id: String,
    pub producer_id: String,
    pub kind: MediaKind,
    pub rtp_parameters: RtpParameters,
    pub local_id: String,
    pub track_rx: oneshot::Receiver<Arc<dyn TrackRemote>>,
    pub handler: Arc<Handler>,
    pub transport_consumers: Weak<Mutex<HashMap<String, Consumer>>>,
}

impl fmt::Debug for Consumer {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Consumer")
            .field("id", &self.inner.id)
            .field("producer_id", &self.inner.producer_id)
            .field("kind", &self.inner.kind)
            .finish()
    }
}

impl Consumer {
    pub(crate) fn new(init: ConsumerInit) -> Self {
        let ConsumerInit {
            id,
            producer_id,
            kind,
            rtp_parameters,
            local_id,
            track_rx,
            handler,
            transport_consumers,
        } = init;
        Self {
            inner: Arc::new(ConsumerInner {
                id,
                producer_id,
                kind,
                rtp_parameters,
                local_id,
                track: Mutex::new(None),
                track_rx: Mutex::new(Some(track_rx)),
                track_lock: futures::lock::Mutex::new(()),
                lifecycle_lock: futures::lock::Mutex::new(()),
                state: Mutex::new(ConsumerState::Active),
                handler,
                transport_consumers,
            }),
        }
    }

    /// Consumer id.
    pub fn id(&self) -> &str {
        &self.inner.id
    }

    /// Associated Producer id.
    pub fn producer_id(&self) -> &str {
        &self.inner.producer_id
    }

    /// Media kind.
    pub fn kind(&self) -> MediaKind {
        self.inner.kind
    }

    /// RTP parameters of the consumer.
    pub fn rtp_parameters(&self) -> &RtpParameters {
        &self.inner.rtp_parameters
    }

    /// Waits for the remote track that yields received RTP packets.
    ///
    /// webrtc-rs creates its `TrackRemote` when the first RTP packet of the
    /// stream arrives, so this resolves once the remote stream starts.
    pub async fn track(&self) -> Result<Arc<dyn TrackRemote>> {
        let _guard = self.inner.track_lock.lock().await;
        if let Some(track) = self
            .inner
            .track
            .lock()
            .expect("consumer track lock")
            .clone()
        {
            return Ok(track);
        }
        let rx = self
            .inner
            .track_rx
            .lock()
            .expect("consumer track rx lock")
            .take()
            .ok_or(Error::InvalidState("track unavailable"))?;
        let track = rx
            .await
            .map_err(|_| Error::InvalidState("consumer closed"))?;
        if self.closed() {
            track.stop().await;
            return Err(Error::InvalidState("closed"));
        }
        *self.inner.track.lock().expect("consumer track lock") = Some(Arc::clone(&track));
        Ok(track)
    }

    /// Whether the Consumer is paused.
    pub fn paused(&self) -> bool {
        *self.inner.state.lock().expect("consumer state lock") == ConsumerState::Paused
    }

    /// Whether the Consumer is closed.
    pub fn closed(&self) -> bool {
        *self.inner.state.lock().expect("consumer state lock") == ConsumerState::Closed
    }

    /// Pauses receiving media.
    pub async fn pause(&self) -> Result<()> {
        let _guard = self.inner.lifecycle_lock.lock().await;
        {
            let state = self.inner.state.lock().expect("consumer state lock");
            match *state {
                ConsumerState::Closed => return Err(Error::InvalidState("closed")),
                ConsumerState::Paused => return Ok(()),
                ConsumerState::Active => {}
            }
        }
        self.inner
            .handler
            .pause_receiving(&self.inner.local_id)
            .await?;
        let mut state = self.inner.state.lock().expect("consumer state lock");
        if *state == ConsumerState::Closed {
            return Err(Error::InvalidState("closed"));
        }
        *state = ConsumerState::Paused;
        Ok(())
    }

    /// Resumes receiving media.
    pub async fn resume(&self) -> Result<()> {
        let _guard = self.inner.lifecycle_lock.lock().await;
        {
            let state = self.inner.state.lock().expect("consumer state lock");
            match *state {
                ConsumerState::Closed => return Err(Error::InvalidState("closed")),
                ConsumerState::Active => return Ok(()),
                ConsumerState::Paused => {}
            }
        }
        self.inner
            .handler
            .resume_receiving(&self.inner.local_id)
            .await?;
        let mut state = self.inner.state.lock().expect("consumer state lock");
        if *state == ConsumerState::Closed {
            return Err(Error::InvalidState("closed"));
        }
        *state = ConsumerState::Active;
        Ok(())
    }

    /// Closes the Consumer.
    pub async fn close(&self) -> Result<()> {
        let _guard = self.inner.lifecycle_lock.lock().await;
        if self.closed() {
            return Ok(());
        }
        *self.inner.state.lock().expect("consumer state lock") = ConsumerState::Closed;
        let result = self
            .inner
            .handler
            .stop_receiving(&self.inner.local_id, &self.inner.id)
            .await;
        self.stop_track().await;
        if let Some(consumers) = self.inner.transport_consumers.upgrade() {
            consumers
                .lock()
                .expect("consumers lock")
                .remove(&self.inner.id);
        }
        result
    }

    pub(crate) async fn transport_closed(&self) {
        let _guard = self.inner.lifecycle_lock.lock().await;
        if self.mark_closed() {
            self.stop_track().await;
        }
    }

    pub(crate) fn mark_closed(&self) -> bool {
        let mut state = self.inner.state.lock().expect("consumer state lock");
        if *state == ConsumerState::Closed {
            false
        } else {
            *state = ConsumerState::Closed;
            true
        }
    }

    async fn stop_track(&self) {
        self.inner
            .track_rx
            .lock()
            .expect("consumer track rx lock")
            .take();
        let track = self
            .inner
            .track
            .lock()
            .expect("consumer track lock")
            .clone();
        if let Some(track) = track {
            track.stop().await;
        }
    }
}
