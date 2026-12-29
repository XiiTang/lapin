use crate::{Error, message::BasicReturnMessage, types::ShortString};
use flume::{Receiver, Sender};
use futures_core::Stream;
use std::{
    pin::Pin,
    sync::{Arc, Mutex},
    task::{Context, Poll},
};

const EVENT_QUEUE_MESSAGES: usize = 64;
#[derive(Clone, Debug)]
// Wrap in an arc not to tamper with receiver count
pub(crate) struct Events(Arc<Inner>);

#[derive(Debug)]
struct Inner {
    sender: Sender<Event>,
    receiver: Receiver<Event>,
    /// One event that found the queue full. While it is held the I/O loop
    /// reads and parses nothing, so nothing else from the peer arrives;
    /// a dequeue moves it in and wakes the loop.
    held: Mutex<Option<Event>>,
    rpc: Mutex<Option<crate::internal_rpc::InternalRPCHandle>>,
    #[cfg(test)]
    paused_pass: Mutex<Option<Arc<PassGate>>>,
    #[cfg(test)]
    parse_stop: Mutex<Option<Arc<PassGate>>>,
}

/// Holds the I/O loop at the end of its next pass that ends paused, so a
/// test can release room before the loop's next notification poll.
#[cfg(test)]
#[derive(Debug, Default)]
pub(crate) struct PassGate {
    state: Mutex<(bool, bool)>,
    changed: std::sync::Condvar,
}
#[cfg(test)]
impl PassGate {
    pub(crate) fn entered(&self) -> bool {
        self.state.lock().unwrap().0
    }
    pub(crate) fn release(&self) {
        self.state.lock().unwrap().1 = true;
        self.changed.notify_all();
    }
    fn pass(&self) {
        let mut state = self.state.lock().unwrap();
        state.0 = true;
        while !state.1 {
            state = self.changed.wait(state).unwrap();
        }
    }
}

impl Events {
    pub(crate) fn new() -> Self {
        let (sender, receiver) = flume::bounded(EVENT_QUEUE_MESSAGES);
        Self(Arc::new(Inner {
            sender,
            receiver,
            held: Mutex::new(None),
            rpc: Mutex::new(None),
            #[cfg(test)]
            paused_pass: Mutex::new(None),
            #[cfg(test)]
            parse_stop: Mutex::new(None),
        }))
    }

    pub(crate) fn bind(&self, rpc: crate::internal_rpc::InternalRPCHandle) {
        *self.0.rpc.lock().unwrap_or_else(|e| e.into_inner()) = Some(rpc);
    }

    /// Whether an event waits for room, so the I/O loop must not read.
    pub(crate) fn held(&self) -> bool {
        self.0
            .held
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    }

    /// Holds the I/O loop at the end of its next paused pass.
    #[cfg(test)]
    pub(crate) fn hold_next_paused_pass(&self) -> Arc<PassGate> {
        let gate = Arc::new(PassGate::default());
        *self.0.paused_pass.lock().unwrap() = Some(gate.clone());
        gate
    }

    /// Holds the I/O loop where its parsing next stops for a held event,
    /// before it records the pause.
    #[cfg(test)]
    pub(crate) fn hold_next_parse_stop(&self) -> Arc<PassGate> {
        let gate = Arc::new(PassGate::default());
        *self.0.parse_stop.lock().unwrap() = Some(gate.clone());
        gate
    }

    /// Where the I/O loop's parsing stops for a held event.
    #[cfg(test)]
    pub(crate) fn parse_stopped(&self) {
        let gate = self.0.parse_stop.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.pass();
        }
    }

    /// Where the I/O loop ends a paused pass.
    #[cfg(test)]
    pub(crate) fn paused_pass(&self) {
        let gate = self.0.paused_pass.lock().unwrap().take();
        if let Some(gate) = gate {
            gate.pass();
        }
    }

    pub(crate) fn sender(&self) -> EventsSender {
        EventsSender(self.0.clone())
    }

    pub(crate) fn listener(&self) -> impl Stream<Item = Event> + Send + 'static {
        EventStream {
            stream: self.0.receiver.clone().into_stream(),
            inner: self.0.clone(),
        }
    }
}

#[derive(Clone, Debug)]
pub(crate) struct EventsSender(Arc<Inner>);
struct EventStream {
    stream: flume::r#async::RecvStream<'static, Event>,
    inner: Arc<Inner>,
}
impl Stream for EventStream {
    type Item = Event;
    fn poll_next(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Event>> {
        let next = Pin::new(&mut self.stream).poll_next(cx);
        if let Poll::Ready(Some(_)) = &next {
            self.inner.release_held();
        }
        next
    }
}

impl Inner {
    /// Moves the held event into the room a dequeue made, then wakes the
    /// I/O loop to read again.
    fn release_held(&self) {
        let mut held = self.held.lock().unwrap_or_else(|e| e.into_inner());
        let Some(event) = held.take() else {
            return;
        };
        if let Err(flume::TrySendError::Full(event) | flume::TrySendError::Disconnected(event)) =
            self.sender.try_send(event)
        {
            *held = Some(event);
            return;
        }
        drop(held);
        if let Some(rpc) = &*self.rpc.lock().unwrap_or_else(|e| e.into_inner()) {
            rpc.wake();
        }
    }
}

impl EventsSender {
    fn send(&self, event: Event) {
        // Only readers outside Events take notifications.
        if self.0.sender.receiver_count() <= 1 {
            return;
        }
        let mut held = self.0.held.lock().unwrap_or_else(|e| e.into_inner());
        // Ordinary events come from the reader, which pauses on a held
        // event. A terminal notification can arrive independently and is
        // optional when the retained event prefix has no room.
        if held.is_none()
            && let Err(flume::TrySendError::Full(event)) = self.0.sender.try_send(event)
            && !matches!(event, Event::Error(_))
        {
            *held = Some(event);
        }
    }

    pub(crate) fn connected(&self) {
        self.send(Event::Connected);
    }

    pub(crate) fn connection_blocked(&self, reason: ShortString) {
        self.send(Event::ConnectionBlocked(reason));
    }

    pub(crate) fn connection_unblocked(&self) {
        self.send(Event::ConnectionUnblocked);
    }

    pub(crate) fn send_flow(&self, channel: u64, active: bool) {
        self.send(Event::SendFlow { channel, active });
    }

    pub(crate) fn returned(&self, channel: u64, message: BasicReturnMessage) {
        self.send(Event::Returned {
            channel,
            message: Box::new(message),
        });
    }

    pub(crate) fn error(&self, error: Error) {
        self.send(Event::Error(error));
    }
}

/// A connection-level event delivered via [`Connection::events_listener`].
///
/// The stream produced by [`Connection::events_listener`] emits these values
/// as the connection progresses through its lifecycle.
///
/// [`Connection::events_listener`]: crate::Connection::events_listener
#[derive(Debug)]
#[non_exhaustive]
pub enum Event {
    /// The connection has been established (or re-established after recovery).
    Connected,
    /// The broker has blocked the connection due to resource constraints.
    /// The inner string is the human-readable reason supplied by the broker.
    ConnectionBlocked(ShortString),
    /// The broker has unblocked the connection.
    ConnectionUnblocked,
    /// The broker has changed the allowed flow direction.
    /// `true` means publishing is permitted; `false` means it is paused.
    SendFlow {
        /// The application key when supplied, otherwise the wire channel.
        channel: u64,
        /// Whether publishing is permitted.
        active: bool,
    },
    /// The broker returned a message that no confirmation is due for, on a
    /// channel with [`Channel::report_returns_as_events`]. It holds its part
    /// of the receive limits until it is dropped.
    ///
    /// [`Channel::report_returns_as_events`]: crate::Channel::report_returns_as_events
    Returned {
        /// The application key when supplied, otherwise the wire channel.
        channel: u64,
        /// The returned message.
        message: Box<BasicReturnMessage>,
    },
    /// An error occurred on the connection. A full queue may omit this
    /// notification. The selected error is available on ConnectionStatus.
    Error(Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn a_full_event_queue_holds_one_ordinary_event_and_omits_the_error_copy() {
        use futures_lite::{StreamExt, future::poll_once};
        let events = Events::new();
        let mut listener = Box::pin(events.listener());
        for _ in 0..EVENT_QUEUE_MESSAGES {
            events.sender().connection_unblocked();
        }
        events.sender().error(
            crate::ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into(),
        );
        assert!(!events.held());
        events.sender().send_flow(17, true);
        assert!(events.held());
        events.sender().error(
            crate::ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into(),
        );
        for _ in 0..EVENT_QUEUE_MESSAGES {
            assert!(matches!(
                poll_once(listener.next()).await,
                Some(Some(Event::ConnectionUnblocked))
            ));
        }
        assert!(matches!(
            poll_once(listener.next()).await,
            Some(Some(Event::SendFlow {
                channel: 17,
                active: true
            }))
        ));
        assert!(!events.held());
        assert!(poll_once(listener.next()).await.is_none());
        events.sender().error(
            crate::ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into(),
        );
        assert!(matches!(
            poll_once(listener.next()).await,
            Some(Some(Event::Error(error))) if matches!(error.kind(), crate::ErrorKind::MissingHeartbeatError(_))
        ));
    }
}
