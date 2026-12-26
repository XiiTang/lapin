use crate::{
    Error, PromiseResolver,
    channel::Reply,
    connection_step::{ConnectionStep, HandshakeResolver},
    promise::Cancelable,
    types::{ChannelId, FrameSize},
};
use amq_protocol::{
    frame::{AMQPFrame, ProtocolVersion},
    protocol::{AMQPClass, basic::AMQPMethod},
};
use std::{
    collections::{HashMap, HashSet, VecDeque},
    fmt,
    ops::Deref,
    sync::{Arc, Mutex, MutexGuard},
};
use tracing::trace;

pub(crate) struct ExpectedReply(
    pub(crate) Reply,
    pub(crate) Box<dyn Cancelable + Send + Sync>,
);

impl fmt::Debug for ExpectedReply {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_tuple("ExpectedReply").field(&self.0).finish()
    }
}

#[derive(Clone, Default)]
pub(crate) struct Frames(Arc<Mutex<Inner>>);

// Share only existing poison facts with queued RPCs. This has no reference to
// Frames or a Connection, so a dropped command cannot create an ownership cycle.
#[derive(Clone, Debug, Default)]
pub(crate) struct FrameErrorContext(Arc<Mutex<Poison>>);
#[derive(Debug, Default)]
struct Poison {
    connection: Option<Error>,
    channels: HashMap<ChannelId, Error>,
}
impl FrameErrorContext {
    pub(crate) fn remote_close(&self, id: ChannelId) -> Option<Arc<crate::error::ReceivedClose>> {
        self.channel_poison(id)
            .and_then(|error| error.remote_close_shared())
    }

    fn channel_poison(&self, id: ChannelId) -> Option<Error> {
        let poison = self.0.lock().unwrap_or_else(|error| error.into_inner());
        poison
            .channels
            .get(&id)
            .or(poison.connection.as_ref())
            .cloned()
    }
}

impl Frames {
    pub(crate) fn error_context(&self) -> FrameErrorContext {
        self.lock_inner().errors.clone()
    }

    pub(crate) fn push(
        &self,
        channel_id: ChannelId,
        frame: AMQPFrame,
        canceler: Box<dyn Cancelable + Send + Sync>,
        expected_reply: Option<ExpectedReply>,
        resolver: Option<PromiseResolver<()>>,
    ) {
        canceler.observe_dispatch();
        self.lock_inner()
            .push(channel_id, frame, canceler, expected_reply, resolver);
    }

    pub(crate) fn push_frames(
        &self,
        channel_id: ChannelId,
        frames: Vec<AMQPFrame>,
        resolver: PromiseResolver<()>,
    ) {
        self.lock_inner().push_frames(channel_id, frames, resolver);
    }

    pub(crate) fn retry(&self, frame: FrameEntry) {
        self.lock_inner().retry_frames.push_back(frame);
    }

    pub(crate) fn pop(&self) -> Option<FrameEntry> {
        self.lock_inner().pop()
    }

    pub(crate) fn has_ready(&self) -> bool {
        self.lock_inner().has_ready()
    }

    pub(crate) fn set_flow(&self, channel_id: ChannelId, active: bool) {
        self.lock_inner().set_flow(channel_id, active);
    }

    pub(crate) fn find_connection_step(&self, channel_id: ChannelId) -> Option<ConnectionStep> {
        match self.find_expected_reply(channel_id, |reply| {
            matches!(&reply.0, Reply::ConnectionStep(..))
        }) {
            Some(Reply::ConnectionStep(step)) => Some(step),
            _ => None,
        }
    }

    pub(crate) fn connection_resolver(&self, channel_id: ChannelId) -> Option<HandshakeResolver> {
        let resolver = self
            .find_connection_step(channel_id)
            .map(ConnectionStep::into_connection_resolver);
        // We carry the Connection here to drop the lock() above before dropping the Connection
        resolver.map(|(resolver, _connection)| resolver)
    }

    pub(crate) fn clear_connection_steps(&self, error: &Error) {
        // Each call to connection_resolver() removes one step from expected_replies[0],
        // so this loop always terminates.
        while let Some(resolver) = self.connection_resolver(0) {
            resolver.reject(error.clone());
        }
    }

    pub(crate) fn retry_connection_header(&self) -> bool {
        let mut inner = self.lock_inner();
        let resolver = inner.expected_replies.get(&0).and_then(|replies| {
            replies.iter().find_map(|reply| match &reply.0 {
                Reply::ConnectionStep(ConnectionStep::ProtocolHeader(resolver, _)) => {
                    Some(resolver.clone())
                }
                _ => None,
            })
        });
        let Some(resolver) = resolver else {
            return false;
        };

        // Keep the expected reply and its original connection promise. The old
        // header may still be queued or partially written on the previous socket.
        inner
            .frames
            .retain(|frame| !matches!(frame.frame, AMQPFrame::ProtocolHeader(_)));
        inner
            .retry_frames
            .retain(|frame| !matches!(frame.frame, AMQPFrame::ProtocolHeader(_)));
        inner.retry_frames.push_front(FrameEntry::new(
            AMQPFrame::ProtocolHeader(ProtocolVersion::amqp_0_9_1()),
            FrameSending::new(Some(Box::new(resolver)), None),
        ));
        true
    }

    pub(crate) fn find_expected_reply<P: FnMut(&ExpectedReply) -> bool>(
        &self,
        channel_id: ChannelId,
        finder: P,
    ) -> Option<Reply> {
        self.lock_inner()
            .expected_replies
            .get_mut(&channel_id)
            .and_then(|replies| {
                replies
                    .iter()
                    .position(finder)
                    .and_then(|idx| replies.remove(idx))
            })
            .map(|t| t.0)
    }

    pub(crate) fn next_expected_close_ok_reply(
        &self,
        channel_id: ChannelId,
        error: Error,
    ) -> Option<Reply> {
        self.lock_inner()
            .next_expected_close_ok_reply(channel_id, error)
    }

    pub(crate) fn matching_dispatch(
        &self,
        id: ChannelId,
        class: u16,
        method: u16,
    ) -> Option<crate::DispatchKey> {
        let inner = self.lock_inner();
        let mut matches = inner.expected_replies.get(&id)?.iter().filter_map(|reply| {
            let expected = reply.1.expected_dispatch()?;
            (expected.class == class
                && expected.method == method
                && expected.written.load(std::sync::atomic::Ordering::Acquire))
            .then_some(expected.key)
        });
        let key = matches.next()?;
        matches.next().is_none().then_some(key)
    }

    pub(crate) fn has_pending(&self) -> bool {
        self.lock_inner().has_pending()
    }

    pub(crate) fn drop_pending(&self, error: Error) {
        self.lock_inner().drop_pending(error);
    }

    pub(crate) fn take_expected_replies(
        &self,
        channel_id: ChannelId,
    ) -> Option<VecDeque<ExpectedReply>> {
        self.lock_inner().expected_replies.remove(&channel_id)
    }

    pub(crate) fn clear_expected_replies(&self, channel_id: ChannelId, error: Error) {
        if let Some(replies) = self.take_expected_replies(channel_id) {
            Self::cancel_expected_replies(replies, error)
        }
    }

    pub(crate) fn clear_all_expected_replies(&self, error: Error) {
        self.lock_inner().clear_all_expected_replies(error)
    }

    pub(crate) fn cancel_expected_replies(replies: VecDeque<ExpectedReply>, error: Error) {
        Inner::cancel_expected_replies(replies, error)
    }

    pub(crate) fn retire_paused(&self, channel: ChannelId, error: Error) {
        let mut inner = self.lock_inner();
        if !inner.paused_channels.remove(&channel) {
            return;
        }
        inner.blocked_channels.remove(&channel);
        if let Some(deferred) = inner.deferred_frames.remove(&channel) {
            for frame in deferred {
                frame.reject(error.clone());
            }
        }
        // A pause can also precede the first pop of a queued publish.
        // Retire later commands with it. Leave peer replies and the remaining
        // content of an already started publish ahead of Close.
        if inner.retry_frames.iter().any(|frame| {
            matches!(&**frame, AMQPFrame::Method(id, AMQPClass::Basic(AMQPMethod::Publish(_))) if *id == channel)
        }) {
            Inner::drop_pending_frames_for_channel(channel, &mut inner.retry_frames, error.clone());
            Inner::drop_pending_frames_for_channel(channel, &mut inner.publish_frames, error.clone());
        }
        inner.frames.retain(|frame| {
            if frame.channel_id() == channel && !frame.bypasses_channel_flow() {
                frame.reject(error.clone());
                false
            } else {
                true
            }
        });
    }

    pub(crate) fn drop_frames_for_channel(&self, channel_id: ChannelId, error: Error) {
        self.lock_inner().drop_frames_for_channel(channel_id, error)
    }

    pub(crate) fn poison_channel(&self, channel_id: ChannelId, error: Error) {
        self.lock_inner()
            .errors
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .channels
            .insert(channel_id, error);
    }

    pub(crate) fn channel_poison(&self, channel_id: ChannelId) -> Option<Error> {
        self.lock_inner().check_poison(channel_id)
    }

    pub(crate) fn poison(&self) -> Option<Error> {
        self.lock_inner()
            .errors
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .connection
            .clone()
    }

    pub(crate) fn drop_poison(&self) {
        self.lock_inner()
            .errors
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .connection
            .take();
    }

    pub(crate) fn drop_channel_poison(&self, channel_id: ChannelId) {
        self.lock_inner()
            .errors
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .channels
            .remove(&channel_id);
    }

    fn lock_inner(&self) -> MutexGuard<'_, Inner> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

pub(crate) struct FrameEntry {
    frame: AMQPFrame,
    sending: FrameSending,
}

impl From<AMQPFrame> for FrameEntry {
    fn from(frame: AMQPFrame) -> Self {
        (frame, None).into()
    }
}

impl From<(AMQPFrame, Option<PromiseResolver<()>>)> for FrameEntry {
    fn from(entry: (AMQPFrame, Option<PromiseResolver<()>>)) -> Self {
        Self::new(entry.0, FrameSending::new(None, entry.1))
    }
}

impl Deref for FrameEntry {
    type Target = AMQPFrame;

    fn deref(&self) -> &Self::Target {
        &self.frame
    }
}

impl FrameEntry {
    fn new(frame: AMQPFrame, sending: FrameSending) -> Self {
        Self { frame, sending }
    }

    fn bypasses_channel_flow(&self) -> bool {
        matches!(
            &self.frame,
            AMQPFrame::Method(
                _,
                AMQPClass::Basic(AMQPMethod::CancelOk(_))
                    | AMQPClass::Channel(
                        amq_protocol::protocol::channel::AMQPMethod::Flow(_)
                        | amq_protocol::protocol::channel::AMQPMethod::FlowOk(_)
                        // A rejection writes Close before settling deferred work.
                        | amq_protocol::protocol::channel::AMQPMethod::Close(_)
                    )
            )
        )
    }

    pub(crate) fn reject(&self, error: Error) {
        self.sending.reject(error)
    }

    pub(crate) fn into_serialized_frame(mut self, sz: FrameSize) -> (FrameSize, FrameSending) {
        // Serialization drops the frame: its sending carries whether it is
        // Connection.Open to the write that completes it.
        self.sending.opens_connection = matches!(
            &self.frame,
            AMQPFrame::Method(
                0,
                AMQPClass::Connection(crate::protocol::connection::AMQPMethod::Open(_))
            )
        );
        (sz, self.sending)
    }
}

impl fmt::Display for FrameEntry {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match &self.frame {
            AMQPFrame::ProtocolHeader(_) => f.write_str("protocol header"),
            AMQPFrame::Method(channel, _) => write!(f, "method on channel {channel}"),
            AMQPFrame::Header(channel, _) => write!(f, "content header on channel {channel}"),
            AMQPFrame::Body(channel, bytes) => {
                write!(f, "{} body bytes on channel {channel}", bytes.len())
            }
            AMQPFrame::Heartbeat | AMQPFrame::InvalidHeartbeat(_) => f.write_str("heartbeat"),
        }
    }
}

pub(crate) struct FrameSending {
    canceler: Option<Box<dyn Cancelable + Send + Sync>>,
    resolver: Option<PromiseResolver<()>>,
    request_written: Option<Arc<std::sync::atomic::AtomicBool>>,
    opens_connection: bool,
}

impl FrameSending {
    fn new(
        canceler: Option<Box<dyn Cancelable + Send + Sync>>,
        resolver: Option<PromiseResolver<()>>,
    ) -> Self {
        Self {
            canceler,
            resolver,
            request_written: None,
            opens_connection: false,
        }
    }

    /// Whether this frame is Connection.Open: once all of it is written,
    /// the client is open (AMQP 0-9-1 §2.3.7).
    pub(crate) fn opens_connection(&self) -> bool {
        self.opens_connection
    }

    pub(crate) fn reject(&self, error: Error) {
        if let Some(resolver) = self.resolver.as_ref() {
            resolver.reject(error);
        } else if let Some(canceler) = self.canceler.as_ref() {
            canceler.cancel(error);
        }
    }

    pub(crate) fn resolve(&self) {
        if let Some(written) = &self.request_written {
            written.store(true, std::sync::atomic::Ordering::Release);
        }
        if let Some(resolver) = self.resolver.as_ref() {
            resolver.resolve(());
        }
    }
}

#[derive(Default)]
struct Inner {
    /* Header frames must follow basic.publish frames directly, otherwise RabbitMQ-server send us an UNEXPECTED_FRAME */
    /* After sending the Header frame, we need to send the associated Body frames before anything else for the same reason */
    publish_frames: VecDeque<FrameEntry>,
    retry_frames: VecDeque<FrameEntry>,
    frames: VecDeque<FrameEntry>,
    deferred_frames: HashMap<ChannelId, VecDeque<FrameEntry>>,
    paused_channels: HashSet<ChannelId>,
    blocked_channels: HashSet<ChannelId>,
    expected_replies: HashMap<ChannelId, VecDeque<ExpectedReply>>,
    errors: FrameErrorContext,
}

impl fmt::Debug for Frames {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("Frames");
        if let Ok(inner) = self.0.try_lock() {
            debug.field("expected_replies", &inner.expected_replies);
        }
        debug.finish()
    }
}

impl Inner {
    fn push(
        &mut self,
        channel_id: ChannelId,
        frame: AMQPFrame,
        canceler: Box<dyn Cancelable + Send + Sync>,
        expected_reply: Option<ExpectedReply>,
        resolver: Option<PromiseResolver<()>>,
    ) {
        let mut sending = FrameSending::new(Some(canceler), resolver);
        // Shutdown/recovery rejects ordinary work, but the peer's mandatory
        // close acknowledgement still has to reach the wire on channel zero.
        let close_ok = matches!(
            (channel_id, &frame),
            (
                0,
                AMQPFrame::Method(
                    0,
                    AMQPClass::Connection(crate::protocol::connection::AMQPMethod::CloseOk(_))
                )
            )
        );
        if let Some(error) = self.check_poison(channel_id).filter(|_| !close_ok) {
            trace!(channel=%channel_id, "Discarding frame because of poisoning");
            if let Some(reply) = expected_reply {
                Self::cancel_expected_reply(reply, error.clone());
            }
            sending.reject(error);
            return;
        }

        if let (AMQPFrame::Method(_, method), Some(reply)) = (&frame, &expected_reply) {
            sending.request_written = reply
                .1
                .expect_method(method.get_amqp_class_id(), method.get_amqp_method_id());
        }
        let entry = FrameEntry::new(frame, sending);
        if self.blocked_channels.contains(&channel_id) && !entry.bypasses_channel_flow() {
            self.deferred_frames
                .entry(channel_id)
                .or_default()
                .push_back(entry);
        } else {
            self.frames.push_back(entry);
        }
        if let Some(reply) = expected_reply {
            trace!(
                channel=%channel_id,
                "state is now waiting"
            );
            self.expected_replies
                .entry(channel_id)
                .or_default()
                .push_back(reply);
        }
    }

    fn push_frames(
        &mut self,
        channel_id: ChannelId,
        mut frames: Vec<AMQPFrame>,
        resolver: PromiseResolver<()>,
    ) {
        let last_frame = frames.pop();

        if let Some(error) = self.check_poison(channel_id) {
            trace!(channel=%channel_id, count=frames.len(), "Discarding frames because of poisoning");
            resolver.reject(error);
            return;
        }

        if self.paused_channels.contains(&channel_id) {
            self.blocked_channels.insert(channel_id);
        }
        let queue = if self.blocked_channels.contains(&channel_id) {
            self.deferred_frames.entry(channel_id).or_default()
        } else {
            &mut self.frames
        };
        for frame in frames {
            queue.push_back(frame.into());
        }

        if let Some(last_frame) = last_frame {
            queue.push_back((last_frame, Some(resolver)).into());
        } else {
            resolver.resolve(());
        }
    }

    fn check_poison(&self, channel_id: ChannelId) -> Option<Error> {
        self.errors.channel_poison(channel_id)
    }

    fn pop(&mut self) -> Option<FrameEntry> {
        while let Some(frame) = self.retry_frames.pop_front() {
            let channel = frame.channel_id();
            let is_publish = matches!(
                &*frame,
                AMQPFrame::Method(_, AMQPClass::Basic(AMQPMethod::Publish(_)))
            );
            if !frame.bypasses_channel_flow()
                && (self.blocked_channels.contains(&channel)
                    || (is_publish && self.paused_channels.contains(&channel)))
            {
                self.defer_retry(frame, is_publish);
                continue;
            }
            return Some(frame);
        }
        if let Some(frame) = self.publish_frames.pop_front() {
            return Some(frame);
        }
        loop {
            let frame = self.frames.pop_front()?;
            let channel = frame.channel_id();
            let is_publish = matches!(
                &*frame,
                AMQPFrame::Method(_, AMQPClass::Basic(AMQPMethod::Publish(_)))
            );
            if !frame.bypasses_channel_flow()
                && (self.blocked_channels.contains(&channel)
                    || (is_publish && self.paused_channels.contains(&channel)))
            {
                self.blocked_channels.insert(channel);
                self.deferred_frames
                    .entry(channel)
                    .or_default()
                    .push_back(frame);
                continue;
            }
            if is_publish {
                // Content frames must immediately follow their publish method.
                while self.frames.front().is_some_and(|next| {
                    matches!(&**next, AMQPFrame::Header(..) | AMQPFrame::Body(..))
                }) {
                    self.publish_frames.push_back(self.frames.pop_front()?);
                }
                return Some(frame);
            }
            return Some(frame);
        }
    }

    fn defer_retry(&mut self, frame: FrameEntry, is_publish: bool) {
        let channel = frame.channel_id();
        self.blocked_channels.insert(channel);
        let mut group = VecDeque::from([frame]);
        if is_publish {
            while self.publish_frames.front().is_some_and(|next| {
                next.channel_id() == channel
                    && matches!(&**next, AMQPFrame::Header(..) | AMQPFrame::Body(..))
            }) {
                group.push_back(self.publish_frames.pop_front().unwrap());
            }
        }
        if let Some(existing) = self.deferred_frames.get_mut(&channel) {
            group.append(existing);
        }
        self.deferred_frames.insert(channel, group);
    }

    fn set_flow(&mut self, channel: ChannelId, active: bool) {
        if active {
            self.paused_channels.remove(&channel);
            if let Some(mut restored) = self.deferred_frames.remove(&channel) {
                self.blocked_channels.remove(&channel);
                restored.append(&mut self.frames);
                self.frames = restored;
            }
        } else {
            self.paused_channels.insert(channel);
        }
    }

    fn next_ready_index(&self) -> Option<usize> {
        let mut newly_blocked = HashSet::new();
        for (index, frame) in self.frames.iter().enumerate() {
            if frame.bypasses_channel_flow() {
                return Some(index);
            }
            let channel = frame.channel_id();
            if self.blocked_channels.contains(&channel) || newly_blocked.contains(&channel) {
                continue;
            }
            if matches!(
                &**frame,
                AMQPFrame::Method(_, AMQPClass::Basic(AMQPMethod::Publish(_)))
            ) && self.paused_channels.contains(&channel)
            {
                newly_blocked.insert(channel);
                continue;
            }
            return Some(index);
        }
        None
    }

    fn has_ready(&self) -> bool {
        !self.retry_frames.is_empty()
            || !self.publish_frames.is_empty()
            || self.next_ready_index().is_some()
    }

    fn has_pending(&self) -> bool {
        !(self.retry_frames.is_empty()
            && self.publish_frames.is_empty()
            && self.frames.is_empty()
            && self.deferred_frames.is_empty())
    }

    fn drop_pending(&mut self, error: Error) {
        Self::drop_pending_frames(&mut self.retry_frames, error.clone());
        Self::drop_pending_frames(&mut self.publish_frames, error.clone());
        Self::drop_pending_frames(&mut self.frames, error.clone());
        for frames in self.deferred_frames.values_mut() {
            Self::drop_pending_frames(frames, error.clone());
        }
        self.deferred_frames.clear();
        self.paused_channels.clear();
        self.blocked_channels.clear();
        self.clear_all_expected_replies(error.clone());
        self.errors
            .0
            .lock()
            .unwrap_or_else(|error| error.into_inner())
            .connection = Some(error);
    }

    fn drop_pending_frames(frames: &mut VecDeque<FrameEntry>, error: Error) {
        for frame in std::mem::take(frames) {
            match frame.frame {
                AMQPFrame::Method(_, AMQPClass::Basic(AMQPMethod::Cancel(_))) => {
                    frame.sending.resolve();
                }
                _ => frame.reject(error.clone()),
            }
        }
    }

    fn drop_frames_for_channel(&mut self, channel_id: ChannelId, error: Error) {
        Self::drop_pending_frames_for_channel(channel_id, &mut self.retry_frames, error.clone());
        Self::drop_pending_frames_for_channel(channel_id, &mut self.publish_frames, error.clone());
        Self::drop_pending_frames_for_channel(channel_id, &mut self.frames, error.clone());
        self.blocked_channels.remove(&channel_id);
        self.paused_channels.remove(&channel_id);
        if let Some(mut deferred) = self.deferred_frames.remove(&channel_id) {
            Self::drop_pending_frames_for_channel(channel_id, &mut deferred, error);
        }
    }

    fn drop_pending_frames_for_channel(
        channel_id: ChannelId,
        frames: &mut VecDeque<FrameEntry>,
        error: Error,
    ) {
        frames.retain(|frame| {
            if frame.channel_id() == channel_id {
                frame.reject(error.clone());
                false
            } else {
                true
            }
        })
    }

    fn next_expected_close_ok_reply(
        &mut self,
        channel_id: ChannelId,
        error: Error,
    ) -> Option<Reply> {
        let expected_replies = self.expected_replies.get_mut(&channel_id)?;
        while let Some(reply) = expected_replies.pop_front() {
            match &reply.0 {
                Reply::ChannelCloseOk(_) => return Some(reply.0),
                Reply::BasicCancelOk(resolver, ..) => resolver.settle_cancel(error.clone()),
                _ => reply.1.cancel(error.clone()),
            }
        }
        None
    }

    fn clear_all_expected_replies(&mut self, error: Error) {
        for (_, replies) in self.expected_replies.drain() {
            Self::cancel_expected_replies(replies, error.clone());
        }
    }

    fn cancel_expected_replies(replies: VecDeque<ExpectedReply>, error: Error) {
        for reply in replies {
            Self::cancel_expected_reply(reply, error.clone());
        }
    }

    fn cancel_expected_reply(reply: ExpectedReply, error: Error) {
        let ExpectedReply(reply, cancel) = reply;
        match reply {
            Reply::BasicCancelOk(resolver, ..) => resolver.settle_cancel(error),
            _ => cancel.cancel(error.clone()),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Promise, protocol::basic};

    fn publish(channel: ChannelId) -> (ChannelId, AMQPFrame) {
        (
            channel,
            AMQPFrame::Method(
                channel,
                AMQPClass::Basic(AMQPMethod::Publish(basic::Publish::default())),
            ),
        )
    }

    #[test]
    fn later_method_does_not_overtake_queued_publish() {
        let frames = Frames::default();
        let (channel, frame) = publish(1);
        let (_, resolver) = Promise::new("publish");
        frames.push_frames(channel, vec![frame], resolver);
        let (_, resolver) = Promise::<()>::new("method");
        frames.push(
            channel,
            AMQPFrame::Method(
                channel,
                AMQPClass::Basic(AMQPMethod::Ack(basic::Ack::default())),
            ),
            Box::new(resolver),
            None,
            None,
        );

        assert!(matches!(
            &*frames.pop().unwrap(),
            AMQPFrame::Method(_, AMQPClass::Basic(AMQPMethod::Publish(_)))
        ));
        assert!(matches!(
            &*frames.pop().unwrap(),
            AMQPFrame::Method(_, AMQPClass::Basic(AMQPMethod::Ack(_)))
        ));
    }

    #[test]
    fn paused_channel_does_not_block_other_publishes() {
        let frames = Frames::default();
        for channel in [1, 2] {
            let (_, resolver) = Promise::new("publish");
            frames.push_frames(channel, vec![publish(channel).1], resolver);
        }
        frames.set_flow(1, false);
        assert!(frames.has_ready());
        assert_eq!(frames.pop().unwrap().channel_id(), 2);
        assert!(!frames.has_ready());
        frames.set_flow(1, true);
        assert_eq!(frames.pop().unwrap().channel_id(), 1);
    }

    #[test]
    fn paused_publish_blocks_later_transaction_commit_on_same_channel() {
        let frames = Frames::default();
        frames.set_flow(1, false);
        let (_, resolver) = Promise::new("publish");
        frames.push_frames(1, vec![publish(1).1], resolver);
        let (_, resolver) = Promise::<()>::new("commit");
        frames.push(
            1,
            AMQPFrame::Method(
                1,
                AMQPClass::Tx(amq_protocol::protocol::tx::AMQPMethod::Commit(
                    amq_protocol::protocol::tx::Commit {},
                )),
            ),
            Box::new(resolver),
            None,
            None,
        );
        let (_, resolver) = Promise::<()>::new("other channel");
        frames.push(
            2,
            AMQPFrame::Method(2, AMQPClass::Basic(AMQPMethod::Ack(basic::Ack::default()))),
            Box::new(resolver),
            None,
            None,
        );

        assert_eq!(frames.pop().unwrap().channel_id(), 2);
        assert!(!frames.has_ready());
        frames.set_flow(1, true);
        assert!(matches!(
            &*frames.pop().unwrap(),
            AMQPFrame::Method(1, AMQPClass::Basic(AMQPMethod::Publish(_)))
        ));
        assert!(matches!(
            &*frames.pop().unwrap(),
            AMQPFrame::Method(
                1,
                AMQPClass::Tx(amq_protocol::protocol::tx::AMQPMethod::Commit(_))
            )
        ));
    }

    #[test]
    fn paused_publishes_are_deferred_at_enqueue() {
        let frames = Frames::default();
        frames.set_flow(1, false);
        for _ in 0..1000 {
            let (_, resolver) = Promise::new("publish");
            frames.push_frames(1, vec![publish(1).1], resolver);
        }
        assert!(!frames.has_ready());
        let inner = frames.lock_inner();
        assert!(inner.frames.is_empty());
        assert_eq!(inner.deferred_frames[&1].len(), 1000);
    }

    #[test]
    fn channel_flow_reply_passes_a_paused_publish() {
        for pause_before_enqueue in [false, true] {
            let frames = Frames::default();
            if pause_before_enqueue {
                frames.set_flow(1, false);
            }
            let (_, resolver) = Promise::new("publish");
            frames.push_frames(1, vec![publish(1).1], resolver);
            if !pause_before_enqueue {
                frames.set_flow(1, false);
            }
            let (_, resolver) = Promise::new("flow-ok");
            frames.push(
                1,
                AMQPFrame::Method(
                    1,
                    AMQPClass::Channel(amq_protocol::protocol::channel::AMQPMethod::FlowOk(
                        amq_protocol::protocol::channel::FlowOk { active: false },
                    )),
                ),
                Box::new(resolver.clone()),
                None,
                Some(resolver),
            );

            assert!(frames.has_ready());
            let reply = frames.pop().unwrap();
            assert!(matches!(
                &*reply,
                AMQPFrame::Method(
                    1,
                    AMQPClass::Channel(amq_protocol::protocol::channel::AMQPMethod::FlowOk(_))
                )
            ));
            frames.retry(reply);
            assert!(frames.pop().is_some());
            assert!(!frames.has_ready());

            frames.set_flow(1, true);
            assert!(matches!(
                &*frames.pop().unwrap(),
                AMQPFrame::Method(1, AMQPClass::Basic(AMQPMethod::Publish(_)))
            ));
        }
    }

    #[test]
    fn cancel_ok_passes_a_paused_publish_and_survives_retirement() {
        for retire_before_pop in [false, true] {
            let frames = Frames::default();
            frames.set_flow(1, false);
            let (write, resolver) = Promise::new("publish");
            frames.push_frames(1, vec![publish(1).1], resolver);
            let (reply, resolver) = Promise::new("cancel-ok");
            frames.push(
                1,
                AMQPFrame::Method(
                    1,
                    AMQPClass::Basic(AMQPMethod::CancelOk(basic::CancelOk {
                        consumer_tag: "c".into(),
                    })),
                ),
                Box::new(resolver.clone()),
                None,
                Some(resolver),
            );
            assert!(frames.has_ready());
            if retire_before_pop {
                frames.retire_paused(
                    1,
                    crate::ErrorKind::InvalidChannelState(
                        crate::ChannelState::Closing,
                        "channel.close",
                    )
                    .into(),
                );
                write.try_wait().unwrap().unwrap_err();
            } else {
                assert!(write.try_wait().is_none());
            }
            let frame = frames.pop().unwrap();
            assert!(matches!(&*frame, AMQPFrame::Method(1,
                AMQPClass::Basic(AMQPMethod::CancelOk(ok))) if ok.consumer_tag.as_str() == "c"));
            frames.retry(frame);
            let retry = frames.pop().unwrap();
            assert!(reply.try_wait().is_none());
            retry.sending.resolve();
            reply.try_wait().unwrap().unwrap();
            assert!(!frames.has_ready());
        }
    }

    #[test]
    fn paused_close_keeps_content_only_for_a_started_publish() {
        for started in [false, true] {
            let frames = Frames::default();
            let (_, resolver) = Promise::new("publish");
            frames.push_frames(
                1,
                vec![
                    publish(1).1,
                    AMQPFrame::Header(
                        1,
                        amq_protocol::frame::AMQPContentHeader {
                            class_id: 60,
                            body_size: 0,
                            properties: crate::BasicProperties::default(),
                        },
                    ),
                ],
                resolver,
            );
            if started {
                assert!(frames.pop().is_some());
            }
            frames.set_flow(1, false);
            frames.retire_paused(1, std::io::Error::other("closed").into());
            if started {
                assert!(matches!(&*frames.pop().unwrap(), AMQPFrame::Header(1, _)));
            }
            assert!(!frames.has_pending());
        }
    }

    #[test]
    fn retried_publish_keeps_its_content_when_flow_pauses() {
        let frames = Frames::default();
        frames.retry(publish(1).1.into());
        frames.lock_inner().publish_frames.push_back(
            AMQPFrame::Header(
                1,
                amq_protocol::frame::AMQPContentHeader {
                    class_id: 60,
                    body_size: 0,
                    properties: crate::BasicProperties::default(),
                },
            )
            .into(),
        );
        frames.set_flow(1, false);
        assert!(frames.pop().is_none());
        assert!(!frames.has_ready());
        frames.set_flow(1, true);
        assert!(matches!(
            &*frames.pop().unwrap(),
            AMQPFrame::Method(1, AMQPClass::Basic(AMQPMethod::Publish(_)))
        ));
        assert!(matches!(&*frames.pop().unwrap(), AMQPFrame::Header(1, _)));
    }
}
#[cfg(test)]
mod close_ok_tests {
    use super::*;
    use crate::{ErrorKind, Promise, protocol::connection};

    #[test]
    fn poisoned_admission_keeps_only_the_connection_close_acknowledgement() {
        for recovery in [false, true] {
            let cause: Error = std::io::Error::other("first close cause").into();
            let frames = Frames::default();
            if recovery {
                frames.poison_channel(0, cause.clone());
            } else {
                frames.error_context().0.lock().unwrap().connection = Some(cause.clone());
            }
            let (ordinary, rejected) = Promise::new("ordinary work");
            frames.push(
                0,
                AMQPFrame::Heartbeat,
                Box::new(rejected.clone()),
                None,
                Some(rejected),
            );
            let error = ordinary.try_wait().unwrap().unwrap_err();
            let (ErrorKind::IOError(expected), ErrorKind::IOError(actual)) =
                (cause.kind(), error.kind())
            else {
                panic!("ordinary work keeps its original cause")
            };
            assert!(Arc::ptr_eq(expected, actual));
            assert!(frames.pop().is_none());

            let (written, resolver) = Promise::new("connection.close-ok");
            frames.push(
                0,
                AMQPFrame::Method(
                    0,
                    AMQPClass::Connection(connection::AMQPMethod::CloseOk(connection::CloseOk {})),
                ),
                Box::new(resolver.clone()),
                None,
                Some(resolver),
            );
            assert!(
                written.try_wait().is_none(),
                "admission is not write completion"
            );
            let frame = frames.pop().expect("CloseOk admitted after poison");
            assert!(matches!(
                frame.frame,
                AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::CloseOk(_)))
            ));
            frame.sending.resolve();
            written.try_wait().unwrap().unwrap();
            assert!(frames.pop().is_none());
        }
    }
}
