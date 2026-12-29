use crate::error::ReceivedClose;
use crate::{
    BasicProperties, ChannelState, ChannelStatus, Connection, ConnectionState, ConnectionStatus,
    Error, ErrorKind, ExchangeKind, Promise, PromiseResolver, RemoteClose, Result,
    acknowledgement::Acknowledgements,
    auth::AuthProvider,
    basic_get_delivery::BasicGetDelivery,
    channel_closer::ChannelCloser,
    channel_receiver_state::DeliveryCause,
    configuration::{NegotiatedConfig, RecoveryConfig},
    connection_closer::ConnectionCloser,
    connection_step::{ConnectionStep, HandshakeResolver},
    consumer::Consumer,
    consumers::Consumers,
    events::EventsSender,
    frames::{ExpectedReply, Frames},
    internal_rpc::InternalRPCHandle,
    message::{BasicGetMessage, BasicReturnMessage, Delivery},
    promise::Cancelable,
    protocol::{self, AMQPClass, AMQPError, AMQPHardError},
    publisher_confirm::{Confirmation, PublisherConfirm},
    queue::Queue,
    registry::Registry,
    returned_messages::{Handover, ReturnedMessages},
    socket_state::SocketStateHandle,
    topology::ChannelDefinition,
    types::*,
};
use amq_protocol::frame::{AMQPContentHeader, AMQPFrame};
use std::{convert::TryFrom, fmt, sync::Arc};
use tracing::{error, info, trace};

/// Main entry point for most AMQP operations.
///
/// It serves as a lightweight connection and can be obtained from a
/// [`Connection`] by calling [`Connection::create_channel`].
///
/// See also the RabbitMQ documentation on [channels](https://www.rabbitmq.com/channels.html).
///
/// # Sharing channels across threads
///
/// The AMQP specification and RabbitMQ both officially discourage sharing a
/// channel across threads: the intent is that each OS thread owns its own
/// channel exclusively.
///
/// Rust's async ecosystem changes the picture. Futures and tasks are *green
/// threads* that are not pinned to a particular OS thread; work-stealing
/// executors (such as Tokio's multi-threaded runtime) can migrate a task to a
/// different OS thread between any two `.await` points. This means that even
/// code that never deliberately shares a channel would violate the
/// one-channel-per-thread rule under a work-stealing executor.
///
/// Lapin accounts for this: `Channel` is `Clone + Send + Sync` and all
/// internal state is protected by the appropriate synchronisation primitives.
/// It is therefore safe to clone a `Channel` and use the clones from different
/// tasks — or from different OS threads — concurrently.
#[derive(Clone)]
pub struct Channel {
    #[cfg(test)]
    close_dispatch: Arc<std::sync::Mutex<Vec<(Identifier, Identifier)>>>,
    connection_close_observer: Option<Arc<dyn crate::RemoteCloseObserver>>,
    remote_close_observer: Option<Arc<dyn crate::RemoteCloseObserver>>,
    id: ChannelId,
    expected_generation: Option<u64>,
    configuration: NegotiatedConfig,
    status: ChannelStatus,
    connection_status: ConnectionStatus,
    local_registry: Registry,
    acknowledgements: Acknowledgements,
    publish_lock: Arc<std::sync::Mutex<()>>,
    consumers: Consumers,
    basic_get_delivery: BasicGetDelivery,
    returned_messages: ReturnedMessages,
    waker: SocketStateHandle,
    internal_rpc: InternalRPCHandle,
    frames: Frames,
    events_sender: EventsSender,
    channel_closer: Option<Arc<ChannelCloser>>,
    _connection_closer: Option<Arc<ConnectionCloser>>,
    recovery_config: RecoveryConfig,
}

impl PartialEq for Channel {
    fn eq(&self, other: &Self) -> bool {
        self.id == other.id
    }
}

impl fmt::Debug for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Channel")
            .field("id", &self.id)
            .field("configuration", &self.configuration)
            .field("status", &self.status)
            .field("connection_status", &self.connection_status)
            .field("acknowledgements", &self.acknowledgements)
            .field("consumers", &self.consumers)
            .field("basic_get_delivery", &self.basic_get_delivery)
            .field("returned_messages", &self.returned_messages)
            .field("frames", &self.frames)
            .finish()
    }
}

impl Channel {
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        channel_id: ChannelId,
        configuration: NegotiatedConfig,
        connection_status: ConnectionStatus,
        waker: SocketStateHandle,
        internal_rpc: InternalRPCHandle,
        frames: Frames,
        connection_closer: Option<Arc<ConnectionCloser>>,
        recovery_config: RecoveryConfig,
        events_sender: EventsSender,
        connection_close_observer: Option<Arc<dyn crate::RemoteCloseObserver>>,
        remote_close_observer: Option<Arc<dyn crate::RemoteCloseObserver>>,
    ) -> Channel {
        let returned_messages = ReturnedMessages::default();
        let status =
            ChannelStatus::new(channel_id, internal_rpc.clone(), connection_status.clone());
        let channel_closer = if channel_id == 0 {
            None
        } else {
            Some(Arc::new(ChannelCloser::new(
                channel_id,
                status.clone(),
                internal_rpc.clone(),
            )))
        };
        Self {
            #[cfg(test)]
            close_dispatch: Arc::default(),
            connection_close_observer,
            remote_close_observer,
            id: channel_id,
            expected_generation: None,
            local_registry: Registry::new(configuration.collect_topology),
            configuration,
            status,
            connection_status,
            acknowledgements: Acknowledgements::new(channel_id, returned_messages.clone()),
            publish_lock: Arc::new(std::sync::Mutex::new(())),
            consumers: Consumers::default(),
            basic_get_delivery: BasicGetDelivery::default(),
            returned_messages,
            waker,
            internal_rpc,
            frames,
            events_sender,
            channel_closer,
            _connection_closer: connection_closer,
            recovery_config,
        }
    }

    /// Bind public operations to one delivery-tag generation. Enqueueing and
    /// recovery invalidation are synchronized so stale operations cannot cross reconnect.
    #[must_use]
    pub fn at_generation(&self, generation: u64) -> Self {
        let mut c = self.clone();
        c.expected_generation = Some(generation);
        c
    }

    /// Whether a consumer with this tag is still registered on this channel.
    #[must_use]
    pub fn has_consumer(&self, tag: &str) -> bool {
        self.consumers.contains(tag)
    }

    /// Return a snapshot of the current channel state.
    #[must_use]
    pub fn status(&self) -> &ChannelStatus {
        &self.status
    }

    /// Wait for the channel to be recovered after a connection error.
    ///
    /// If auto-recovery is enabled and `error` is recoverable, this suspends
    /// the caller until the IO loop has reconnected and replayed the topology.
    /// Returns `Ok(())` when recovery is complete, or re-returns `error` if
    /// recovery is not possible.
    pub async fn wait_for_recovery(&self, error: Error) -> Result<()> {
        if self.recovery_config.can_recover(&error)
            && let Some(notifier) = error.notifier()
        {
            notifier.await;
            return Ok(());
        }
        Err(error)
    }

    pub(crate) fn set_closing(&self, error: Option<Error>) {
        self.set_state(ChannelState::Closing);
        self.basic_get_delivery
            .cancel(error.clone().unwrap_or_else(|| {
                Error::from(ErrorKind::InvalidChannelState(
                    ChannelState::Closing,
                    "channel closing",
                ))
                .with_remote_close(self.status.remote_close())
            }));
        if let Some(error) = error {
            self.error_publisher_confirms(error.clone());
            self.consumers.error(error, false);
        } else {
            self.consumers.start_cancel();
        }
    }

    pub(crate) fn set_closed(&self, error: Error) {
        let error = error.with_remote_close(self.status.remote_close());
        self.set_state(ChannelState::Closed);
        self.basic_get_delivery.cancel(error.clone());
        self.error_publisher_confirms(error.clone());
        self.cancel_consumers();
        self.internal_rpc.remove_channel(self.id, error);
    }

    // Only called in case of a protocol failure
    pub(crate) fn set_connection_error(&self, error: Error) {
        let error = error.with_remote_close(self.status.remote_close());
        self.set_state(ChannelState::Error);
        self.basic_get_delivery.cancel(error.clone());
        self.error_publisher_confirms(error.clone());
        self.error_consumers(error.clone());
        self.internal_rpc.remove_channel(self.id, error.clone());
    }

    fn error_publisher_confirms(&self, error: Error) {
        self.acknowledgements.on_channel_error(error);
    }

    fn cancel_consumers(&self) {
        self.consumers.cancel();
    }

    fn error_consumers(&self, error: Error) {
        let recover = self.recovery_config.can_recover(&error);
        self.consumers.error(error, recover);
    }

    pub(crate) fn set_state(&self, state: ChannelState) {
        self.status.set_state(state);
    }

    /// Return the numeric channel ID assigned by the server.
    #[must_use]
    pub fn id(&self) -> ChannelId {
        self.id
    }

    pub(crate) fn clone_internal(&self) -> Self {
        let mut this = self.clone();
        this.channel_closer = None;
        this
    }

    fn wake(&self) {
        trace!(channel=%self.id, "wake");
        self.waker.wake()
    }

    fn validate_method_sequence(&self) -> Result<()> {
        if self.status.pending_content() {
            return Err(ErrorKind::ProtocolViolation(AMQPError::new(
                AMQPHardError::UNEXPECTEDFRAME.into(),
                format!("method during unfinished content on channel {}", self.id).into(),
            ))
            .into());
        }
        Ok(())
    }

    fn validate_channel0(&self) -> Result<()> {
        if self.id == 0 {
            Ok(())
        } else {
            Err(ErrorKind::ProtocolViolation(AMQPError::new(
                AMQPHardError::COMMANDINVALID.into(),
                format!("connection frame received on channel {}", self.id).into(),
            ))
            .into())
        }
    }
    fn reject_connection_frame(&self, error: &Error, class_id: Identifier, method_id: Identifier) {
        error!(channel=%self.id, "Rejecting frame and closing connection");
        #[cfg(test)]
        self.close_dispatch
            .lock()
            .unwrap()
            .push((class_id, method_id));
        let _ = self.reject_frame_error(0, error.clone(), class_id, method_id);
    }

    fn assert_channel0(&self, class_id: Identifier, method_id: Identifier) -> Result<()> {
        let result = self.validate_channel0();
        if let Err(error) = &result {
            self.reject_connection_frame(error, class_id, method_id);
        }
        result
    }

    /// Perform a graceful AMQP channel close.
    ///
    /// Sends `Channel.Close` and waits for `Channel.Close-Ok`. Use
    /// `reply_code = 200` and `reply_text = "OK"` for a normal shutdown.
    pub async fn close(&self, reply_code: ReplyCode, reply_text: ShortString) -> Result<()> {
        self.do_channel_close(reply_code, reply_text, 0, 0).await
    }

    /// Admit a channel close and expose its native completion receiver.
    pub fn close_completion(
        &self,
        reply_code: ReplyCode,
        reply_text: ShortString,
    ) -> Result<crate::Completion<()>> {
        self.do_channel_close_completion(reply_code, reply_text, 0, 0)
    }

    /// Start a message consumer on `queue`.
    ///
    /// Returns a [`Consumer`] stream that yields [`Delivery`] values.
    /// `consumer_tag` uniquely identifies this consumer on the channel; pass
    /// an empty string to let the server generate one.
    ///
    /// See [`Consumer`] for acknowledgement and prefetch documentation.
    pub async fn basic_consume(
        &self,
        queue: ShortString,
        consumer_tag: ShortString,
        options: BasicConsumeOptions,
        arguments: FieldTable,
    ) -> Result<Consumer> {
        let consumer = self
            .do_basic_consume(queue, consumer_tag, options, arguments, None, None)
            .await?;
        Ok(consumer.external(self.id))
    }

    /// Admit a consumer and expose its native completion receiver.
    pub fn basic_consume_completion(
        &self,
        queue: ShortString,
        consumer_tag: ShortString,
        options: BasicConsumeOptions,
        arguments: FieldTable,
    ) -> Result<crate::Completion<Consumer>> {
        self.basic_consume_completion_with_retirement(queue, consumer_tag, options, arguments, None)
    }

    /// Bind an optional retirement sink before publishing the consumer.
    pub fn basic_consume_completion_with_retirement(
        &self,
        queue: ShortString,
        consumer_tag: ShortString,
        options: BasicConsumeOptions,
        arguments: FieldTable,
        retirement: Option<Box<dyn crate::ConsumerRetirement>>,
    ) -> Result<crate::Completion<Consumer>> {
        let id = self.id;
        Promise::map_dispatch(
            "basic.consume.external",
            || {
                self.do_basic_consume_completion(
                    queue,
                    consumer_tag,
                    options,
                    arguments,
                    None,
                    retirement,
                )
            },
            move |consumer| consumer.external(id),
        )
    }

    /// Synchronously fetch a single message from `queue`.
    ///
    /// Returns `None` if the queue is empty, or `Some(`[`BasicGetMessage`]`)`.
    /// Unlike [`basic_consume`], this does not establish a long-lived
    /// consumer; it is a one-shot pull. For high-throughput use cases prefer
    /// [`basic_consume`].
    ///
    /// [`basic_consume`]: Self::basic_consume
    pub async fn basic_get(
        &self,
        queue: ShortString,
        options: BasicGetOptions,
    ) -> Result<Option<BasicGetMessage>> {
        self.do_basic_get(queue, options, None).await
    }

    /// Admit a get and expose its native completion receiver, including the
    /// complete body and its receive reservation, or the empty/error result.
    pub fn basic_get_completion(
        &self,
        queue: ShortString,
        options: BasicGetOptions,
    ) -> Result<crate::Completion<Option<BasicGetMessage>>> {
        self.do_basic_get_completion(queue, options, None)
    }

    /// Declare an exchange, creating it if it does not already exist.
    ///
    /// `kind` selects the exchange type (direct, fanout, topic, headers, or a
    /// custom plugin type). Pass [`ExchangeDeclareOptions::default()`] for a
    /// transient, non-internal, non-passive exchange. Setting
    /// [`ExchangeDeclareOptions::passive`] makes the declaration a no-op that
    /// only checks for the exchange's existence.
    pub async fn exchange_declare(
        &self,
        exchange: ShortString,
        kind: ExchangeKind,
        options: ExchangeDeclareOptions,
        arguments: FieldTable,
    ) -> Result<()> {
        self.do_exchange_declare(
            exchange,
            kind.kind().into(),
            options,
            arguments,
            kind.clone(),
        )
        .await
    }

    /// Admit an exchange declaration and expose its native completion receiver.
    pub fn exchange_declare_completion(
        &self,
        exchange: ShortString,
        kind: ExchangeKind,
        options: ExchangeDeclareOptions,
        arguments: FieldTable,
    ) -> Result<crate::Completion<()>> {
        self.do_exchange_declare_completion(
            exchange,
            kind.kind().into(),
            options,
            arguments,
            kind.clone(),
        )
    }

    /// Wait for all outstanding publisher confirms and return any returned messages.
    ///
    /// Blocks until every [`PublisherConfirm`] produced by prior
    /// [`basic_publish`] calls on this channel has been resolved by the
    /// broker. Returns the list of messages that were returned (unroutable
    /// mandatory or immediate messages).
    ///
    /// Requires publisher confirms to be enabled via [`confirm_select`].
    ///
    /// [`basic_publish`]: Self::basic_publish
    /// [`confirm_select`]: Self::confirm_select
    pub async fn wait_for_confirms(&self) -> Result<Vec<BasicReturnMessage>> {
        self.wait_for_confirms_completion().await
    }

    /// From now on, report a returned message that no confirmation is due for
    /// as [`Event::Returned`], in order with the connection's other events,
    /// instead of collecting it for [`wait_for_confirms`]. Without an events
    /// listener it is dropped. Confirmed publications are unaffected.
    ///
    /// [`Event::Returned`]: crate::Event::Returned
    /// [`wait_for_confirms`]: Self::wait_for_confirms
    pub fn report_returns_as_events(&self) {
        self.returned_messages.returns_as_events();
    }

    /// Admit the legacy confirm drain and expose its native completion receiver.
    pub fn wait_for_confirms_completion(&self) -> crate::Completion<Vec<BasicReturnMessage>> {
        if let Some(last_pending) = self.acknowledgements.wait_for_pending() {
            trace!("Waiting for pending confirms");
            let returned_messages = self.returned_messages.clone();
            last_pending.map("wait_for_confirms", move |()| returned_messages.drain())
        } else {
            trace!("No confirms to wait for");
            Promise::new_with_data("wait_for_confirms", Ok(self.returned_messages.drain()))
        }
    }

    #[cfg(test)]
    pub(crate) fn register_queue(
        &self,
        name: ShortString,
        options: QueueDeclareOptions,
        arguments: FieldTable,
    ) {
        self.local_registry.register_queue(name, options, arguments);
    }

    #[cfg(test)]
    pub(crate) fn register_consumer(&self, tag: ShortString, consumer: Consumer) {
        self.consumers
            .register(tag, None, || consumer, None, None)
            .expect("fixture registers distinct consumer tags");
    }

    /// Refuses a method whose whole frame would exceed the connection's
    /// frame ceiling, before anything is queued or registered for it.
    pub(crate) fn admit_frames(&self, method: &AMQPClass) -> Result<()> {
        let maximum = self.configuration.frame_ceiling();
        let observed = crate::frame_size::method_frame_bytes(method)?;
        if observed > maximum {
            return Err(crate::OutboundLimit::FrameBytes.exceeded(maximum, observed));
        }
        Ok(())
    }

    /// Refuses a publication whose method or content-header frame would
    /// exceed the connection's frame ceiling. The publication entries run the
    /// same check before registering a confirmation; a caller that books the
    /// publication itself runs it first. Body frames are split below the
    /// ceiling and never refused.
    pub fn admit_publish(
        &self,
        exchange: &ShortString,
        routing_key: &ShortString,
        options: BasicPublishOptions,
        properties: &BasicProperties,
    ) -> Result<()> {
        let BasicPublishOptions {
            mandatory,
            immediate,
        } = options;
        self.admit_frames(&AMQPClass::Basic(protocol::basic::AMQPMethod::Publish(
            protocol::basic::Publish {
                exchange: exchange.clone(),
                routing_key: routing_key.clone(),
                mandatory,
                immediate,
            },
        )))?;
        let maximum = self.configuration.frame_ceiling();
        let observed = crate::frame_size::header_frame_bytes(properties)?;
        if observed > maximum {
            return Err(crate::OutboundLimit::FrameBytes.exceeded(maximum, observed));
        }
        Ok(())
    }

    #[cfg(test)]
    pub(crate) fn register_publisher_confirm(&self) -> PublisherConfirm {
        self.status.set_confirm();
        self.acknowledgements.register_pending(false).unwrap()
    }

    pub(crate) fn finalize_connection(&self) {
        self.status.finalize_connection();
    }

    pub(crate) fn init_recovery(&self, error: Error) -> Error {
        let err = self.status.set_reconnecting(error, self.topology());
        self.basic_get_delivery.cancel(err.clone());
        self.frames.drop_frames_for_channel(self.id, err.clone());
        self.poison(err.clone());
        err
    }

    fn poison(&self, error: Error) {
        self.frames.poison_channel(self.id, error);
    }

    pub(crate) fn update_recovery(&self) -> Option<ChannelDefinition> {
        self.status.update_recovery_context(|ctx| {
            self.basic_get_delivery.cancel(ctx.cause());
            // Cleanup any pending expecting reply
            ctx.set_expected_replies(self.frames.take_expected_replies(self.id));
            // Also reset the acknowledgements state for this channel
            self.acknowledgements.reset(ctx.cause());
            // Also drop frames poisoning
            self.frames.drop_channel_poison(self.id);
            ctx.topology()
        })
    }

    pub(crate) async fn start_recovery(&self) -> Result<()> {
        let topology = self
            .update_recovery()
            .ok_or_else(|| self.status.state_error("start_recovery"))?;

        // First, reopen the channel
        self.channel_open(self.clone()).await?;

        // Reenable confirm_select if needed
        if self.status.confirm() {
            self.confirm_select(ConfirmSelectOptions::default()).await?;
        }

        // Reapply the QoS settings if any, before any consumer gets
        // recreated, so that the broker doesn't flood us with deliveries
        let qos = self.status.qos();
        if let Some(prefetch_count) = qos.prefetch_count {
            self.basic_qos(prefetch_count, BasicQosOptions { global: false })
                .await?;
        }
        if let Some(prefetch_count) = qos.global_prefetch_count {
            self.basic_qos(prefetch_count, BasicQosOptions { global: true })
                .await?;
        }

        // Redeclare all exchanges
        for ex in &topology.exchanges {
            if ex.is_declared {
                self.exchange_declare(
                    ex.name.clone(),
                    ex.kind.clone().unwrap_or_default(),
                    ex.options.unwrap_or_default(),
                    ex.arguments.clone().unwrap_or_default(),
                )
                .await?;
            }
        }

        // Redeclare all exchange bindings
        for ex in &topology.exchanges {
            for binding in &ex.bindings {
                self.exchange_bind(
                    ex.name.clone(),
                    binding.source.clone(),
                    binding.routing_key.clone(),
                    ExchangeBindOptions::default(),
                    binding.arguments.clone(),
                )
                .await?;
            }
        }

        // Redeclare all queues
        for queue in &topology.queues {
            if queue.is_declared {
                self.queue_declare(
                    queue.name.clone(),
                    queue.options.unwrap_or_default(),
                    queue.arguments.clone().unwrap_or_default(),
                )
                .await?;
            }
        }

        // Redeclare all queues bindings
        for queue in &topology.queues {
            for binding in &queue.bindings {
                self.queue_bind(
                    queue.name.clone(),
                    binding.source.clone(),
                    binding.routing_key.clone(),
                    QueueBindOptions::default(),
                    binding.arguments.clone(),
                )
                .await?;
            }
        }

        // Redeclare all consumers
        for consumer in topology.consumers.iter().cloned() {
            consumer.reset();
            self.do_basic_consume(
                consumer.queue().clone(),
                consumer.tag().clone(),
                consumer.options(),
                consumer.arguments(),
                Some(consumer),
                None,
            )
            .await?;
        }

        Ok(())
    }

    pub(crate) fn send_method_frame(
        &self,
        method: AMQPClass,
        canceler: Box<dyn Cancelable + Send + Sync>,
        expected_reply: Option<ExpectedReply>,
        resolver: Option<PromiseResolver<()>>,
    ) {
        self.send_frame(
            AMQPFrame::Method(self.id, method),
            canceler,
            expected_reply,
            resolver,
        );
    }

    pub(crate) fn send_frame(
        &self,
        frame: AMQPFrame,
        canceler: Box<dyn Cancelable + Send + Sync>,
        expected_reply: Option<ExpectedReply>,
        resolver: Option<PromiseResolver<()>>,
    ) {
        let _generation = match self.status.guard_generation(self.expected_generation) {
            Ok(guard) => guard,
            Err(e) => {
                canceler.cancel(e.clone());
                if let Some(reply) = expected_reply {
                    reply.1.cancel(e.clone());
                }
                if let Some(r) = resolver {
                    r.reject(e.clone());
                }
                self.internal_rpc.set_connection_error(e);
                return;
            }
        };
        trace!(channel=%self.id, "send_frame");
        self.frames
            .push(self.id, frame, canceler, expected_reply, resolver);
        self.wake();
    }

    fn send_method_frame_with_body(
        &self,
        ctx: &'static str,
        method: AMQPClass,
        payload: &[u8],
        properties: BasicProperties,
        publisher_confirms_result: Option<PublisherConfirm>,
    ) -> Result<Promise<PublisherConfirm>> {
        let promise =
            self.send_method_frame_with_body_completion(ctx, method, payload, properties)?;
        let returned_messages = self.returned_messages.clone();
        Ok(promise.map(ctx, move |()| {
            publisher_confirms_result
                .unwrap_or_else(|| PublisherConfirm::not_requested(returned_messages))
        }))
    }

    fn send_method_frame_with_body_completion(
        &self,
        ctx: &'static str,
        method: AMQPClass,
        payload: &[u8],
        properties: BasicProperties,
    ) -> Result<Promise<()>> {
        let class_id = method.get_amqp_class_id();
        let header = AMQPContentHeader {
            class_id,
            body_size: payload.len() as PayloadSize,
            properties,
        };
        let frame_max = self.configuration.frame_ceiling();
        let mut frames = vec![
            AMQPFrame::Method(self.id, method),
            AMQPFrame::Header(self.id, header),
        ];

        let chunk_size = (frame_max as usize).saturating_sub(8 /* An empty body frame weighs 8 bytes of overhead that we cannot use for payload */).max(1);
        frames.extend(
            payload
                .chunks(chunk_size)
                .map(|chunk| AMQPFrame::Body(self.id, chunk.into())),
        );

        trace!(channel=%self.id, "send_frames");
        let (promise, resolver) = Promise::new(ctx);
        {
            let _admission = match self.status.guard_publish(self.expected_generation) {
                Ok(guard) => guard,
                Err(error) if matches!(error.kind(), ErrorKind::StaleGeneration) => {
                    self.internal_rpc.set_connection_error(error.clone());
                    return Err(error);
                }
                Err(error) => {
                    // A publisher can register after the final confirm drain.
                    if matches!(
                        error.kind(),
                        ErrorKind::InvalidChannelState(
                            ChannelState::Closed | ChannelState::Error,
                            _
                        )
                    ) {
                        self.error_publisher_confirms(error.clone());
                    }
                    resolver.reject(error);
                    return Ok(promise);
                }
            };
            resolver.observe_dispatch();
            self.frames.push_frames(self.id, frames, resolver);
        }
        self.wake();
        Ok(promise)
    }

    pub(crate) fn report_protocol_violation(
        &self,
        error: AMQPError,
        class_id: Identifier,
        method_id: Identifier,
    ) -> Result<()> {
        error!(%error);
        self.reject_frame(0, error, class_id, method_id)
    }

    fn reject_frame(
        &self,
        close_channel: ChannelId,
        error: AMQPError,
        class_id: Identifier,
        method_id: Identifier,
    ) -> Result<()> {
        self.reject_frame_error(
            close_channel,
            Error::from(ErrorKind::ProtocolViolation(error)),
            class_id,
            method_id,
        )
    }

    pub(crate) fn reject_frame_error(
        &self,
        close_channel: ChannelId,
        error: Error,
        class_id: Identifier,
        method_id: Identifier,
    ) -> Result<()> {
        if !self.connection_status.admit_rejection(error.clone()) {
            // A selected end, a rejection included, answers in its place.
            return Err(self.connection_status.error().unwrap_or(error));
        }
        if !self.connection_status.open_written() {
            // There is no Close write before Open. The handshake may be
            // between steps with no resolver in Frames.
            self.connection_status.reject_handshake(error.clone());
            return Err(error);
        }
        let handshake = self.connection_status.defer_handshake_close(error.clone());
        self.internal_rpc.reject_frame(
            close_channel,
            error.clone(),
            class_id,
            method_id,
            handshake,
        );
        Err(error)
    }

    // Called only by the rejection-to-shutdown handoff. This is a write
    // completion, not a CloseOk RPC: the rejected frame already ends the
    // connection, but its requested local close must reach the transport first.
    pub(crate) fn protocol_violation_close(
        &self,
        error: &Error,
        class_id: Identifier,
        method_id: Identifier,
    ) -> Promise<()> {
        let Some(error) = rejection_reply(error) else {
            unreachable!("only a rejected frame requests a protocol-violation close");
        };
        let error = &error;
        self.connection_status.unblock();
        let (written, resolver) = Promise::new("protocol-violation close write");
        let method = if self.id == 0 {
            AMQPClass::Connection(protocol::connection::AMQPMethod::Close(
                protocol::connection::Close {
                    reply_code: error.get_id(),
                    reply_text: error.get_message().clone(),
                    class_id,
                    method_id,
                },
            ))
        } else {
            AMQPClass::Channel(protocol::channel::AMQPMethod::Close(
                protocol::channel::Close {
                    reply_code: error.get_id(),
                    reply_text: error.get_message().clone(),
                    class_id,
                    method_id,
                },
            ))
        };
        self.send_method_frame(method, Box::new(resolver.clone()), None, Some(resolver));
        written
    }

    pub(crate) fn handle_invalid_contents(
        &self,
        error: String,
        class_id: Identifier,
        method_id: Identifier,
    ) -> Result<()> {
        error!(%error);
        let error = AMQPError::new(AMQPHardError::UNEXPECTEDFRAME.into(), error.into());
        self.report_protocol_violation(error, class_id, method_id)
    }

    pub(crate) fn retains_content(&self, class_id: Identifier) -> bool {
        self.status.retains_content(class_id)
    }

    pub(crate) fn handle_content_header_frame(
        &self,
        class_id: Identifier,
        size: PayloadSize,
        properties: BasicProperties,
    ) -> Result<()> {
        let result = self.status.set_content_length(
            self.id,
            class_id,
            size,
            |delivery_cause, confirm_mode| {
                let reservation = match &self.configuration.budget {
                    Some(budget) if delivery_cause.retains_content() => Some(budget.reserve(size)?),
                    Some(budget) => {
                        budget.validate_message_size(size)?;
                        None
                    }
                    None => None,
                };
                match delivery_cause {
                    DeliveryCause::Consume(Some(consumer)) => {
                        consumer.handle_content_header_frame(size, properties, reservation);
                    }
                    DeliveryCause::Consume(None) => {}
                    DeliveryCause::Get => {
                        self.basic_get_delivery.handle_content_header_frame(
                            size,
                            properties,
                            reservation,
                        );
                    }
                    DeliveryCause::Return => {
                        self.returned_messages.handle_content_header_frame(
                            size,
                            properties,
                            reservation,
                            confirm_mode,
                        );
                    }
                }
                Ok(())
            },
            |msg| {
                let error = AMQPError::new(AMQPHardError::FRAMEERROR.into(), msg.into());
                self.report_protocol_violation(error, class_id, 0)
            },
            |msg| self.handle_invalid_contents(msg, class_id, 0),
        );
        self.hand_over_return();
        result
    }

    pub(crate) fn handle_body_frame(&self, payload: Vec<u8>) -> Result<()> {
        let result = self.status.receive(
            self.id,
            payload.len() as PayloadSize,
            |delivery_cause, remaining_size, confirm_mode| match delivery_cause {
                DeliveryCause::Consume(Some(consumer)) => {
                    consumer.handle_body_frame(remaining_size, payload);
                }
                DeliveryCause::Consume(None) => {}
                DeliveryCause::Get => {
                    self.basic_get_delivery
                        .handle_body_frame(remaining_size, payload);
                }
                DeliveryCause::Return => {
                    self.returned_messages
                        .handle_body_frame(remaining_size, payload, confirm_mode);
                }
            },
            |msg| self.handle_invalid_contents(msg, 0, 0),
        );
        self.hand_over_return();
        result
    }

    pub(crate) fn topology(&self) -> ChannelDefinition {
        ChannelDefinition {
            exchanges: self.local_registry.exchanges_topology(),
            queues: self.local_registry.queues_topology(),
            consumers: self.consumers.topology(),
        }
    }

    /// The key the channel's observer knows it by, or its wire number.
    fn key(&self) -> u64 {
        self.remote_close_observer
            .as_ref()
            .and_then(|observer| observer.channel_key())
            .unwrap_or(u64::from(self.id))
    }

    fn hand_over_return(&self) {
        match self.returned_messages.take_handover() {
            Some(Handover::Publish(observer, message)) => observer(message),
            Some(Handover::Event(message)) => self.events_sender.returned(self.key(), message),
            None => {}
        }
    }

    /// Take the Basic.Return of the next mandatory or immediate publish on
    /// this confirming channel, as soon as its content is complete and before
    /// its confirmation, which then carries no message. Install it before that
    /// publish. The confirmation, a channel failure or a later observer drops
    /// it unused.
    ///
    /// It runs on the connection's worker outside the channel's locks. It must
    /// not block. The message holds its part of the receive limits until it is
    /// dropped, and what the confirmation waits behind can need that part.
    pub fn observe_confirmed_return(
        &self,
        observer: impl FnOnce(BasicReturnMessage) + Send + 'static,
    ) {
        self.returned_messages.observe_return(Box::new(observer));
    }

    /// Whether a confirming publish can still receive a Basic.Return.
    #[must_use]
    pub fn return_pending(&self) -> bool {
        self.acknowledgements.return_pending()
    }

    fn before_basic_publish(
        &self,
        options: BasicPublishOptions,
    ) -> Result<Option<PublisherConfirm>> {
        self.status
            .confirm()
            .then(|| {
                self.acknowledgements
                    .register_pending(options.mandatory || options.immediate)
            })
            .transpose()
    }

    /// Cancel by wire tag, as in the ordinary lapin API.
    pub async fn basic_cancel(&self, tag: ShortString, options: BasicCancelOptions) -> Result<()> {
        self.basic_cancel_completion(tag, options)?.await
    }

    /// Native completion for the ordinary tag-addressed operation.
    pub fn basic_cancel_completion(
        &self,
        tag: ShortString,
        options: BasicCancelOptions,
    ) -> Result<crate::Completion<()>> {
        let target = self.consumers.get(&tag);
        if let Some(consumer) = &target {
            consumer.start_cancel();
        }
        self.do_basic_cancel_completion(tag, options, target)
    }

    /// Cancel or join the exact registration under the caller's operation turn.
    /// A synchronous `Ok(None)` means the peer already retired it. `Ok(Some(()))`
    /// settles an admitted exchange. The return value says whether an exchange
    /// was admitted or joined.
    pub fn observe_consumer_cancel(
        &self,
        consumer: &Consumer,
        observer: impl FnOnce(Result<Option<()>>, Option<Error>) + Send + 'static,
    ) -> bool {
        if !self.status.connected() {
            observer(Err(self.status.state_error("basic.cancel")), None);
            return false;
        }
        let exchange = self.consumers.cancel_exact(consumer, |target, exchange| {
            target.start_cancel();
            crate::observe_claimed_dispatch(
                || {
                    self.do_basic_cancel_completion(
                        target.tag(),
                        BasicCancelOptions { nowait: false },
                        Some(target),
                    )
                },
                move |result, implied| exchange.finish(result, implied),
            );
        });
        let exchange = match exchange {
            Ok(Some(exchange)) => exchange,
            Ok(None) => {
                observer(Ok(None), None);
                return false;
            }
            Err(error) => {
                observer(Err(error), None);
                return false;
            }
        };
        crate::observe_claimed_dispatch(
            || {
                let (joined, resolver) = Promise::new_observed("basic.cancel joined");
                self.internal_rpc.spawn_infallible(async move {
                    let (result, implied) = exchange.wait().await;
                    match implied {
                        Some(cause) => resolver.settle_cancel(cause),
                        None => resolver.complete(result),
                    }
                });
                Ok(joined)
            },
            move |result, implied| observer(result.map(Some), implied),
        );
        true
    }

    fn acknowledgement_error(
        &self,
        error: AMQPError,
        class_id: Identifier,
        method_id: Identifier,
    ) -> Result<()> {
        error!("Got a bad acknowledgement from server, closing channel");
        self.reject_frame(self.id, error, class_id, method_id)
    }

    fn before_connection_close_ok(&self) {
        // Connection.Blocked holds publications, not the peer's close reply.
        // Shutdown/recovery has already poisoned ordinary frame admission.
        self.connection_status.unblock();
    }

    pub(crate) fn on_connection_close_ok_sent(&self, error: Error) {
        self.internal_rpc.finish_connection_shutdown();
        if !self.recovery_config.can_recover(&error) {
            if let ErrorKind::ProtocolError(_) = error.kind() {
                self.internal_rpc.set_connection_error(error);
            } else {
                self.internal_rpc.set_connection_closed(error);
            }
        }
    }

    fn next_expected_close_ok_reply(&self) -> Option<Reply> {
        self.frames.next_expected_close_ok_reply(
            self.id,
            Error::from(ErrorKind::InvalidChannelState(
                ChannelState::Closed,
                "unexpected channel.close-ok received",
            ))
            .with_remote_close(self.status.remote_close()),
        )
    }

    fn before_channel_close(&self) {
        self.start_channel_close(None);
    }

    fn start_channel_close(&self, error: Option<Error>) {
        self.set_closing(error.clone());
        self.frames.retire_paused(
            self.id,
            error.unwrap_or_else(|| self.status.state_error("channel.close")),
        );
    }

    fn on_channel_close_ok_sent(&self, error: Option<Error>) {
        let err = error.clone().unwrap_or_else(|| {
            Error::from(ErrorKind::InvalidChannelState(
                ChannelState::Closing,
                "channel.close-ok sent",
            ))
            .with_remote_close(self.status.remote_close())
        });
        self.poison(err.clone());
        self.set_closed(err);
        if let Some(error) = error {
            self.events_sender.error(error.clone());
        }
    }

    fn on_basic_recover_async_sent(&self) {
        self.consumers.drop_prefetched_messages();
    }

    fn on_basic_ack_sent(&self, multiple: bool, delivery_tag: DeliveryTag) {
        if multiple && delivery_tag == 0 {
            self.consumers.drop_prefetched_messages();
        }
    }

    fn on_basic_nack_sent(&self, multiple: bool, delivery_tag: DeliveryTag) {
        if multiple && delivery_tag == 0 {
            self.consumers.drop_prefetched_messages();
        }
    }

    fn tune_connection_configuration(
        &self,
        channel_max: ChannelId,
        frame_max: FrameSize,
        heartbeat: Heartbeat,
    ) {
        // If we disable the heartbeat (0) but the server don't, follow it and enable it too
        // If both us and the server want heartbeat enabled, pick the lowest value.
        if self.configuration.heartbeat() == 0
            || (heartbeat != 0 && heartbeat < self.configuration.heartbeat())
        {
            self.configuration.set_heartbeat(heartbeat);
        }

        if channel_max != 0 {
            // 0 means we want to take the server's value
            // If both us and the server specified a channel_max, pick the lowest value.
            if self.configuration.channel_max() == 0
                || channel_max < self.configuration.channel_max()
            {
                self.configuration.set_channel_max(channel_max);
            }
        }
        if self.configuration.channel_max() == 0 {
            self.configuration.set_channel_max(ChannelId::MAX);
        }

        if frame_max != 0 {
            // 0 means we want to take the server's value
            // If both us and the server specified a frame_max, pick the lowest value.
            if self.configuration.frame_max() == 0 || frame_max < self.configuration.frame_max() {
                self.configuration.set_frame_max(frame_max);
            }
        }
        if self.configuration.frame_max() == 0 {
            self.configuration.set_frame_max(FrameSize::MAX);
        }
    }

    fn connection_process_error(
        &self,
        state: ConnectionState,
        step: Option<ConnectionStep>,
        resolver: Option<HandshakeResolver>,
    ) -> Result<()> {
        error!(
            ?state,
            step = step.as_ref().map(ConnectionStep::name),
            "connection process error: invalid state"
        );
        let error = Error::from(ErrorKind::InvalidConnectionState(state))
            .with_remote_close(self.connection_status.remote_close());
        self.internal_rpc.set_connection_error(error.clone());
        if let Some((resolver, _)) = step.map(ConnectionStep::into_connection_resolver) {
            resolver.reject(error.clone());
        }
        if let Some(resolver) = resolver {
            resolver.reject(error.clone());
        }
        Err(error)
    }

    fn on_connection_start_received(
        &self,
        method: protocol::connection::Start,
        step: ConnectionStep,
    ) -> Result<()> {
        trace!("Server sent connection::Start");

        let state = self.connection_status.state();
        if state != ConnectionState::Connecting {
            return self.connection_process_error(state, Some(step), None);
        }

        match step {
            ConnectionStep::ProtocolHeader(resolver, mut connection) => {
                let offered = matches!(
                    method.server_properties.inner().get(&ShortString::from("capabilities")),
                    Some(AMQPValue::FieldTable(capabilities))
                        if matches!(capabilities.inner().get(&ShortString::from("accept_consumer_cancel_ok")), Some(AMQPValue::Boolean(true)))
                );
                self.connection_status
                    .set_accept_consumer_cancel_ok(offered);
                let configuration = connection.configuration_mut();
                let auth_provider = configuration.auth_provider.clone();
                let mechanism = auth_provider.mechanism();
                let locale = configuration.amqp_locale.clone();

                // Connection.Start separates tokens with SP. Do not invent
                // boundaries by decoding the offer or splitting on whitespace.
                let offers = |list: &LongString, selected: &ShortString| {
                    list.as_bytes()
                        .split(|&byte| byte == b' ')
                        .any(|token| !token.is_empty() && token == selected.as_bytes())
                };
                let unoffered = if !offers(&method.mechanisms, &mechanism) {
                    Some(ErrorKind::UnsupportedMechanism {
                        mechanism: mechanism.clone(),
                        offered: Arc::new(method),
                    })
                } else if !offers(&method.locales, &locale) {
                    Some(ErrorKind::UnsupportedLocale {
                        locale: locale.clone(),
                        offered: Arc::new(method),
                    })
                } else {
                    None
                };

                if !configuration.amqp_client_properties.contains_key("product")
                    || !configuration.amqp_client_properties.contains_key("version")
                {
                    configuration.amqp_client_properties.insert(
                        "product".into(),
                        AMQPValue::LongString(env!("CARGO_PKG_NAME").into()),
                    );
                    configuration.amqp_client_properties.insert(
                        "version".into(),
                        AMQPValue::LongString(env!("CARGO_PKG_VERSION").into()),
                    );
                }

                configuration
                    .amqp_client_properties
                    .insert("platform".into(), AMQPValue::LongString("rust".into()));

                let mut capabilities = FieldTable::default();
                capabilities.insert("publisher_confirms".into(), true.into());
                capabilities.insert("exchange_exchange_bindings".into(), true.into());
                capabilities.insert("basic.nack".into(), true.into());
                capabilities.insert("consumer_cancel_notify".into(), true.into());
                capabilities.insert("connection.blocked".into(), true.into());
                capabilities.insert("consumer_priorities".into(), true.into());
                capabilities.insert("authentication_failure_close".into(), true.into());
                capabilities.insert("per_consumer_qos".into(), true.into());
                capabilities.insert("direct_reply_to".into(), true.into());

                configuration
                    .amqp_client_properties
                    .insert("capabilities".into(), AMQPValue::FieldTable(capabilities));

                let channel = self.clone();
                let client_properties = configuration.amqp_client_properties.clone();
                let guard = AuthenticationGuard {
                    resolver: Some(resolver.clone()),
                    status: self.connection_status.clone(),
                };
                self.internal_rpc.spawn(async move {
                    if let Some(unoffered) = unoffered {
                        return guard.finish(Err(unoffered.into()));
                    }
                    let auth_starter = match auth_provider.auth_starter_async().await {
                        Ok(response) => response,
                        Err(message) => {
                            return guard.finish(Err(ErrorKind::AuthProviderError(message).into()));
                        }
                    };
                    let result = channel
                        .connection_start_ok(
                            client_properties,
                            mechanism,
                            auth_starter,
                            locale,
                            resolver,
                            connection,
                            auth_provider,
                        )
                        .await;
                    guard.finish(result)
                });
                Ok(())
            }
            step => self.connection_process_error(state, Some(step), None),
        }
    }

    fn on_connection_secure_received(
        &self,
        method: protocol::connection::Secure,
        step: ConnectionStep,
    ) -> Result<()> {
        trace!("Server sent connection::Secure");

        let state = self.connection_status.state();
        if state != ConnectionState::Connecting {
            return self.connection_process_error(state, Some(step), None);
        }

        match step {
            ConnectionStep::StartOk(resolver, connection, auth_provider)
            | ConnectionStep::SecureOk(resolver, connection, auth_provider) => {
                let channel = self.clone();
                let guard = AuthenticationGuard {
                    resolver: Some(resolver.clone()),
                    status: self.connection_status.clone(),
                };
                self.internal_rpc.spawn(async move {
                    let response = match auth_provider.continue_auth_async(method.challenge).await {
                        Ok(response) => response,
                        Err(message) => {
                            return guard.finish(Err(ErrorKind::AuthProviderError(message).into()));
                        }
                    };
                    let result = channel
                        .connection_secure_ok(response, resolver, connection, auth_provider)
                        .await;
                    guard.finish(result)
                });
                Ok(())
            }
            step => self.connection_process_error(state, Some(step), None),
        }
    }

    fn on_connection_tune_received(
        &self,
        method: protocol::connection::Tune,
        step: ConnectionStep,
    ) -> Result<()> {
        trace!("Server sent Connection::Tune");

        let state = self.connection_status.state();
        if state != ConnectionState::Connecting {
            return self.connection_process_error(state, Some(step), None);
        }

        match step {
            ConnectionStep::StartOk(resolver, connection, auth_provider)
            | ConnectionStep::SecureOk(resolver, connection, auth_provider) => {
                if (1..crate::configuration::FRAME_MIN_0_9_1).contains(&method.frame_max) {
                    let error = Error::invalid_tune(method);
                    resolver.reject(error.clone());
                    return Err(error);
                }
                self.tune_connection_configuration(
                    method.channel_max,
                    method.frame_max,
                    method.heartbeat,
                );

                let channel = self.clone();
                let configuration = self.configuration.clone();
                let vhost = self.connection_status.vhost();
                let guard = AuthenticationGuard {
                    resolver: Some(resolver.clone()),
                    status: self.connection_status.clone(),
                };
                self.internal_rpc.spawn(async move {
                    let result = async {
                        auth_provider
                            .finish_auth_async()
                            .await
                            .map_err(|reason| Error::from(ErrorKind::AuthProviderError(reason)))?;
                        channel
                            .connection_tune_ok(
                                configuration.channel_max(),
                                configuration.frame_max(),
                                configuration.heartbeat(),
                            )
                            .await?;
                        channel
                            .connection_open(vhost, Box::new(connection), resolver)
                            .await
                    }
                    .await;
                    guard.finish(result)
                });
                Ok(())
            }
            step => self.connection_process_error(state, Some(step), None),
        }
    }

    #[allow(clippy::boxed_local)]
    fn on_connection_open_ok_received(
        &self,
        _: protocol::connection::OpenOk,
        connection: Box<Connection>,
        resolver: HandshakeResolver,
    ) -> Result<()> {
        let state = self.connection_status.state();
        if state != ConnectionState::Connecting {
            return self.connection_process_error(state, None, Some(resolver));
        }

        self.connection_status.set_state(ConnectionState::Connected);
        resolver.resolve(*connection);
        self.events_sender.connected();
        Ok(())
    }

    fn on_connection_close_received(
        &self,
        method: protocol::connection::Close,
        close: Arc<ReceivedClose>,
    ) -> Result<()> {
        let error: Error = AMQPError::try_from(method.clone())
            .map(|error| {
                error!(
                    channel=%self.id,
                    ?error,
                    "Connection closed",
                );
                ErrorKind::ProtocolError(error).into()
            })
            .unwrap_or_else(|error| {
                error!(%error);
                info!(channel=%self.id, "Connection closed");
                ErrorKind::InvalidConnectionState(ConnectionState::Closed).into()
            });
        // Dispatch holds the shutdown guard and found no end selected: the
        // accepted Close is this connection's end.
        let error = self
            .connection_status
            .select_end(error.with_remote_close(Some(close)));
        let handshake = self.connection_status.defer_handshake_close(error.clone());
        if self.recovery_config.can_recover(&error) {
            self.internal_rpc.init_connection_recovery(error.clone());
        } else {
            self.internal_rpc.init_connection_shutdown(error.clone());
        }
        self.internal_rpc.send_connection_close_ok(error, handshake);
        Ok(())
    }

    fn on_connection_blocked_received(&self, method: protocol::connection::Blocked) -> Result<()> {
        self.connection_status.block();
        self.events_sender.connection_blocked(method.reason);
        Ok(())
    }

    fn on_connection_unblocked_received(
        &self,
        _method: protocol::connection::Unblocked,
    ) -> Result<()> {
        self.connection_status.unblock();
        self.events_sender.connection_unblocked();
        self.wake();
        Ok(())
    }

    fn on_connection_close_ok_received(&self) -> Result<()> {
        self.internal_rpc.set_connection_closed(
            Error::from(ErrorKind::InvalidConnectionState(ConnectionState::Closed))
                .with_remote_close(self.connection_status.remote_close()),
        );
        Ok(())
    }

    fn on_channel_open_ok_received(
        &self,
        _method: protocol::channel::OpenOk,
        resolver: PromiseResolver<Channel>,
        channel: Channel,
    ) -> Result<()> {
        if !self.status.confirm() {
            self.finalize_connection();
        }
        resolver.resolve(channel);
        Ok(())
    }

    fn on_channel_flow_received(&self, method: protocol::channel::Flow) -> Result<()> {
        // A crossing Flow cannot restore a pause after Close retires it.
        if !self.status.set_send_flow(method.active, || {
            self.frames.set_flow(self.id, method.active)
        }) {
            return Ok(());
        }
        self.internal_rpc.spawn_peer_reply(|| {
            self.channel_flow_ok_completion(ChannelFlowOkOptions {
                active: method.active,
            })
        });
        self.events_sender.send_flow(self.key(), method.active);
        self.wake();
        Ok(())
    }

    fn on_channel_flow_ok_received(
        &self,
        method: protocol::channel::FlowOk,
        resolver: PromiseResolver<Boolean>,
    ) -> Result<()> {
        // Nothing to do here, the server just confirmed that we paused/resumed the receiving flow
        resolver.resolve(method.active);
        Ok(())
    }

    fn on_channel_close_received(
        &self,
        method: protocol::channel::Close,
        close: Arc<ReceivedClose>,
    ) -> Result<()> {
        let error = AMQPError::try_from(method.clone()).map(|error| {
                error!(
                    channel=%self.id, ?error,
                    "Channel closed"
                );
                Error::from(ErrorKind::ProtocolError(error))
            }).map_err(|error| info!(channel=%self.id, code_to_error=%error, "Channel closed with a non-error code")).ok()
            .map(|error| error.with_remote_close(Some(close)));
        self.start_channel_close(error.clone());
        self.internal_rpc
            .spawn_peer_reply(|| self.channel_close_ok_completion(error));
        Ok(())
    }

    fn on_channel_close_ok_received(&self) -> Result<()> {
        self.set_closed(
            Error::from(ErrorKind::InvalidChannelState(
                ChannelState::Closed,
                "channel.close-ok received",
            ))
            .with_remote_close(self.status.remote_close()),
        );
        Ok(())
    }

    fn on_exchange_bind_ok_received(
        &self,
        destination: ShortString,
        source: ShortString,
        routing_key: ShortString,
        arguments: FieldTable,
    ) -> Result<()> {
        self.local_registry
            .register_exchange_binding(destination, source, routing_key, arguments);
        Ok(())
    }

    fn on_exchange_unbind_ok_received(
        &self,
        destination: ShortString,
        source: ShortString,
        routing_key: ShortString,
        arguments: FieldTable,
    ) -> Result<()> {
        self.local_registry.deregister_exchange_binding(
            &destination,
            source.as_str(),
            routing_key.as_str(),
            &arguments,
        );
        Ok(())
    }

    fn on_exchange_declare_ok_received(
        &self,
        resolver: PromiseResolver<()>,
        exchange: ShortString,
        kind: ExchangeKind,
        options: ExchangeDeclareOptions,
        arguments: FieldTable,
    ) -> Result<()> {
        self.local_registry
            .register_exchange(exchange, kind, options, arguments);
        resolver.resolve(());
        Ok(())
    }

    fn on_exchange_delete_ok_received(&self, exchange: ShortString) -> Result<()> {
        self.local_registry.deregister_exchange(&exchange);
        Ok(())
    }

    fn on_queue_delete_ok_received(
        &self,
        method: protocol::queue::DeleteOk,
        resolver: PromiseResolver<MessageCount>,
        queue: ShortString,
    ) -> Result<()> {
        self.local_registry.deregister_queue(&queue);
        resolver.resolve(method.message_count);
        Ok(())
    }

    fn on_queue_purge_ok_received(
        &self,
        method: protocol::queue::PurgeOk,
        resolver: PromiseResolver<MessageCount>,
    ) -> Result<()> {
        resolver.resolve(method.message_count);
        Ok(())
    }

    fn on_queue_declare_ok_received(
        &self,
        method: protocol::queue::DeclareOk,
        resolver: PromiseResolver<Queue>,
        options: QueueDeclareOptions,
        arguments: FieldTable,
    ) -> Result<()> {
        self.local_registry
            .register_queue(method.queue.clone(), options, arguments);
        resolver.resolve(Queue::new(
            method.queue,
            method.message_count,
            method.consumer_count,
        ));
        Ok(())
    }

    fn on_queue_bind_ok_received(
        &self,
        queue: ShortString,
        exchange: ShortString,
        routing_key: ShortString,
        arguments: FieldTable,
    ) -> Result<()> {
        self.local_registry
            .register_queue_binding(queue, exchange, routing_key, arguments);
        Ok(())
    }

    fn on_queue_unbind_ok_received(
        &self,
        queue: ShortString,
        exchange: ShortString,
        routing_key: ShortString,
        arguments: FieldTable,
    ) -> Result<()> {
        self.local_registry.deregister_queue_binding(
            &queue,
            exchange.as_str(),
            routing_key.as_str(),
            &arguments,
        );
        Ok(())
    }

    fn on_basic_get_ok_received(
        &self,
        method: protocol::basic::GetOk,
        resolver: PromiseResolver<Option<BasicGetMessage>>,
    ) -> Result<()> {
        let class_id = method.get_amqp_class_id();
        let killswitch = self.status.set_will_receive(class_id, DeliveryCause::Get);
        let mut message = BasicGetMessage::new(
            self.id,
            method.delivery_tag,
            method.exchange,
            method.routing_key,
            method.redelivered,
            method.message_count,
            self.internal_rpc.clone(),
            killswitch,
        );
        message.delivery.generation = self.status.generation();
        self.basic_get_delivery
            .start_new_delivery(message, resolver);
        Ok(())
    }

    fn on_basic_get_empty_received(&self, method: protocol::basic::GetEmpty) -> Result<()> {
        match self
            .frames
            .find_expected_reply(self.id, |reply| matches!(&reply.0, Reply::BasicGetOk(..)))
        {
            Some(Reply::BasicGetOk(resolver, ..)) => {
                resolver.resolve(None);
                Ok(())
            }
            _ => self.handle_invalid_contents(
                format!("unexpected basic get empty received on channel {}", self.id),
                method.get_amqp_class_id(),
                method.get_amqp_method_id(),
            ),
        }
    }

    fn on_basic_consume_ok_received(
        &self,
        method: protocol::basic::ConsumeOk,
        resolver: PromiseResolver<Consumer>,
        channel_closer: Option<Arc<ChannelCloser>>,
        queue: ShortString,
        options: BasicConsumeOptions,
        arguments: FieldTable,
        original: Option<Consumer>,
        (slot, retirement, requested): (
            crate::limits::ConsumerSlot,
            crate::consumer::Retirement,
            ShortString,
        ),
    ) -> Result<()> {
        let registered = if requested.as_str().is_empty() || requested == method.consumer_tag {
            self.consumers.register(
                method.consumer_tag.clone(),
                original,
                || {
                    Consumer::new(
                        method.consumer_tag.clone(),
                        self.internal_rpc.clone(),
                        channel_closer,
                        queue,
                        options,
                        arguments,
                    )
                },
                Some(slot),
                retirement,
            )
        } else {
            None
        };
        let Some(consumer) = registered else {
            let error = Error::unexpected_method("unexpected basic.consume-ok tag");
            resolver.reject(error.clone());
            return self.reject_frame_error(
                0,
                error,
                method.get_amqp_class_id(),
                method.get_amqp_method_id(),
            );
        };
        resolver.resolve(consumer);
        Ok(())
    }

    fn on_basic_deliver_received(&self, method: protocol::basic::Deliver) -> Result<()> {
        let class_id = method.get_amqp_class_id();
        let consumer = self.consumers.get(&method.consumer_tag);
        let killswitch = self.status.set_will_receive(
            class_id,
            DeliveryCause::Consume(consumer.clone().map(Box::new)),
        );
        if let Some(consumer) = consumer {
            let mut delivery = Delivery::new(
                self.id,
                method.delivery_tag,
                method.exchange,
                method.routing_key,
                method.redelivered,
                Some(self.internal_rpc.clone()),
                Some(consumer.error()),
                killswitch,
            );
            delivery.generation = self.status.generation();
            consumer.start_new_delivery(delivery);
        }
        Ok(())
    }

    fn on_basic_cancel_received(&self, method: protocol::basic::Cancel) -> Result<()> {
        if !method.nowait || self.connection_status.accept_consumer_cancel_ok() {
            // Reserve a bounded reply and queue the frame before waking anyone
            // who can immediately reuse the retired tag. Only its write waits.
            self.internal_rpc
                .spawn_peer_reply(|| self.basic_cancel_ok_completion(method.consumer_tag.clone()));
        }
        self.consumers.deregister(&method.consumer_tag);
        Ok(())
    }

    fn on_basic_cancel_ok_received(
        &self,
        method: protocol::basic::CancelOk,
        requested_tag: ShortString,
        target: Option<Consumer>,
    ) -> Result<()> {
        if method.consumer_tag != requested_tag {
            return self.handle_invalid_contents(
                format!(
                    "basic.cancel-ok named a different consumer on channel {}",
                    self.id
                ),
                method.get_amqp_class_id(),
                method.get_amqp_method_id(),
            );
        }
        self.consumers
            .finish_cancel(&requested_tag, target.as_ref());
        Ok(())
    }

    fn on_basic_ack_received(&self, method: protocol::basic::Ack) -> Result<()> {
        if self.status.confirm() {
            if method.multiple {
                if method.delivery_tag > 0 {
                    self.acknowledgements
                        .ack_all_before(method.delivery_tag)
                        .or_else(|err| {
                            self.acknowledgement_error(
                                err,
                                method.get_amqp_class_id(),
                                method.get_amqp_method_id(),
                            )
                        })?;
                } else {
                    self.acknowledgements.ack_all_pending();
                }
            } else {
                self.acknowledgements
                    .ack(method.delivery_tag)
                    .or_else(|err| {
                        self.acknowledgement_error(
                            err,
                            method.get_amqp_class_id(),
                            method.get_amqp_method_id(),
                        )
                    })?;
            }
        }
        Ok(())
    }

    fn on_basic_nack_received(&self, method: protocol::basic::Nack) -> Result<()> {
        if self.status.confirm() {
            if method.multiple {
                if method.delivery_tag > 0 {
                    self.acknowledgements
                        .nack_all_before(method.delivery_tag)
                        .or_else(|err| {
                            self.acknowledgement_error(
                                err,
                                method.get_amqp_class_id(),
                                method.get_amqp_method_id(),
                            )
                        })?;
                } else {
                    self.acknowledgements.nack_all_pending();
                }
            } else {
                self.acknowledgements
                    .nack(method.delivery_tag)
                    .or_else(|err| {
                        self.acknowledgement_error(
                            err,
                            method.get_amqp_class_id(),
                            method.get_amqp_method_id(),
                        )
                    })?;
            }
        }
        Ok(())
    }

    fn on_basic_return_received(&self, method: protocol::basic::Return) -> Result<()> {
        let class_id = method.get_amqp_class_id();
        if self.status.confirm() && (!self.return_pending() || self.returned_messages.has_return())
        {
            return self.reject_frame_error(
                0,
                Error::unexpected_method("unexpected basic.return"),
                class_id,
                method.get_amqp_method_id(),
            );
        }
        let killswitch = self
            .status
            .set_will_receive(class_id, DeliveryCause::Return);
        self.returned_messages
            .start_new_delivery(BasicReturnMessage::new(
                method.exchange,
                method.routing_key,
                method.reply_code,
                method.reply_text,
                killswitch,
            ));
        Ok(())
    }

    fn on_basic_qos_ok_received(&self, prefetch_count: ShortUInt, global: Boolean) -> Result<()> {
        self.status.set_qos(prefetch_count, global);
        Ok(())
    }

    fn on_basic_recover_ok_received(&self) -> Result<()> {
        self.consumers.drop_prefetched_messages();
        Ok(())
    }

    fn on_confirm_select_ok_received(&self) -> Result<()> {
        self.status.set_confirm();
        Ok(())
    }

    fn on_access_request_ok_received(&self, _: protocol::access::RequestOk) -> Result<()> {
        Ok(())
    }
}

#[cfg(feature = "codegen")]
include!(concat!(env!("OUT_DIR"), "/channel.rs"));
#[cfg(not(feature = "codegen"))]
include!("generated/channel.rs");

// A handshake waiter must also finish when its asynchronous authentication
// future is canceled before the next connection step is installed.
struct AuthenticationGuard {
    resolver: Option<HandshakeResolver>,
    status: ConnectionStatus,
}
impl AuthenticationGuard {
    fn finish(mut self, result: Result<()>) -> Result<()> {
        let result = result.map_err(|error| error.with_remote_close(self.status.remote_close()));
        match self.resolver.take() {
            Some(resolver) => resolver.finish_auth(result),
            None => result,
        }
    }
}
impl Drop for AuthenticationGuard {
    fn drop(&mut self) {
        if let Some(resolver) = self.resolver.take() {
            let error = Error::from(std::io::Error::from(std::io::ErrorKind::ConnectionAborted))
                .with_remote_close(self.status.remote_close());
            resolver.reject(error);
        }
    }
}

/// The Close reply a rejected frame requests: a protocol violation names
/// its own, and a known frame type above the frame ceiling is refused with
/// 501 from its prefix.
pub(crate) fn rejection_reply(error: &Error) -> Option<AMQPError> {
    match error.kind() {
        ErrorKind::ProtocolViolation(error) => Some(error.clone()),
        ErrorKind::FrameTooLarge { observed, .. } => Some(AMQPError::new(
            AMQPHardError::FRAMEERROR.into(),
            format!("frame too large: {observed} bytes").into(),
        )),
        _ => None,
    }
}

#[cfg(all(test, feature = "tokio"))]
mod topology_collection_tests;

#[cfg(all(test, feature = "tokio"))]
mod completion_tests;

#[cfg(all(test, feature = "tokio"))]
mod partial_get_tests {
    use super::*;
    use crate::{
        ConnectionProperties, configuration::Configuration, events::Events, heartbeat::Heartbeat,
        internal_rpc::InternalRPC, secret_update::SecretUpdate, socket_state::SocketState,
    };

    fn channel() -> (Channel, InternalRPC<crate::runtime::DefaultRuntimeKit>) {
        let runtime = crate::runtime::default_runtime().unwrap();
        let configuration = Configuration::new(
            &"amqp://localhost/%2f".parse().unwrap(),
            ConnectionProperties::default().enable_auto_recover(),
        );
        let connection_status = ConnectionStatus::default();
        let socket = SocketState::default();
        let frames = Frames::default();
        let rpc = InternalRPC::new(
            runtime.clone(),
            Heartbeat::new(connection_status.clone(), runtime.clone()),
            SecretUpdate::new(
                connection_status.clone(),
                runtime,
                configuration.auth_provider.clone(),
            ),
            frames.clone(),
            socket.handle(),
            connection_status.clone(),
        );
        let recovery = configuration.recovery_config();
        let channel = Channel::new(
            1,
            configuration.negotiated_config,
            connection_status,
            socket.handle(),
            rpc.handle(),
            frames,
            None,
            recovery,
            Events::new().sender(),
            None,
            None,
        );
        channel.set_state(ChannelState::Connected);
        (channel, rpc)
    }

    fn partial(channel: &Channel) -> (Promise<Option<BasicGetMessage>>, crate::limits::Budget) {
        let (promise, resolver) = Promise::new("partial basic.get");
        channel
            .on_basic_get_ok_received(
                protocol::basic::GetOk {
                    delivery_tag: 1,
                    redelivered: false,
                    exchange: "".into(),
                    routing_key: "".into(),
                    message_count: 0,
                },
                resolver,
            )
            .unwrap();
        let budget = crate::limits::Budget::new(crate::ReceiveLimits {
            message_bytes: 4,
            retained_bytes: 4,
            retained_messages: 1,
        });
        channel.basic_get_delivery.handle_content_header_frame(
            4,
            BasicProperties::default(),
            Some(budget.reserve(4).unwrap()),
        );
        channel.basic_get_delivery.handle_body_frame(2, vec![1, 2]);
        assert!(promise.try_wait().is_none());
        assert!(budget.reserve(4).is_err());
        (promise, budget)
    }

    #[test]
    fn partial_get_ends_on_every_channel_terminal_path() {
        for path in [
            "closing",
            "closing_error",
            "closed",
            "error",
            "recovery",
            "reset",
        ] {
            let (channel, _rpc) = channel();
            let (promise, budget) = partial(&channel);
            let cause = ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into();
            match path {
                "closing" => channel.set_closing(None),
                "closing_error" => channel.set_closing(Some(cause)),
                "closed" => channel.set_closed(cause),
                "error" => channel.set_connection_error(cause),
                "recovery" => {
                    channel.init_recovery(cause);
                }
                "reset" => {
                    channel.status.set_reconnecting(cause, channel.topology());
                    channel.update_recovery();
                }
                _ => unreachable!(),
            }
            let result = promise
                .try_wait()
                .unwrap_or_else(|| panic!("{path} left basic.get pending"));
            let error = result.unwrap_err();
            if path == "closing" {
                assert!(matches!(
                    error.kind(),
                    ErrorKind::InvalidChannelState(ChannelState::Closing, _)
                ));
            } else {
                assert!(
                    matches!(error.kind(), ErrorKind::MissingHeartbeatError(_)),
                    "{path} lost the known cause: {error:?}"
                );
            }
            assert!(
                budget.reserve(4).is_ok(),
                "{path} retained the partial body"
            );
            channel.set_closed(ErrorKind::StaleGeneration.into());
            assert!(promise.try_wait().is_none(), "{path} completed twice");
        }
    }

    #[test]
    fn a_completed_get_survives_channel_failure() {
        let (channel, _rpc) = channel();
        let (promise, budget) = partial(&channel);
        channel.basic_get_delivery.handle_body_frame(0, vec![3, 4]);
        channel.set_connection_error(
            ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into(),
        );
        let message = promise.try_wait().unwrap().unwrap().unwrap();
        assert_eq!(message.data, [1, 2, 3, 4]);
        assert!(budget.reserve(4).is_err());
        drop(message);
        assert!(budget.reserve(4).is_ok());
    }

    #[test]
    fn partial_get_cancellation_releases_once_and_preserves_its_first_cause() {
        let (channel, _rpc) = channel();
        let (promise, budget) = partial(&channel);
        channel
            .basic_get_delivery
            .cancel(ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into());
        channel
            .basic_get_delivery
            .cancel(ErrorKind::StaleGeneration.into());
        assert!(budget.reserve(4).is_ok());
        assert!(
            matches!(promise.try_wait(), Some(Err(error)) if matches!(error.kind(), ErrorKind::MissingHeartbeatError(_)))
        );
        assert!(promise.try_wait().is_none());
    }
}

#[cfg(all(test, feature = "tokio"))]
mod authentication_step_tests {
    use super::*;
    use crate::{
        ConnectionProperties, configuration::Configuration, events::Events, heartbeat::Heartbeat,
        internal_rpc::InternalRPC, secret_update::SecretUpdate, socket_state::SocketState,
    };

    fn channel() -> (Channel, InternalRPC<crate::runtime::DefaultRuntimeKit>) {
        let runtime = crate::runtime::default_runtime().unwrap();
        let configuration = Configuration::new(
            &"amqp://localhost/%2f".parse().unwrap(),
            ConnectionProperties::default().enable_auto_recover(),
        );
        let connection_status = ConnectionStatus::default();
        let socket = SocketState::default();
        let frames = Frames::default();
        let rpc = InternalRPC::new(
            runtime.clone(),
            Heartbeat::new(connection_status.clone(), runtime.clone()),
            SecretUpdate::new(
                connection_status.clone(),
                runtime,
                configuration.auth_provider.clone(),
            ),
            frames.clone(),
            socket.handle(),
            connection_status.clone(),
        );
        let recovery = configuration.recovery_config();
        let channel = Channel::new(
            1,
            configuration.negotiated_config,
            connection_status,
            socket.handle(),
            rpc.handle(),
            frames,
            None,
            recovery,
            Events::new().sender(),
            None,
            None,
        );
        channel.set_state(ChannelState::Connected);
        (channel, rpc)
    }

    #[test]
    fn authentication_step_waiters_finish_when_their_frames_are_written() {
        use std::{
            future::Future,
            pin::Pin,
            task::{Context, Poll, Waker},
        };
        for secure in [false, true] {
            let (channel, _rpc) = channel();
            let uri = "amqp://localhost/%2f".parse().unwrap();
            let configuration = Configuration::new(&uri, ConnectionProperties::default());
            let auth = configuration.auth_provider.clone();
            let connection = Connection::for_reconnect(
                configuration,
                channel.connection_status.clone(),
                channel.internal_rpc.clone(),
                Events::new(),
            );
            let (overall, resolver) = HandshakeResolver::new();
            let mut future: Pin<Box<dyn Future<Output = Result<()>>>> = if secure {
                Box::pin(channel.connection_secure_ok(
                    "response".into(),
                    resolver,
                    connection,
                    auth,
                ))
            } else {
                Box::pin(channel.connection_start_ok(
                    FieldTable::default(),
                    "PLAIN".into(),
                    "response".into(),
                    "en_US".into(),
                    resolver,
                    connection,
                    auth,
                ))
            };
            let mut cx = Context::from_waker(Waker::noop());
            assert!(future.as_mut().poll(&mut cx).is_pending());
            let frame = channel.frames.pop().unwrap();
            frame.into_serialized_frame(1).1.resolve();
            assert!(
                matches!(future.as_mut().poll(&mut cx), Poll::Ready(Ok(()))),
                "authentication step stayed pending after its frame was written"
            );
            assert!(
                overall.try_wait().is_none(),
                "writing a step completed the whole handshake"
            );
            let step = channel.frames.find_connection_step(channel.id).unwrap();
            let (resolver, _) = step.into_connection_resolver();
            resolver
                .reject(ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into());
            assert!(
                matches!(overall.try_wait(), Some(Err(error)) if matches!(error.kind(), ErrorKind::MissingHeartbeatError(_)))
            );
        }
    }
}
