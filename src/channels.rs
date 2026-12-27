use crate::error::ReceivedClose;
use crate::{
    BasicProperties, Channel, ChannelState, Configuration, Connection, ConnectionState,
    ConnectionStatus, Error, ErrorKind, RemoteClose, Result,
    configuration::{NegotiatedConfig, RecoveryConfig},
    connection_closer::ConnectionCloser,
    events::{Events, EventsSender},
    frames::Frames,
    id_sequence::IdSequence,
    internal_rpc::InternalRPCHandle,
    killswitch::KillSwitch,
    protocol::{AMQPClass, AMQPError, AMQPHardError, channel, connection},
    socket_state::SocketStateHandle,
    types::{ChannelId, Identifier, PayloadSize},
};
use amq_protocol::frame::{AMQPFrame, ProtocolVersion};
use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard},
};
use tracing::{debug, error, trace};

#[derive(Clone)]
pub(crate) struct Channels {
    inner: Arc<RwLock<Inner>>,
    channel0: Channel,
    configuration: Configuration,
    connection_status: ConnectionStatus,
    internal_rpc: InternalRPCHandle,
    frames: Frames,
    connection_killswitch: KillSwitch,
    events: Events,
}

impl Channels {
    pub(crate) fn new(
        configuration: Configuration,
        connection_status: ConnectionStatus,
        waker: SocketStateHandle,
        internal_rpc: InternalRPCHandle,
        frames: Frames,
        events: Events,
    ) -> Self {
        let mut inner = Inner::new(
            configuration.negotiated_config.clone(),
            configuration.recovery_config(),
            waker,
            configuration.connection_close_observer(),
        );
        let channel0 = inner.create_channel(
            0,
            connection_status.clone(),
            internal_rpc.clone(),
            frames.clone(),
            events.sender(),
            None,
            None,
        );
        channel0.set_state(ChannelState::Connected);

        Self {
            inner: Arc::new(RwLock::new(inner)),
            channel0,
            configuration,
            connection_status,
            internal_rpc,
            frames,
            connection_killswitch: KillSwitch::default(),
            events,
        }
    }

    pub(crate) fn create(
        &self,
        connection_closer: Arc<ConnectionCloser>,
        observer: Option<Arc<dyn crate::RemoteCloseObserver>>,
    ) -> Result<Channel> {
        self.write().create(
            self.connection_status.clone(),
            self.internal_rpc.clone(),
            self.frames.clone(),
            self.events.sender(),
            connection_closer,
            observer,
        )
    }

    pub(crate) fn channel0(&self) -> Channel {
        self.channel0.clone()
    }

    pub(crate) fn status(&self) -> &ConnectionStatus {
        &self.connection_status
    }

    pub(crate) fn can_recover(&self, error: &Error) -> bool {
        !self.connection_status.closing()
            && !self.connection_status.closed()
            && !self.connection_status.errored()
            && self.configuration.recovery_config().can_recover(error)
    }

    /// The error a recovering channel fails its pending operations with.
    pub(crate) fn recovery_cause(&self, id: ChannelId) -> Option<Error> {
        self.get(id)?
            .status()
            .update_recovery_context(|ctx| ctx.cause())
    }

    pub(crate) fn get(&self, id: ChannelId) -> Option<Channel> {
        if id == 0 {
            Some(self.channel0())
        } else {
            self.read().channels.get(&id).cloned()
        }
    }

    pub(crate) fn invalid_channel_error(&self, id: ChannelId) -> Error {
        Error::from(ErrorKind::InvalidChannel(id)).with_remote_close(
            self.frames
                .channel_poison(id)
                .and_then(|error| error.remote_close_shared())
                .or_else(|| self.connection_status.remote_close()),
        )
    }

    pub(crate) fn remove(&self, id: ChannelId, error: Error) -> Result<()> {
        let close = error.remote_close_shared();
        self.frames.clear_expected_replies(id, error);

        if id == 0 {
            return Ok(());
        }

        if self.write().channels.remove(&id).is_some() {
            Ok(())
        } else {
            Err(Error::from(ErrorKind::InvalidChannel(id))
                .with_remote_close(close)
                .with_remote_close(self.invalid_channel_error(id).remote_close_shared()))
        }
    }

    pub(crate) fn connection_killswitch(&self) -> KillSwitch {
        self.connection_killswitch.clone()
    }

    pub(crate) fn receive_method(&self, id: ChannelId, method: AMQPClass) -> Result<()> {
        let wrong_channel = method.is_channel0_only() != (id == 0);
        if !wrong_channel && let Some(channel) = self.get(id) {
            return channel.receive_method(method);
        }
        let class_id = method.get_amqp_class_id();
        let method_id = method.get_amqp_method_id();
        // Routing can reject a Close before a generated receiver is reached.
        let active = match &method {
            AMQPClass::Channel(channel::AMQPMethod::Flow(flow)) => Some(flow.active),
            AMQPClass::Channel(channel::AMQPMethod::FlowOk(flow)) => Some(flow.active),
            _ => None,
        };
        let route = crate::RejectedFrame::Method {
            channel: id,
            class_id,
            method_id,
            active,
        };
        let close = match method {
            AMQPClass::Connection(connection::AMQPMethod::Close(close)) => {
                Some(RemoteClose::Connection(close))
            }
            AMQPClass::Channel(channel::AMQPMethod::Close(close)) => {
                Some(RemoteClose::Channel(close))
            }
            _ => None,
        };
        let close = close.map(|close| {
            let close = self.connection_status.remote_close().unwrap_or_else(|| {
                let context = if wrong_channel {
                    self.configuration
                        .connection_close_observer()
                        .and_then(|observer| observer.rejected_route(&close, &route))
                } else {
                    None
                };
                Arc::new(ReceivedClose::new(close, context))
            });
            self.connection_status.set_remote_close(close)
        });
        if wrong_channel {
            let kind = if id == 0 {
                AMQPHardError::CHANNELERROR
            } else {
                AMQPHardError::COMMANDINVALID
            };
            let error = AMQPError::new(
                kind.into(),
                if id == 0 {
                    "channel method received on channel 0".into()
                } else {
                    format!("connection frame received on channel {id}").into()
                },
            );
            return self.channel0.reject_frame_error(
                0,
                Error::from(ErrorKind::ProtocolViolation(error))
                    .with_remote_close(close)
                    .with_rejected_frame(route),
                class_id,
                method_id,
            );
        }
        Err(match close {
            Some(close) => {
                Error::from(ErrorKind::InvalidChannel(id)).with_remote_close(Some(close))
            }
            None => self.invalid_channel_error(id),
        })
    }

    pub(crate) fn handle_content_header_frame(
        &self,
        id: ChannelId,
        class_id: Identifier,
        size: PayloadSize,
        properties: BasicProperties,
    ) -> Result<()> {
        self.get(id)
            .map(|channel| channel.handle_content_header_frame(class_id, size, properties))
            .unwrap_or_else(|| Err(self.invalid_channel_error(id)))
    }

    pub(crate) fn handle_body_frame(&self, id: ChannelId, payload: Vec<u8>) -> Result<()> {
        self.get(id)
            .map(|channel| channel.handle_body_frame(payload))
            .unwrap_or_else(|| Err(self.invalid_channel_error(id)))
    }

    pub(crate) fn set_connection_closing(&self) {
        let _shutdown = self.connection_status.shutdown_guard();
        if let Some(error) = self.connection_status.rejection() {
            self.apply_connection_error(error, true);
            return;
        }
        self.connection_status.set_state(ConnectionState::Closing);
        for channel in self.read().channels.values() {
            channel.set_closing(None);
        }
    }

    // Stop new operations without settling existing waiters before the
    // rejection's close write. set_closing would cancel a partial basic.get.
    pub(crate) fn begin_frame_rejection(&self) {
        let _shutdown = self.connection_status.shutdown_guard();
        if self.connection_status.errored() {
            return;
        }
        self.connection_status.set_state(ConnectionState::Closing);
        for channel in self.read().channels.values() {
            channel.set_state(ChannelState::Closing);
        }
    }

    pub(crate) fn set_connection_closed(&self, error: Error) {
        let _shutdown = self.connection_status.shutdown_guard();
        if let Some(error) = self.connection_status.rejection() {
            self.apply_connection_error(error, true);
            return;
        }
        let error = self.selected(error);
        self.frames.clear_all_expected_replies(error.clone());
        self.connection_status.set_state(ConnectionState::Closed);
        for channel in self.read().channels.values() {
            channel.set_closed(error.clone());
        }
    }

    pub(crate) fn should_init_connection_recovery(&self) -> bool {
        if self.connection_status.connected() {
            self.connection_killswitch.kill();
            return true;
        }
        false
    }

    pub(crate) fn set_connection_error(&self, error: Error) {
        let _shutdown = self.connection_status.shutdown_guard();
        self.apply_connection_error(self.connection_status.rejection().unwrap_or(error), true);
    }

    /// The supplied-driver owner stopped native I/O. Its fallback only
    /// releases native waiters. A real failure already selected still goes
    /// through its ordinary application.
    pub(crate) fn stop_supplied_driver(&self) {
        let _shutdown = self.connection_status.shutdown_guard();
        match self.connection_status.error() {
            Some(error) => self.apply_connection_error(error, true),
            None => self.apply_connection_error(Error::driver_stop(), false),
        }
    }

    /// The connection's selected end, or `error` with its received Close
    /// when none is selected yet.
    fn selected(&self, error: Error) -> Error {
        match self.connection_status.error() {
            Some(selected) => selected,
            None => self.connection_status.retain_remote_close(error),
        }
    }

    fn apply_connection_error(&self, error: Error, observe: bool) {
        if self.connection_status.errored() {
            return;
        }
        let error = self.connection_status.select_end(self.selected(error));
        // The caller holds the shutdown guard. The observer sees the
        // selected error without the state lock, before Error or any
        // rejected native operation can report the transition.
        if observe && let Some(observer) = &self.configuration.connection_error_observer {
            observer(&error);
        }
        self.connection_status.set_state(ConnectionState::Error);

        error!(%error, "Connection error");
        if let Some(resolver) = self.frames.connection_resolver(0) {
            resolver.reject(error.clone());
        } else if matches!(error.kind(), ErrorKind::IOError(io)
            if io.kind() != std::io::ErrorKind::ConnectionAborted)
        {
            // A physical receive failure must answer the pending handshake
            // before canceling the authentication task that holds its resolver.
            self.connection_status.reject_handshake(error.clone());
        }

        self.frames.drop_pending(error.clone());
        self.events.sender().error(error.clone());
        for channel in self.read().channels.values() {
            channel.set_connection_error(error.clone());
        }
        if let Some(error) = self.connection_status.rejection()
            && let Some(handshake) = self.connection_status.defer_handshake_close(error)
        {
            handshake.finish_close();
        }
    }

    /// Whether a connection event waits for room, so the I/O loop must not read.
    pub(crate) fn events_held(&self) -> bool {
        self.events.held()
    }

    #[cfg(test)]
    pub(crate) fn paused_pass(&self) {
        self.events.paused_pass();
    }

    #[cfg(test)]
    pub(crate) fn parse_stopped(&self) {
        self.events.parse_stopped();
    }

    /// Reserve a refusal for input the parser cannot consume. Stop reading
    /// while its Close is written. An earlier shutdown still wins.
    pub(crate) fn reject_input(&self, error: Error) -> Result<Error> {
        let _shutdown = self.connection_status.shutdown_guard();
        let unselected = self.connection_status.rejection().is_none();
        let error = self
            .channel0
            .reject_frame_error(0, error, 0, 0)
            .expect_err("a frame rejection always ends the connection");
        if unselected && self.connection_status.rejection().is_some() {
            Ok(error)
        } else {
            Err(error)
        }
    }

    pub(crate) fn handle_frame(&self, f: AMQPFrame) -> Result<()> {
        let _shutdown = self.connection_status.shutdown_guard();
        if let Some(error) = self.connection_status.rejection() {
            // Closing ignores ordinary input. A competing close may abandon
            // the write, but none of its native teardown effects may run.
            if matches!(
                f,
                AMQPFrame::Method(
                    _,
                    AMQPClass::Connection(
                        connection::AMQPMethod::Close(_) | connection::AMQPMethod::CloseOk(_)
                    )
                ) | AMQPFrame::Method(
                    _,
                    AMQPClass::Channel(
                        channel::AMQPMethod::Close(_) | channel::AMQPMethod::CloseOk(_)
                    )
                )
            ) {
                self.apply_connection_error(error.clone(), true);
                return Err(error);
            }
            return Ok(());
        }
        if self.connection_status.error().is_some() {
            // The connection's end is selected: a frame read behind it,
            // a peer Close included, describes nothing that still happens.
            return Ok(());
        }
        trace!(channel = f.channel_id(), "will handle frame");
        if self.sent_behind_close(&f) {
            return Ok(());
        }
        match f {
            AMQPFrame::ProtocolHeader(version) => {
                error!(
                    "we asked for AMQP {} but the server only supports AMQP {}",
                    ProtocolVersion::amqp_0_9_1(),
                    version
                );
                let error: Error = ErrorKind::InvalidProtocolVersion(version).into();
                if let Some(resolver) = self.frames.connection_resolver(0) {
                    resolver.reject(error.clone());
                }
                return Err(error);
            }
            AMQPFrame::Method(channel_id, method) => {
                match method {
                    AMQPClass::Channel(channel::AMQPMethod::Close(_)) if channel_id != 0 => {
                        self.write().closed_by_broker.insert(channel_id);
                    }
                    AMQPClass::Channel(channel::AMQPMethod::OpenOk(_)) => {
                        self.write().closed_by_broker.remove(&channel_id);
                    }
                    _ => {}
                }
                self.receive_method(channel_id, method)?;
            }
            AMQPFrame::Heartbeat => {
                debug!("received heartbeat from server");
            }
            AMQPFrame::InvalidHeartbeat(channel_id) => {
                error!(channel=%channel_id, "received invalid heartbeat");
                let error = AMQPError::new(
                    AMQPHardError::FRAMEERROR.into(),
                    format!("heartbeat frame received on channel {channel_id}").into(),
                );
                return self.channel0.reject_frame_error(
                    0,
                    Error::from(ErrorKind::ProtocolViolation(error)).with_rejected_frame(
                        crate::RejectedFrame::Heartbeat {
                            channel: channel_id,
                            size: 0,
                        },
                    ),
                    0,
                    0,
                );
            }
            AMQPFrame::Header(channel_id, header) => {
                if channel_id == 0 {
                    error!(channel=%channel_id, "received content header");
                    let error = AMQPError::new(
                        AMQPHardError::CHANNELERROR.into(),
                        format!("content header frame received on channel {channel_id}").into(),
                    );
                    return self
                        .channel0
                        .report_protocol_violation(error, header.class_id, 0);
                } else {
                    self.handle_content_header_frame(
                        channel_id,
                        header.class_id,
                        header.body_size,
                        header.properties,
                    )?;
                }
            }
            AMQPFrame::Body(0, payload) => {
                let error = AMQPError::new(
                    AMQPHardError::CHANNELERROR.into(),
                    "body frame received on channel 0".into(),
                );
                return self.channel0.reject_frame_error(
                    0,
                    Error::from(ErrorKind::ProtocolViolation(error)).with_rejected_frame(
                        crate::RejectedFrame::Body {
                            size: payload.len(),
                        },
                    ),
                    0,
                    0,
                );
            }
            AMQPFrame::Body(channel_id, payload) => {
                self.handle_body_frame(channel_id, payload)?;
            }
        }
        Ok(())
    }

    /// Whether `frame` was sent on a channel behind the Channel.Close of the
    /// broker, and is dropped. Until it gets the Close-Ok, RabbitMQ sends the
    /// deliveries it has under way there, and answers a Channel.Close that
    /// crossed its own: they find the channel closing, removed, or its id
    /// opening again. The answer to that opening is not dropped.
    fn sent_behind_close(&self, frame: &AMQPFrame) -> bool {
        use channel::AMQPMethod::{Close, OpenOk};

        let (id, answer) = match frame {
            // A connection method never belongs to the retired channel.
            AMQPFrame::Method(_, AMQPClass::Connection(_)) => return false,
            AMQPFrame::Method(id, method) => (
                *id,
                matches!(method, AMQPClass::Channel(Close(_) | OpenOk(_))),
            ),
            AMQPFrame::Header(id, _) | AMQPFrame::Body(id, _) => (*id, false),
            _ => return false,
        };
        let inner = self.read();
        inner.closed_by_broker.contains(&id)
            && !(answer
                && inner
                    .channels
                    .get(&id)
                    .is_some_and(|channel| channel.status().initializing()))
    }

    pub(crate) fn init_connection_recovery(&self, error: Error) -> Error {
        let _shutdown = self.connection_status.shutdown_guard();
        if let Some(error) = self.connection_status.rejection() {
            self.apply_connection_error(error.clone(), true);
            return error;
        }
        trace!("init connection recovery");
        let error = self.connection_status.retain_remote_close(error);
        self.frames.clear_connection_steps(&error);
        let error = self
            .read()
            .channels
            .values()
            .fold(error, |error, channel| channel.init_recovery(error));
        let error = self.channel0.init_recovery(error);
        // Last: once reconnecting, the IO loop fails the frames it buffered
        // with the recovery causes recorded above.
        self.connection_status.set_reconnecting();
        error
    }

    pub(crate) async fn start_recovery(&self) -> Result<()> {
        let channels = self.read().channels.values().cloned().collect::<Vec<_>>();

        self.connection_killswitch.reset();
        self.frames.drop_poison();
        self.channel0.update_recovery();
        self.channel0.finalize_connection();

        Connection::for_reconnect(
            self.configuration.clone(),
            self.connection_status.clone(),
            self.internal_rpc.clone(),
            self.events.clone(),
        )
        .start(self.channel0())
        .await?;

        trace!("Connection recovered, now recovering channels");

        // TODO: use future::join! when stable
        for channel in channels {
            channel.start_recovery().await?;
        }

        Ok(())
    }

    pub(crate) fn init_connection_shutdown(&self, error: Error) {
        let _shutdown = self.connection_status.shutdown_guard();
        if let Some(error) = self.connection_status.rejection() {
            self.apply_connection_error(error, true);
            return;
        }
        let error = self.selected(error);
        self.frames.drop_pending(error);
    }

    pub(crate) fn finish_connection_shutdown(&self) {
        let _shutdown = self.connection_status.shutdown_guard();
        if let Some(error) = self.connection_status.rejection() {
            self.apply_connection_error(error, true);
        }
        self.connection_killswitch.kill();
    }

    fn read(&self) -> RwLockReadGuard<'_, Inner> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> RwLockWriteGuard<'_, Inner> {
        self.inner.write().unwrap_or_else(|e| e.into_inner())
    }
}

#[cfg(all(test, feature = "tokio"))]
mod ingress_tests;

impl fmt::Debug for Channels {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("Channels");
        if let Ok(inner) = self.inner.try_read() {
            debug
                .field("channels", &inner.channels.values())
                .field("channel_id", &inner.channel_id)
                .field("configuration", &inner.configuration);
        }
        debug
            .field("frames", &self.frames)
            .field("connection_status", &self.connection_status)
            .finish()
    }
}

struct Inner {
    connection_close_observer: Option<Arc<dyn crate::RemoteCloseObserver>>,
    channels: HashMap<ChannelId, Channel>,
    channel_id: IdSequence<ChannelId>,
    configuration: NegotiatedConfig,
    recovery_config: RecoveryConfig,
    waker: SocketStateHandle,
    // The ids of the channels the broker closed, until they are opened again.
    closed_by_broker: HashSet<ChannelId>,
}

impl Inner {
    fn new(
        configuration: NegotiatedConfig,
        recovery_config: RecoveryConfig,
        waker: SocketStateHandle,
        connection_close_observer: Option<Arc<dyn crate::RemoteCloseObserver>>,
    ) -> Self {
        Self {
            connection_close_observer,
            channels: HashMap::default(),
            channel_id: IdSequence::new(false),
            configuration,
            recovery_config,
            waker,
            closed_by_broker: HashSet::default(),
        }
    }

    fn create_channel(
        &mut self,
        id: ChannelId,
        connection_status: ConnectionStatus,
        internal_rpc: InternalRPCHandle,
        frames: Frames,
        events_sender: EventsSender,
        connection_closer: Option<Arc<ConnectionCloser>>,
        observer: Option<Arc<dyn crate::RemoteCloseObserver>>,
    ) -> Channel {
        debug!(%id, "create channel");
        Channel::new(
            id,
            self.configuration.clone(),
            connection_status,
            self.waker.clone(),
            internal_rpc,
            frames,
            connection_closer,
            self.recovery_config,
            events_sender,
            self.connection_close_observer.clone(),
            observer,
        )
    }

    fn create(
        &mut self,
        connection_status: ConnectionStatus,
        internal_rpc: InternalRPCHandle,
        frames: Frames,
        events_sender: EventsSender,
        connection_closer: Arc<ConnectionCloser>,
        observer: Option<Arc<dyn crate::RemoteCloseObserver>>,
    ) -> Result<Channel> {
        debug!("create channel");
        self.channel_id.set_max(self.configuration.channel_max());
        if self.channels.len() >= self.configuration.channel_max() as usize {
            return Err(ErrorKind::ChannelsLimitReached.into());
        }
        let first_id = self.channel_id.next();
        let mut id = first_id;
        let mut met_first_id = false;
        loop {
            if id == first_id {
                if met_first_id {
                    break;
                }
                met_first_id = true;
            }
            if !self.channels.contains_key(&id) {
                // A previous channel closed by the server leaves its id poisoned
                frames.drop_channel_poison(id);
                let channel = self.create_channel(
                    id,
                    connection_status,
                    internal_rpc,
                    frames,
                    events_sender,
                    Some(connection_closer),
                    observer,
                );
                self.channels.insert(id, channel.clone_internal());
                return Ok(channel);
            }
            id = self.channel_id.next();
        }
        Err(ErrorKind::ChannelsLimitReached.into())
    }
}
