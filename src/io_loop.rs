use crate::{
    ConnectionState, ConnectionStatus, Error, ErrorKind, Result,
    buffer::Buffer,
    channels::Channels,
    configuration::NegotiatedConfig,
    frames::{FrameSending, Frames},
    heartbeat::Heartbeat,
    internal_rpc::InternalRPCHandle,
    killswitch::KillSwitch,
    protocol, runtime,
    socket_state::SocketState,
    thread::JoinHandle,
    types::{ChannelId, FrameSize},
    uri::AMQPUri,
};
use amq_protocol::frame::{AMQPFrame, GenError, gen_frame, parse_frame};
use async_rs::{Runtime, traits::*};
use backon::{BackoffBuilder, ExponentialBackoff, ExponentialBuilder, Retryable};
use futures_io::{AsyncRead, AsyncWrite};
use std::{
    collections::VecDeque,
    io,
    pin::Pin,
    task::{Context, Poll},
    thread::Builder as ThreadBuilder,
    time::Duration,
};
const SHUTDOWN_POLL_INTERVAL: Duration = Duration::from_millis(25);
use tracing::{Level, debug, error, trace};

#[derive(Debug, PartialEq)]
enum Status {
    Initial,
    Connected,
    Stop,
}

pub(crate) struct IoLoop<
    RK: RuntimeKit + Clone + Send + 'static,
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    C: AsyncFn(AMQPUri, Runtime<RK>) -> Result<S> + Send + Sync + 'static,
> {
    connection_status: ConnectionStatus,
    configuration: NegotiatedConfig,
    channels: Channels,
    internal_rpc: InternalRPCHandle,
    frames: Frames,
    socket_state: SocketState,
    heartbeat: Heartbeat<RK>,
    runtime: Runtime<RK>,
    connect: C,
    uri: AMQPUri,
    backoff: ExponentialBuilder,
    global_backoff: ExponentialBackoff,
    status: Status,
    receive_buffer: Buffer,
    send_buffer: Buffer,
    serialized_frames: VecDeque<(ChannelId, FrameSize, FrameSending)>,
    half_closed: bool,
    first_connection: bool,
    rejected_frame: Option<Error>,
    /// Input that cannot be consumed has an admitted rejection.
    /// The prefix stays unconsumed, so nothing more is read or parsed while
    /// its Close is written.
    refusing: bool,
    force_stop: KillSwitch,
    /// A content header whose body found no room in the receive budget:
    /// dispatched once a release makes room, and nothing is read or parsed
    /// behind it until then.
    held_frame: Option<AMQPFrame>,
    /// Reading is paused for a held header or a held event, as the
    /// heartbeat last learned.
    reading_paused: bool,
}

impl<
    RK: RuntimeKit + Clone + Send + 'static,
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    C: AsyncFn(AMQPUri, Runtime<RK>) -> Result<S> + Send + Sync + 'static,
> IoLoop<RK, S, C>
{
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new(
        connection_status: ConnectionStatus,
        configuration: NegotiatedConfig,
        channels: Channels,
        internal_rpc: InternalRPCHandle,
        frames: Frames,
        socket_state: SocketState,
        heartbeat: Heartbeat<RK>,
        runtime: Runtime<RK>,
        connect: C,
        uri: AMQPUri,
        backoff: ExponentialBuilder,
        force_stop: KillSwitch,
    ) -> Self {
        // Both buffers start at the protocol's minimum frame size and grow
        // only to an actual frame: the frame ceiling bounds them, it never
        // sizes them.
        let initial = protocol::constants::FRAME_MIN_SIZE as usize;
        let global_backoff = backoff.build();
        if let Some(budget) = &configuration.budget {
            budget.bind(socket_state.handle());
        }

        let io_loop = Self {
            connection_status,
            configuration,
            channels,
            internal_rpc,
            frames,
            socket_state,
            heartbeat,
            runtime,
            connect,
            uri,
            backoff,
            global_backoff,
            status: Status::Initial,
            receive_buffer: Buffer::with_capacity(initial),
            send_buffer: Buffer::with_capacity(initial),
            serialized_frames: VecDeque::default(),
            half_closed: false,
            first_connection: true,
            rejected_frame: None,
            refusing: false,
            force_stop,
            held_frame: None,
            reading_paused: false,
        };
        io_loop.record_buffers();
        io_loop
    }

    fn reset(&mut self) {
        self.status = Status::Initial;
        self.rejected_frame = None;
        self.connection_status.set_open_written(false);
        self.refusing = false;
        self.held_frame = None;
        self.update_pause();
        self.receive_buffer.reset();
        self.send_buffer.reset();
        self.socket_state.reset();
    }

    fn finish_setup(&mut self) -> Result<bool> {
        if self.connection_status.connected() {
            self.record_buffers();
            let heartbeat = self.configuration.heartbeat();
            if heartbeat != 0 {
                let heartbeat = Duration::from_millis(u64::from(heartbeat) * 500); // * 1000 (ms) / 2 (half the negotiated timeout)
                self.internal_rpc.start_heartbeat(heartbeat);
            }
            self.internal_rpc.start_secret_update();
            self.status = Status::Connected;
            self.global_backoff = self.backoff.build();
            self.first_connection = false;
        }
        Ok(true)
    }

    fn ensure_setup(&mut self) -> Result<bool> {
        match self.status {
            Status::Initial => self.finish_setup(),
            Status::Connected => Ok(true),
            Status::Stop => Ok(false),
        }
    }

    fn has_data(&self) -> bool {
        self.frames.has_pending()
            || self.send_buffer.available_data() > 0
            || !self.serialized_frames.is_empty()
    }

    fn can_write(&mut self) -> bool {
        self.socket_state.writable()
            && !self.connection_status.blocked()
            && (self.send_buffer.available_data() > 0 || self.frames.has_ready())
    }

    fn can_read(&mut self) -> bool {
        if self.refusing {
            return false;
        }
        if !self.paused() {
            self.grow_for_next_frame();
        }
        !self.paused() && self.socket_state.readable() && self.receive_buffer.available_space() > 0
    }

    /// The whole size a frame prefix advertises, once its 7 bytes are here.
    fn next_frame_size(&self) -> Option<(u64, u64)> {
        let context = self.receive_buffer.parsing_context();
        let header: Vec<u8> = context.iter().take(7).copied().collect();
        (header.len() == 7 && header[0] != b'A').then(|| {
            let ceiling = self.configuration.frame_ceiling();
            // RabbitMQ relays indivisible content headers across connections.
            let maximum = if header[0] == protocol::constants::FRAME_HEADER {
                ceiling.max(16 * 1024 * 1024)
            } else {
                ceiling
            };
            (
                u64::from(u32::from_be_bytes([
                    header[3], header[4], header[5], header[6],
                ])) + 8,
                maximum,
            )
        })
    }

    /// A full receive buffer holding the start of a frame larger than itself
    /// grows to exactly that frame, once its prefix is within the frame
    /// ceiling. A prefix above the ceiling is refused by `parse`.
    fn grow_for_next_frame(&mut self) {
        if self.receive_buffer.available_space() > 0 {
            return;
        }
        if let Some((size, maximum)) = self.next_frame_size()
            && size <= maximum
            && size > self.receive_buffer.capacity() as u64
        {
            self.receive_buffer.grow(size as usize);
            self.record_buffers();
        }
    }

    fn record_buffers(&self) {
        #[cfg(test)]
        {
            use std::sync::atomic::Ordering;
            let [receive, send] = &*self.configuration.buffer_capacity;
            receive.store(self.receive_buffer.capacity(), Ordering::Release);
            send.store(self.send_buffer.capacity(), Ordering::Release);
        }
    }

    fn can_parse(&self) -> bool {
        !self.refusing && !self.paused() && self.receive_buffer.available_data() > 0
    }

    /// A held header or a held event waits for room: the peer's input
    /// behind it stays unread until the program reads (Boundless ADR-0192).
    fn paused(&self) -> bool {
        self.held_frame.is_some() || self.channels.events_held()
    }

    /// The one owner of the pause the heartbeat sees: its missing-heartbeat
    /// check is skipped while paused, and starts again from the resume.
    fn update_pause(&mut self) {
        let paused = self.paused();
        if paused != self.reading_paused {
            self.reading_paused = paused;
            self.heartbeat.set_paused(paused);
        }
    }

    /// Whether work a pause left can go on now, read from the state at the
    /// moment the loop would sleep: the held header has room, or no event is
    /// held and a whole frame is already buffered. The wake that made it so
    /// may already have been polled, so the loop must not sleep on it
    /// (Boundless ADR-0192); an incomplete frame waits for the socket.
    fn can_resume(&self) -> bool {
        if self.refusing {
            return false;
        }
        match &self.held_frame {
            Some(frame) => !self.no_room(frame),
            None => !self.channels.events_held() && self.frame_buffered(),
        }
    }

    /// Whether `parse` would act on what is buffered: a whole frame, or a
    /// header that already fails the frame size check.
    fn frame_buffered(&self) -> bool {
        if self.receive_buffer.available_data() == 0 {
            return false;
        }
        if self
            .next_frame_size()
            .is_some_and(|(size, maximum)| size > maximum)
        {
            return true;
        }
        let context = self.receive_buffer.parsing_context();
        !matches!(parse_frame(context), Err(error) if error.is_incomplete())
    }

    /// Whether `frame` is a content header whose body has no room now.
    fn no_room(&self, frame: &AMQPFrame) -> bool {
        match (frame, &self.configuration.budget) {
            (AMQPFrame::Header(channel_id, header), Some(budget)) => {
                self.channels.get(*channel_id).is_some_and(|channel| {
                    channel.retains_content(header.class_id) && !budget.has_room(header.body_size)
                })
            }
            _ => false,
        }
    }

    fn connecting(&self) -> bool {
        self.status == Status::Initial
    }

    fn reconnecting(&self) -> bool {
        self.connection_status.reconnecting()
    }

    fn should_continue(&self, connection_killswitch: &KillSwitch) -> bool {
        if self.force_stop.killed() || self.connection_status.errored() {
            return false;
        }

        trace!(status=?self.status, connection_status=?self.connection_status.state(), internal_rpc_empty=%self.internal_rpc.is_empty(), frames_pending=%self.frames.has_pending(), conn_killed=%connection_killswitch.killed(), ser_frames_empty=%self.serialized_frames.is_empty(), "Should continue?");

        match self.status {
            // An admitted refusal's Close still gets its write after EOF.
            Status::Initial => !self.half_closed || self.refusing,
            Status::Stop => false,
            Status::Connected => {
                self.connection_status.connected()
                    || self.connection_status.closing()
                    || !self.internal_rpc.is_empty()
                    || self.frames.has_pending()
                    || !connection_killswitch.killed()
                    || (!self.serialized_frames.is_empty() && !self.reconnecting())
            }
        }
    }

    pub(crate) fn start(mut self) -> Result<JoinHandle> {
        let runtime = self.runtime.clone();
        let waker = self.socket_state.handle();
        let connect_span = tracing::Span::current();
        let handle = ThreadBuilder::new()
            .name("lapin-io-loop".to_owned())
            .spawn(move || {
                let loop_span = io_loop_span(connect_span);
                let _enter = loop_span.enter();
                let connection_killswitch = self.channels.connection_killswitch();
                let readable_waker = self.socket_state.readable_waker();
                let mut readable_context = Context::from_waker(&readable_waker);
                let writable_waker = self.socket_state.writable_waker();
                let mut writable_context = Context::from_waker(&writable_waker);
                let (mut stream, res) = loop {
                    let connect_result = {
                        let connect = || (self.connect)(self.uri.clone(), self.runtime.clone());
                        let runtime = self.runtime.clone();
                        let connect = connect.retry(self.backoff).sleep(move |dur| runtime.sleep(dur));
                        let status = self.connection_status.clone();
                        let cancel_runtime = self.runtime.clone();
                        let cancellation = async move {
                            loop {
                                let state = status.state();
                                if matches!(
                                    state,
                                    ConnectionState::Closing
                                        | ConnectionState::Closed
                                        | ConnectionState::Error
                                ) {
                                    return Err(ErrorKind::InvalidConnectionState(state).into());
                                }
                                cancel_runtime.sleep(SHUTDOWN_POLL_INTERVAL).await;
                            }
                        };
                        self.runtime.block_on(runtime::race(cancellation, connect))
                    };
                    let mut stream = match connect_result {
                        Ok(stream) => stream,
                        // stop_supplied_driver has already selected and delivered
                        // the handshake error. Joining the driver only waits for exit.
                        Err(_) if self.force_stop.killed() => return Ok(()),
                        Err(err) => {
                            trace!("Poison connection attempt");
                            let err = err.with_remote_close(self.connection_status.remote_close());
                            self.connection_status.poison(err.clone());
                            // Connecting may already be visible while the protocol
                            // header and its expected reply are not yet queued.
                            self.connection_status.reject_handshake(err.clone());
                            self.frames.clear_connection_steps(&err);
                            // A dial canceled by a close ends like a close
                            // during the throttle.
                            let result = if matches!(
                                self.connection_status.state(),
                                ConnectionState::Closing | ConnectionState::Closed
                            ) {
                                Ok(())
                            } else {
                                Err(err)
                            };
                            self.internal_rpc.stop();
                            return result;
                        }
                    };
                    self.half_closed = false;
                    let mut res = Ok(());

                    while self.should_continue(&connection_killswitch) {
                        if let Err(err) = self.run(Pin::new(&mut stream), &mut readable_context, &mut writable_context, &connection_killswitch) {
                            let io_err = err.is_io_error();
                            res = self.critical_error(&connection_killswitch, err);
                            if self.connecting() && io_err {
                                break;
                            }
                        }
                    }

                    if self.force_stop.killed(){break (stream,Ok(()));}
                    let connecting = self.connecting();
                    let reconnect = self.reconnecting();

                    trace!(status=?self.status, connection_status=?self.connection_status.state(), "io_loop exiting for {}", if reconnect { "reconnection" } else if connecting { "connection" } else { "shutdown" });
                    if self.first_connection && connecting && self.half_closed && res.is_ok() {
                        let error = Error::from(io::Error::from(io::ErrorKind::UnexpectedEof))
                            .with_remote_close(self.connection_status.remote_close());
                        if self.frames.retry_connection_header() {
                            // Before Connection.Start, retry the protocol header with
                            // the same promise, including if it was only partly sent.
                            res = Err(error);
                        } else {
                            // Later handshake stages may own asynchronous auth work;
                            // do not carry that exchange onto a fresh TCP connection.
                            self.channels.set_connection_error(error.clone());
                            self.clear_serialized_frames(error.clone());
                            break (stream, Err(error));
                        }
                    }
                    let error = self.frames.poison().or_else(|| res.clone().err()).unwrap_or_else(||
                        Error::from(ErrorKind::InvalidConnectionState(ConnectionState::Closed))
                            .with_remote_close(self.connection_status.remote_close()));
                    if reconnect {
                        let channels = self.channels.clone();
                        self.reject_serialized_frames(|id| channels.recovery_cause(id).unwrap_or_else(|| error.clone()));
                    } else {
                        self.clear_serialized_frames(error);
                    }

                    if self.connection_status.rejection().is_some() || (!connecting && !reconnect) {
                        break (stream, res);
                    }

                    let throttle = match self.global_backoff.next() {
                        Some(throttle) => throttle,
                        None => {
                            error!("Exponential backoff attempts exhausted, aborting recovery");
                            let error = res.err().unwrap_or_else(|| {
                                io::Error::from(io::ErrorKind::ConnectionAborted).into()
                            }).with_remote_close(self.connection_status.remote_close());
                            self.channels.set_connection_error(error.clone());
                            break (stream, Err(error));
                        }
                    };
                    debug!("Throttling {:?} before reconnection to avoid flooding", throttle);
                    let started = std::time::Instant::now();
                    while let Some(remaining) = throttle.checked_sub(started.elapsed()) {
                        if self.connection_status.closing()
                            || self.connection_status.closed()
                            || self.connection_status.errored()
                        {
                            break;
                        }
                        std::thread::sleep(remaining.min(SHUTDOWN_POLL_INTERVAL));
                    }

                    if let Some(result) = self.end_after_throttle(&res) {
                        break (stream, result);
                    }

                    self.reset();
                    if !self.first_connection {
                        self.internal_rpc.start_channels_recovery();
                    }
                };

                trace!(status=?self.status, connection_status=?self.connection_status.state(), "io_loop entering exit/cleanup phase");
                self.internal_rpc.stop();
                if self.connection_status.rejection().is_none() && !self.force_stop.killed() && self.heartbeat.killswitch().killed()
                    && let Err(err) = self.runtime.block_on(std::future::poll_fn(move |cx| {
                        Pin::new(&mut stream)
                            .poll_close(cx)
                    })) {
                        error!(?err, "Failed to close IO stream");
                    }
                // An error result is the connection's selected end once one
                // is selected. A loop another thread stopped returns Ok(()).
                res.map_err(|error| self.connection_status.error().unwrap_or(error))
            }).map_err(|err| Error::io(err, &runtime))?;
        waker.wake();
        Ok(handle)
    }

    fn stop(&mut self) {
        self.status = Status::Stop;
    }

    fn end_after_throttle(&mut self, res: &Result<()>) -> Option<Result<()>> {
        let state = self.connection_status.state();
        // A protocol violation starts a close before it fails the connection:
        // until the dispatcher fails it, the attempt's error tells it apart
        // from a requested close.
        let failed = res.as_ref().is_err_and(|err| !err.is_io_error());
        match state {
            ConnectionState::Closed => Some(self.end_closed()),
            ConnectionState::Closing if !failed => Some(self.end_closed()),
            // A failed connection ends in Error, whichever of this thread and
            // the dispatcher gets there first.
            ConnectionState::Closing | ConnectionState::Error => {
                let error = res
                    .clone()
                    .err()
                    .unwrap_or_else(|| ErrorKind::InvalidConnectionState(state).into());
                self.channels.set_connection_error(error.clone());
                Some(Err(error))
            }
            _ => None,
        }
    }

    /// End a connection whose close was requested while it was recovering.
    fn end_closed(&mut self) -> Result<()> {
        let error: Error = ErrorKind::InvalidConnectionState(ConnectionState::Closed).into();
        self.frames.drop_pending(error.clone());
        self.channels.set_connection_closed(error);
        Ok(())
    }

    fn poll_socket_events(&mut self) {
        self.socket_state.poll_events();
    }

    fn check_connection_state(&mut self) {
        if self.connection_status.closed() {
            self.stop();
        }
    }

    fn run<T: AsyncRead + AsyncWrite + ?Sized>(
        &mut self,
        mut stream: Pin<&mut T>,
        readable_context: &mut Context<'_>,
        writable_context: &mut Context<'_>,
        connection_killswitch: &KillSwitch,
    ) -> Result<()> {
        trace!("io_loop run");
        #[cfg(test)]
        let readable_applied = self.socket_state.readable_applied;
        self.poll_socket_events();
        if !self.ensure_setup()? {
            return Ok(());
        }
        self.check_connection_state();
        trace!(
            can_read=%self.socket_state.readable(),
            can_write=%self.socket_state.writable(),
            has_data=%self.has_data(),
            "io_loop do_run",
        );
        if !self.can_read()
            && !self.can_write()
            && !self.can_resume()
            && self.should_continue(connection_killswitch)
        {
            trace!("io_loop cannot do anything for now, waiting for socket events.");
            self.socket_state.wait();
        }
        self.poll_socket_events();
        self.update_pause();
        if self.force_stop.killed() {
            return Ok(());
        }
        self.attempt_flush(stream.as_mut(), writable_context, connection_killswitch)?;
        self.write(stream.as_mut(), writable_context, connection_killswitch)?;
        self.check_connection_state();
        if self.should_continue(connection_killswitch) {
            self.read(stream, readable_context, connection_killswitch)?;
        }
        self.handle_frames(connection_killswitch)?;
        #[cfg(test)]
        if self.paused() {
            self.channels.paused_pass();
        }
        #[cfg(test)]
        if self.socket_state.readable_applied != readable_applied {
            self.configuration
                .readable_passes
                .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        }
        self.check_connection_state();
        trace!(
            can_read=%self.socket_state.readable(),
            can_write=%self.socket_state.writable(),
            has_data=%self.has_data(),
            status=?self.status,
            "io_loop do_run done",
        );
        Ok(())
    }

    fn critical_error(&mut self, connection_killswitch: &KillSwitch, error: Error) -> Result<()> {
        let error = self.connection_status.retain_remote_close(error);
        // The receive path queued its local close before returning this error.
        // Keep I/O and its RPC scope alive until that close's write completion
        // applies the original error. Later input can abandon the attempt, but
        // shared shutdown ownership prevents any of its native side effects.
        // Refused input reads no later input; its error reaches
        // here from both parse entries, and only the first hands it off.
        let refused = self.refusing
            && matches!(
                error.kind(),
                ErrorKind::FrameTooLarge { .. } | ErrorKind::ProtocolViolation(_)
            );
        if (matches!(error.kind(), ErrorKind::ProtocolViolation(_)) || refused)
            && self.connection_status.open_written()
            && self.rejected_frame.is_none()
            && !self.connection_status.errored()
        {
            self.rejected_frame = Some(error.clone());
            return Err(error);
        }
        if refused && !self.connection_status.errored() {
            return Err(error);
        }
        // If writing fails, the rejection still owns the connection's end.
        let io_error = error.is_io_error();
        let error = self.rejected_frame.clone().unwrap_or(error);
        if io_error {
            connection_killswitch.kill();
        }
        if self.connection_status.rejection().is_none() && self.channels.can_recover(&error) {
            self.internal_rpc.init_connection_recovery(error.clone());
            return Err(error);
        }

        self.stop();
        self.channels.set_connection_error(error.clone());
        // The connection's recorded first error answers what this failure
        // ends: the handshake, every serialized receipt and the driver's
        // result. A later transport or state error is only how it showed.
        let error = self.connection_status.error().unwrap_or(error);
        if let Some(resolver) = self.frames.connection_resolver(0) {
            resolver.reject(error.clone());
        }
        self.clear_serialized_frames(error.clone());
        Err(error)
    }

    fn clear_serialized_frames(&mut self, error: Error) {
        let error = match self.connection_status.error() {
            Some(selected) => selected,
            None => error.with_remote_close(self.connection_status.remote_close()),
        };
        self.reject_serialized_frames(|_| error.clone());
    }
    fn reject_serialized_frames(&mut self, error: impl Fn(ChannelId) -> Error) {
        if !self.serialized_frames.is_empty() {
            trace!(
                "We're quitting but had leftover frames, tag them as 'not sent' with current error"
            );
            for (id, _, sending) in std::mem::take(&mut self.serialized_frames) {
                sending.reject(error(id));
            }
        }
    }

    fn attempt_flush<T: AsyncWrite + ?Sized>(
        &mut self,
        stream: Pin<&mut T>,
        writable_context: &mut Context<'_>,
        connection_killswitch: &KillSwitch,
    ) -> Result<()> {
        let res = self.flush(stream, writable_context);
        self.handle_io_result(connection_killswitch, res)
    }

    fn handle_io_result(
        &mut self,
        connection_killswitch: &KillSwitch,
        result: Result<()>,
    ) -> Result<()> {
        if let Err(e) = self.socket_state.handle_io_result(result) {
            if e.is_runtime_shutdown_error() {
                trace!(error=?e, "runtime shutdown error doing IO");
            } else {
                error!(error=?e, "error doing IO");
            }
            self.critical_error(connection_killswitch, e)?;
        }
        Ok(())
    }

    fn flush<T: AsyncWrite + ?Sized>(
        &mut self,
        stream: Pin<&mut T>,
        writable_context: &mut Context<'_>,
    ) -> Result<()> {
        let res = stream
            .poll_flush(writable_context)
            .map_err(|err| Error::io(err, &self.runtime))?;
        self.socket_state.handle_write_poll(res);
        Ok(())
    }

    fn write<T: AsyncWrite + ?Sized>(
        &mut self,
        mut stream: Pin<&mut T>,
        writable_context: &mut Context<'_>,
        connection_killswitch: &KillSwitch,
    ) -> Result<()> {
        while !self.force_stop.killed() && self.can_write() {
            let res =
                self.write_to_stream(stream.as_mut(), writable_context, connection_killswitch);
            self.handle_io_result(connection_killswitch, res)?;
        }
        Ok(())
    }

    fn read<T: AsyncRead + ?Sized>(
        &mut self,
        mut stream: Pin<&mut T>,
        readable_context: &mut Context<'_>,
        connection_killswitch: &KillSwitch,
    ) -> Result<()> {
        while !self.force_stop.killed() && self.can_read() {
            let res =
                self.read_from_stream(stream.as_mut(), readable_context, connection_killswitch);
            let stop = res.as_ref().is_ok_and(|stop| *stop);
            self.handle_io_result(connection_killswitch, res.map(|_| ()))?;
            if stop {
                break;
            }
        }
        Ok(())
    }

    fn write_to_stream<T: AsyncWrite + ?Sized>(
        &mut self,
        mut stream: Pin<&mut T>,
        writable_context: &mut Context<'_>,
        connection_killswitch: &KillSwitch,
    ) -> Result<()> {
        self.flush(stream.as_mut(), writable_context)?;
        self.serialize(connection_killswitch)?;
        if self.send_buffer.available_data() == 0 {
            return Ok(());
        }

        let res = self
            .send_buffer
            .poll_write_to(writable_context, stream.as_mut())
            .map_err(|err| Error::io(err, &self.runtime))?;

        if let Some(sz) = self.socket_state.handle_write_poll(res) {
            if sz > 0 {
                self.heartbeat.update_last_write();

                trace!("wrote {} bytes", sz);
                self.send_buffer.consume(sz);

                let mut written = sz as FrameSize;
                while written > 0 {
                    if let Some((id, to_write, sending)) = self.serialized_frames.pop_front() {
                        if written < to_write {
                            self.serialized_frames
                                .push_front((id, to_write - written, sending));
                            trace!("{} to write to complete this frame", to_write - written);
                            written = 0;
                        } else {
                            if sending.opens_connection() {
                                self.connection_status.set_open_written(true);
                            }
                            sending.resolve();
                            written -= to_write;
                        }
                    } else {
                        error!(
                            "We've written {} but didn't expect to write anything",
                            written
                        );
                        break;
                    }
                }

                if self.send_buffer.available_data() > 0 {
                    // We didn't write all the data yet
                    trace!("Still {} to write", self.send_buffer.available_data());
                }

                self.flush(stream, writable_context)?;
            } else {
                error!("Socket was writable but we wrote 0, marking as wouldblock");
                self.socket_state.handle_write_poll::<()>(Poll::Pending);
            }
        }
        Ok(())
    }

    fn read_from_stream<T: AsyncRead + ?Sized>(
        &mut self,
        stream: Pin<&mut T>,
        readable_context: &mut Context<'_>,
        connection_killswitch: &KillSwitch,
    ) -> Result<bool> {
        match self.connection_status.state() {
            ConnectionState::Closed => Ok(true),
            ConnectionState::Error => Err(Error::from(ErrorKind::InvalidConnectionState(
                ConnectionState::Error,
            ))
            .with_remote_close(self.connection_status.remote_close())),
            _ => {
                let res = self
                    .receive_buffer
                    .poll_read_from(readable_context, stream)
                    .map_err(|err| Error::io(err, &self.runtime))?;

                if let Some(sz) = self.socket_state.handle_read_poll(res) {
                    if sz > 0 {
                        self.heartbeat.update_last_read();

                        trace!("read {} bytes", sz);
                        self.receive_buffer.fill(sz);
                    } else if let Some(error) = self.connection_status.rejection() {
                        return Err(error);
                    } else if self.half_closed {
                        return self.handle_half_closed_connection(false);
                    } else {
                        error!(
                            "Socket was readable but we read 0. This usually means that the connection is half closed, thus report it as broken."
                        );
                        self.half_closed = true;
                        // Give a chance to parse and use frames we already read from socket before overriding the error with a custom one.
                        if !self.handle_frames(connection_killswitch)?
                            && self.internal_rpc.is_empty()
                        {
                            return self.handle_half_closed_connection(true);
                        }
                    }
                }
                Ok(false)
            }
        }
    }

    fn handle_half_closed_connection(&mut self, first_event: bool) -> Result<bool> {
        if self.reconnecting()
            || self.connecting()
            || self.channels.connection_killswitch().killed()
        {
            if first_event {
                trace!(
                    "We're in the process of recovering connection, quit reading socket to enter recovery"
                );
            }
            return Ok(true);
        }
        self.socket_state
            .handle_io_result(Err(io::Error::from(io::ErrorKind::UnexpectedEof).into()))?;
        Ok(false)
    }

    fn serialize(&mut self, connection_killswitch: &KillSwitch) -> Result<()> {
        while let Some(next_msg) = self.frames.pop() {
            trace!("will write frame to buffer");
            let checkpoint = self.send_buffer.checkpoint();
            let res = gen_frame(&next_msg)((&mut self.send_buffer).into());
            match res.map(|w| w.into_inner().1) {
                Ok(sz) => self.serialized_frames.push_back({
                    let id = next_msg.channel_id();
                    let (size, sending) = next_msg.into_serialized_frame(sz as FrameSize);
                    (id, size, sending)
                }),
                Err(e) => {
                    self.send_buffer.rollback(checkpoint);
                    match e {
                        GenError::BufferTooSmall(_)
                            if self.send_buffer.available_data() == 0
                                && self.grow_send_buffer(&next_msg)? =>
                        {
                            // The empty buffer now holds exactly this frame.
                            self.frames.retry(next_msg);
                        }
                        GenError::BufferTooSmall(_) => {
                            // Requeue msg
                            self.frames.retry(next_msg);
                            break;
                        }
                        e => {
                            error!(error=?e, "error generating frame");
                            self.critical_error(connection_killswitch, Error::serialisation(e))?;
                        }
                    }
                }
            }
        }
        Ok(())
    }

    /// An empty send buffer that cannot hold the next frame grows to exactly
    /// that frame. After Tune every method and header frame has passed the
    /// outbound admission, and body frames are split below the ceiling.
    fn grow_send_buffer(&mut self, frame: &AMQPFrame) -> Result<bool> {
        let size = crate::frame_size::frame_bytes(frame)?;
        let grown = usize::try_from(size).is_ok_and(|size| self.send_buffer.grow(size));
        if grown {
            self.record_buffers();
        }
        Ok(grown)
    }

    fn handle_frames(&mut self, connection_killswitch: &KillSwitch) -> Result<bool> {
        let mut did_something = false;
        if let Some(frame) = self.held_frame.take() {
            if self.no_room(&frame) {
                self.held_frame = Some(frame);
            } else {
                self.channels.handle_frame(frame)?;
                did_something = true;
            }
        }
        while self.can_parse() {
            if let Some(frame) = self.parse(connection_killswitch)? {
                if self.no_room(&frame) {
                    self.held_frame = Some(frame);
                    break;
                }
                self.channels.handle_frame(frame)?;
                did_something = true;
            } else {
                break;
            }
        }
        #[cfg(test)]
        if self.channels.events_held() {
            self.channels.parse_stopped();
        }
        self.update_pause();
        Ok(did_something)
    }

    /// Whether an oversized prefix of `size` bytes is answered with
    /// Connection.Close(501) (AMQP 0-9-1 §4.2.3). Silence instead:
    /// - before Connection.Open is wholly written (§2.2.4);
    /// - for a frame type the protocol does not define;
    /// - for a frame already wholly buffered whose end octet is wrong.
    fn refuses_with_close(&self, size: u64) -> bool {
        if !self.connection_status.open_written() {
            return false;
        }
        let context = self.receive_buffer.parsing_context();
        use protocol::constants::{FRAME_BODY, FRAME_HEADER, FRAME_HEARTBEAT, FRAME_METHOD};
        let frame_type = context.iter().next().copied();
        if !frame_type
            .is_some_and(|t| [FRAME_METHOD, FRAME_HEADER, FRAME_BODY, FRAME_HEARTBEAT].contains(&t))
        {
            return false;
        }
        let end = usize::try_from(size - 1)
            .ok()
            .and_then(|end| context.iter().nth(end).copied());
        end.is_none_or(|end| end == protocol::constants::FRAME_END)
    }

    fn refuse_input(
        &mut self,
        connection_killswitch: &KillSwitch,
        error: Error,
    ) -> Result<Option<AMQPFrame>> {
        match self.channels.reject_input(error) {
            Ok(error) => {
                self.refusing = true;
                Err(error)
            }
            Err(error) => self
                .critical_error(connection_killswitch, error)
                .map(|_| None),
        }
    }

    // Only a complete, correctly delimited frame permits a typed refusal.
    fn malformed_input(&self) -> Option<Error> {
        use protocol::{AMQPError, AMQPHardError, constants::*};
        let (size, _) = self.next_frame_size()?;
        let context = self.receive_buffer.parsing_context();
        let (kind, message) = match *context.iter().next()? {
            FRAME_HEADER => (AMQPHardError::UNEXPECTEDFRAME, "malformed content header"),
            FRAME_HEARTBEAT => (AMQPHardError::FRAMEERROR, "heartbeat with payload"),
            _ => return None,
        };
        if !self.connection_status.open_written()
            || context.iter().nth(usize::try_from(size - 1).ok()?).copied() != Some(FRAME_END)
        {
            return None;
        }
        let mut bytes = context.iter().copied();
        let ty = bytes.next()?;
        let channel = u16::from_be_bytes([bytes.next()?, bytes.next()?]);
        let size = u32::try_from(size - 8).ok()?;
        let facts = if ty == FRAME_HEADER {
            crate::RejectedFrame::Header {
                channel,
                size,
                prefix: bytes.skip(4).take(size.min(14) as usize).collect(),
            }
        } else {
            crate::RejectedFrame::Heartbeat { channel, size }
        };
        Some(
            Error::from(ErrorKind::ProtocolViolation(AMQPError::new(
                kind.into(),
                message.into(),
            )))
            .with_rejected_frame(facts),
        )
    }

    fn parse(&mut self, connection_killswitch: &KillSwitch) -> Result<Option<AMQPFrame>> {
        #[cfg(test)]
        self.configuration
            .parse_attempts
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        if let Some((size, maximum)) = self.next_frame_size() {
            if size > maximum {
                let error: Error = ErrorKind::FrameTooLarge {
                    maximum,
                    observed: size,
                }
                .into();
                if self.refuses_with_close(size) {
                    error!(bytes = size, "received large frame");
                    return self.refuse_input(connection_killswitch, error);
                }
                return self
                    .critical_error(connection_killswitch, error)
                    .map(|_| None);
            }
        }
        let context = self.receive_buffer.parsing_context();
        match parse_frame(context) {
            Ok((i, f)) => {
                // The size peek above reads the same declared length.
                let consumed = self.receive_buffer.offset(i);
                self.receive_buffer.consume(consumed);
                Ok(Some(f))
            }
            Err(e) => {
                if !e.is_incomplete() {
                    if let Some(error) = self.malformed_input() {
                        return self.refuse_input(connection_killswitch, error);
                    }
                    error!("AMQP parse error");
                    self.critical_error(connection_killswitch, ErrorKind::ParsingError(e).into())?;
                }
                Ok(None)
            }
        }
    }
}

/// Create a new span for the io_loop thread that follows from the connect span, and has the same level.
///
/// Importantly, we drop the `connect_span` so it closes properly.
fn io_loop_span(connect_span: tracing::Span) -> tracing::Span {
    let span_level = connect_span.metadata().map_or(Level::INFO, |m| *m.level());
    // tracing::span! requires a const level, so we must match exhaustively instead of
    // forwarding the level dynamically. The wildcard is intentionally absent so a future
    // tracing Level addition produces a compile error rather than a silent wrong level.
    let span = match span_level {
        Level::TRACE => tracing::span!(Level::TRACE, "io_loop"),
        Level::DEBUG => tracing::span!(Level::DEBUG, "io_loop"),
        Level::INFO => tracing::span!(Level::INFO, "io_loop"),
        Level::WARN => tracing::span!(Level::WARN, "io_loop"),
        Level::ERROR => tracing::span!(Level::ERROR, "io_loop"),
    };

    // This span doesn't contribute to the duration of the connect span, but it is caused by the
    // connect operation, so we set it as a follows_from relationship.
    span.follows_from(&connect_span);
    span
}

impl<RK, S, C> Drop for IoLoop<RK, S, C>
where
    RK: RuntimeKit + Clone + Send + 'static,
    S: AsyncRead + AsyncWrite + Unpin + Send + 'static,
    C: AsyncFn(AMQPUri, Runtime<RK>) -> Result<S> + Send + Sync + 'static,
{
    fn drop(&mut self) {
        // This covers EOF, connector failure and unwind as well as explicit stop.
        // Resolve library waiters before canceling the RPC task that owns them.
        if !self.connection_status.closed() && !self.connection_status.errored() {
            if let Some(error) = self.rejected_frame.clone().or_else(|| self.frames.poison()) {
                self.channels.set_connection_error(error);
            } else {
                self.channels.stop_supplied_driver();
            }
        }
        // A failed/aborted write can stop the RPC task before its completion
        // future runs. The physical loop has ended now, so release the same
        // reserved handshake verdict before canceling that task.
        if let Some(error) = &self.rejected_frame
            && let Some(handshake) = self.connection_status.defer_handshake_close(error.clone())
        {
            handshake.finish_close();
        }
        self.internal_rpc.task_scope.stop();
    }
}
