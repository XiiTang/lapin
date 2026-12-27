//! A known frame type above the frame ceiling is answered with
//! Connection.Close(501) from its prefix once Connection.Open is written
//! (AMQP 0-9-1 §4.2.3, §2.2.4). These cases drive the I/O loop over a
//! scripted transport, so each read, write and end of input is placed exactly.
use crate::{
    Connection, ConnectionProperties, ConnectionStatus, ErrorKind, Result,
    connection::ConnectionDriver, types::ShortString,
};
use amq_protocol::{
    frame::{AMQPFrame, gen_frame, parse_frame},
    protocol::{AMQPClass, connection},
};
use async_rs::Runtime;
use futures_io::{AsyncRead, AsyncWrite};
use std::{
    collections::VecDeque,
    future::Future,
    io,
    pin::Pin,
    sync::{
        Arc, Mutex, MutexGuard,
        atomic::{AtomicUsize, Ordering},
    },
    task::{Context, Poll, Waker},
    time::Duration,
};

const CEILING: u32 = 4096;

#[derive(Default)]
struct Script {
    inbound: VecDeque<Vec<u8>>,
    eof: bool,
    read_waker: Option<Waker>,
    read_polls: usize,
    written: Vec<u8>,
    /// The total number of bytes the writer accepts; None accepts all.
    write_cap: Option<usize>,
    write_held: bool,
    write_waker: Option<Waker>,
    fail_writes: bool,
    /// What a failing write was offered.
    attempted: Vec<u8>,
}

#[derive(Clone, Default)]
struct Peer(Arc<Mutex<Script>>);

impl Peer {
    fn lock(&self) -> MutexGuard<'_, Script> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Makes `bytes` readable as one read, followed by end of input when
    /// `eof`, with no pending read between them.
    fn send(&self, bytes: Vec<u8>, eof: bool) {
        let waker = {
            let mut script = self.lock();
            script.inbound.push_back(bytes);
            script.eof |= eof;
            script.read_waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn send_method(&self, method: AMQPClass) {
        self.send(encode(&AMQPFrame::Method(0, method)), false);
    }

    fn set_write_cap(&self, cap: Option<usize>) {
        let waker = {
            let mut script = self.lock();
            script.write_cap = cap;
            script.write_waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn fail_writes(&self) {
        let waker = {
            let mut script = self.lock();
            script.fail_writes = true;
            script.write_waker.take()
        };
        if let Some(waker) = waker {
            waker.wake();
        }
    }

    fn written(&self) -> usize {
        self.lock().written.len()
    }

    fn write_held(&self) -> bool {
        self.lock().write_held
    }

    fn read_polls(&self) -> usize {
        self.lock().read_polls
    }

    /// The whole frames the client has written so far after its protocol
    /// header; a frame still being written is left out.
    fn frames(&self) -> Vec<AMQPFrame> {
        let script = self.lock();
        let mut bytes = script.written.get(8..).unwrap_or_default();
        let mut frames = Vec::new();
        while let Ok((rest, frame)) = parse_frame(bytes) {
            frames.push(frame);
            bytes = rest;
        }
        frames
    }
}

/// Exactly the frames `bytes` holds: no partial frame or stray byte.
#[track_caller]
fn whole_frames(mut bytes: &[u8]) -> Vec<AMQPFrame> {
    let mut frames = Vec::new();
    while !bytes.is_empty() {
        let (rest, frame) = parse_frame(bytes).expect("only whole frames");
        frames.push(frame);
        bytes = rest;
    }
    frames
}

struct Scripted(Peer);

impl AsyncRead for Scripted {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        let mut script = self.0.lock();
        script.read_polls += 1;
        if let Some(mut chunk) = script.inbound.pop_front() {
            let n = chunk.len().min(buf.len());
            buf[..n].copy_from_slice(&chunk[..n]);
            if n < chunk.len() {
                script.inbound.push_front(chunk.split_off(n));
            }
            return Poll::Ready(Ok(n));
        }
        if script.eof {
            return Poll::Ready(Ok(0));
        }
        script.read_waker = Some(cx.waker().clone());
        Poll::Pending
    }
}

impl AsyncWrite for Scripted {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        buf: &[u8],
    ) -> Poll<io::Result<usize>> {
        let mut script = self.0.lock();
        if script.fail_writes {
            script.attempted.extend_from_slice(buf);
            return Poll::Ready(Err(io::ErrorKind::BrokenPipe.into()));
        }
        let room = script
            .write_cap
            .map_or(buf.len(), |cap| cap.saturating_sub(script.written.len()));
        let n = room.min(buf.len());
        if n == 0 {
            script.write_held = true;
            script.write_waker = Some(cx.waker().clone());
            return Poll::Pending;
        }
        script.write_held = false;
        script.written.extend_from_slice(&buf[..n]);
        Poll::Ready(Ok(n))
    }

    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}

struct Plain;

impl crate::auth::AuthProvider for Plain {
    fn mechanism(&self) -> ShortString {
        "PLAIN".into()
    }
}

fn encode(frame: &AMQPFrame) -> Vec<u8> {
    gen_frame(frame)(Vec::new().into()).unwrap().into_inner().0
}

/// A frame prefix of type `frame_type` advertising `whole` bytes, and a few
/// payload bytes behind it.
fn prefix(frame_type: u8, whole: u32) -> Vec<u8> {
    let mut bytes = vec![frame_type, 0, 0];
    bytes.extend((whole - 8).to_be_bytes());
    bytes.extend([0; 16]);
    bytes
}

/// A whole METHOD frame of `whole` bytes ending in `end`.
fn whole_frame(whole: u32, end: u8) -> Vec<u8> {
    let mut bytes = vec![1, 0, 0];
    bytes.extend((whole - 8).to_be_bytes());
    bytes.resize(whole as usize - 1, 0);
    bytes.push(end);
    bytes
}

#[track_caller]
fn until(state: impl Fn() -> bool) -> impl Future<Output = ()> {
    let at = std::panic::Location::caller();
    async move {
        tokio::time::timeout(Duration::from_secs(60), async {
            while !state() {
                tokio::time::sleep(Duration::from_millis(1)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("state not reached at {at}"))
    }
}

#[track_caller]
fn ends<T>(future: impl Future<Output = T>) -> impl Future<Output = T> {
    let at = std::panic::Location::caller();
    async move {
        tokio::time::timeout(Duration::from_secs(60), future)
            .await
            .unwrap_or_else(|_| panic!("stalled at {at}"))
    }
}

struct Client {
    peer: Peer,
    status: ConnectionStatus,
    parse_attempts: Arc<AtomicUsize>,
    readable_passes: Arc<AtomicUsize>,
    rpc: crate::internal_rpc::InternalRPCHandle,
    /// The output length once Open was wholly written.
    opened_at: usize,
    driver: ConnectionDriver,
    handshake: tokio::task::JoinHandle<Result<Connection>>,
}

impl Client {
    fn new() -> Self {
        let peer = Peer::default();
        let stream = std::sync::Mutex::new(Some(Scripted(peer.clone())));
        let (driver, conn, channel0) = Connection::from_connector_parts(
            format!("amqp://127.0.0.1/%2f?frame_max={CEILING}")
                .parse()
                .unwrap(),
            Runtime::tokio_current(),
            async move |_, _| Ok(stream.lock().unwrap().take().expect("unexpected redial")),
            ConnectionProperties::default().with_auth_provider(Plain),
        )
        .unwrap();
        let status = conn.status.clone();
        let parse_attempts = conn.configuration.negotiated_config.parse_attempts.clone();
        let readable_passes = conn.configuration.negotiated_config.readable_passes.clone();
        let rpc = conn.internal_rpc.clone();
        let handshake = tokio::spawn(conn.start(channel0));
        Self {
            peer,
            status,
            parse_attempts,
            readable_passes,
            rpc,
            opened_at: 0,
            driver,
            handshake,
        }
    }

    /// Answers the protocol header with Start and waits for StartOk.
    async fn started(&self) {
        until(|| self.peer.written() >= 8).await;
        self.peer
            .send_method(AMQPClass::Connection(connection::AMQPMethod::Start(
                connection::Start {
                    version_major: 0,
                    version_minor: 9,
                    mechanisms: "PLAIN".into(),
                    locales: "en_US".into(),
                    ..Default::default()
                },
            )));
        until(|| self.peer.frames().len() == 1).await;
    }

    fn tune(&self) {
        self.peer
            .send_method(AMQPClass::Connection(connection::AMQPMethod::Tune(
                connection::Tune {
                    channel_max: 8,
                    frame_max: CEILING,
                    heartbeat: 0,
                },
            )));
    }

    /// Start, Tune, and the client's TuneOk and Open wholly written.
    async fn opened(&mut self) {
        self.started().await;
        self.tune();
        until(|| self.peer.frames().len() == 3).await;
        assert!(matches!(
            self.peer.frames()[2],
            AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::Open(_)))
        ));
        self.opened_at = self.peer.written();
    }

    async fn established(mut self) -> (Self, Connection) {
        self.opened().await;
        self.peer
            .send_method(AMQPClass::Connection(connection::AMQPMethod::OpenOk(
                connection::OpenOk {},
            )));
        let connection = ends(&mut self.handshake).await.unwrap().unwrap();
        (self, connection)
    }

    fn parse_attempts(&self) -> usize {
        self.parse_attempts.load(Ordering::Acquire)
    }

    fn readable_passes(&self) -> usize {
        self.readable_passes.load(Ordering::Acquire)
    }

    /// Exactly the frames the client wrote after Open.
    #[track_caller]
    fn after_handshake(&self) -> Vec<AMQPFrame> {
        whole_frames(&self.peer.lock().written[self.opened_at..])
    }

    async fn join(self) {
        self.driver.stop();
        let driver = self.driver;
        let _ = ends(tokio::task::spawn_blocking(move || driver.join()))
            .await
            .unwrap();
    }
}

#[track_caller]
fn assert_frame_too_large(error: &crate::Error, observed: u32) {
    assert!(
        matches!(error.kind(), ErrorKind::FrameTooLarge { maximum, observed: got }
            if (*maximum, *got) == (u64::from(CEILING), u64::from(observed))),
        "{error}"
    );
}

#[track_caller]
fn assert_one_close_501(frames: &[AMQPFrame], observed: u32) {
    let [AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::Close(close)))] =
        frames
    else {
        panic!("expected exactly one Connection.Close, got {frames:?}")
    };
    assert_eq!(close.reply_code, 501);
    assert_eq!(
        close.reply_text.as_str(),
        format!("frame too large: {observed} bytes")
    );
    assert_eq!((close.class_id, close.method_id), (0, 0));
}

async fn ended(status: &ConnectionStatus) -> crate::Error {
    until(|| status.errored()).await;
    status.error().unwrap()
}

/// After OpenOk, each non-header frame type above the ceiling is refused with
/// one Close(501) and ends with the advertised sizes.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_oversized_known_frame_is_answered_with_close_501() {
    for frame_type in [1, 3, 8] {
        let (client, _connection) = Client::new().established().await;
        client.peer.send(prefix(frame_type, CEILING + 1), false);
        let error = ended(&client.status).await;
        assert_frame_too_large(&error, CEILING + 1);
        assert_one_close_501(&client.after_handshake(), CEILING + 1);
        client.join().await;
    }
}

/// The refusal's Close waits for a held writer. Until it is written, a
/// readable wake neither reads nor parses the input behind the prefix.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_refusal_reads_and_parses_nothing_until_its_close_is_written() {
    let (client, _connection) = Client::new().established().await;
    let written = client.peer.written();
    let parsed = client.parse_attempts();
    client.peer.set_write_cap(Some(written));
    client.peer.send(prefix(1, CEILING + 1), false);
    until(|| client.status.rejection().is_some() && client.peer.write_held()).await;
    // The prefix was parsed once, and admitted once.
    assert_eq!(client.parse_attempts(), parsed + 1);
    let read_polls = client.peer.read_polls();
    // More input arrives with spare receive capacity: the read waker the
    // loop saved marks the socket readable, and a whole pass of the loop
    // that applied that readable event finishes with the write still held.
    assert!(client.peer.lock().read_waker.is_some());
    let readable_passes = client.readable_passes();
    client.peer.send(vec![0; 64], false);
    until(|| client.readable_passes() > readable_passes).await;
    assert!(client.peer.write_held());
    assert_eq!(client.peer.read_polls(), read_polls);
    assert_eq!(client.parse_attempts(), parsed + 1);
    assert_eq!(client.peer.written(), written);
    assert!(!client.status.errored());
    client.peer.set_write_cap(None);
    let error = ended(&client.status).await;
    assert_frame_too_large(&error, CEILING + 1);
    assert_one_close_501(&client.after_handshake(), CEILING + 1);
    assert_eq!(client.parse_attempts(), parsed + 1);
    client.join().await;
}

/// The prefix and end of input arrive in one read pass, on both sides of
/// the Open boundary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_prefix_with_end_of_input_keeps_the_boundary() {
    // Established: one Close(501), then the typed end.
    let (client, _connection) = Client::new().established().await;
    client.peer.send(prefix(1, CEILING + 1), true);
    let error = ended(&client.status).await;
    assert_frame_too_large(&error, CEILING + 1);
    assert_one_close_501(&client.after_handshake(), CEILING + 1);
    client.join().await;

    // Open written, before OpenOk: one Close(501), then the typed end.
    let mut client = Client::new();
    client.opened().await;
    client.peer.send(prefix(1, CEILING + 1), true);
    let error = ends(&mut client.handshake).await.unwrap().unwrap_err();
    assert_frame_too_large(&error, CEILING + 1);
    assert_one_close_501(&client.after_handshake(), CEILING + 1);
    client.join().await;

    // In place of Tune, before Open is written: nothing, and the typed end.
    let mut client = Client::new();
    client.started().await;
    let written = client.peer.written();
    client.peer.send(prefix(1, CEILING + 1), true);
    let error = ends(&mut client.handshake).await.unwrap().unwrap_err();
    assert_frame_too_large(&error, CEILING + 1);
    assert!(client.status.rejection().is_none());
    assert_eq!(client.peer.written(), written);
    client.join().await;
}

/// A refusal whose Close write fails still ends with the frame size.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_failed_refusal_write_keeps_the_frame_size_end() {
    let (client, _connection) = Client::new().established().await;
    let written = client.peer.written();
    client.peer.set_write_cap(Some(written));
    client.peer.send(prefix(1, CEILING + 1), false);
    until(|| client.status.rejection().is_some() && client.peer.write_held()).await;
    client.peer.fail_writes();
    let error = ended(&client.status).await;
    assert_frame_too_large(&error, CEILING + 1);
    assert_one_close_501(&whole_frames(&client.peer.lock().attempted), CEILING + 1);
    assert_eq!(client.peer.written(), written);
    client.join().await;
}

/// Stopping the driver while the RPC worker holds the refusal's command,
/// before it has acted on it, retires the handshake with the refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_before_the_worker_acts_on_the_refusal_ends_with_it() {
    let mut client = Client::new();
    client.opened().await;
    let gate = crate::internal_rpc::RejectFrameGate::default();
    *client.rpc.reject_frame_gate.lock().unwrap() = Some(gate.clone());
    client.peer.send(prefix(1, CEILING + 1), false);
    ends(gate.entered.notified()).await;
    // The rejection is reserved and its command is with the worker; no Close
    // was queued or written.
    assert!(client.status.rejection().is_some());
    assert!(!client.handshake.is_finished());
    assert_eq!(client.peer.written(), client.opened_at);
    client.driver.stop();
    let error = ends(&mut client.handshake).await.unwrap().unwrap_err();
    assert_frame_too_large(&error, CEILING + 1);
    assert_frame_too_large(&client.status.error().unwrap(), CEILING + 1);
    assert_eq!(client.peer.written(), client.opened_at);
    gate.release.notify_one();
    client.join().await;
}

/// Stopping the driver while the refusal's Close write is held retires the
/// handshake with the refusal.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_stop_during_a_held_refusal_write_ends_with_the_refusal() {
    let mut client = Client::new();
    client.opened().await;
    client.peer.set_write_cap(Some(client.peer.written()));
    client.peer.send(prefix(1, CEILING + 1), false);
    until(|| client.status.rejection().is_some() && client.peer.write_held()).await;
    assert!(!client.handshake.is_finished());
    client.driver.stop();
    let error = ends(&mut client.handshake).await.unwrap().unwrap_err();
    assert_frame_too_large(&error, CEILING + 1);
    assert_frame_too_large(&client.status.error().unwrap(), CEILING + 1);
    assert_eq!(client.peer.written(), client.opened_at);
    client.join().await;
}

/// A wholly buffered oversized frame with a good end gets Close(501); with
/// a bad end it gets silence.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bad_frame_end_takes_precedence_over_the_size() {
    let (client, _connection) = Client::new().established().await;
    client.peer.send(whole_frame(CEILING + 1, 0xCE), false);
    let error = ended(&client.status).await;
    assert_frame_too_large(&error, CEILING + 1);
    assert_one_close_501(&client.after_handshake(), CEILING + 1);
    client.join().await;

    let (client, _connection) = Client::new().established().await;
    let written = client.peer.written();
    client.peer.send(whole_frame(CEILING + 1, 0), false);
    let error = ended(&client.status).await;
    assert_frame_too_large(&error, CEILING + 1);
    assert!(client.status.rejection().is_none());
    assert_eq!(client.peer.written(), written);
    client.join().await;
}

/// Controls: an in-limit frame with a bad end, and an oversized prefix of an
/// undefined frame type, end silently.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn undefined_types_and_bad_ends_end_silently() {
    let (client, _connection) = Client::new().established().await;
    let written = client.peer.written();
    client.peer.send(whole_frame(64, 0), false);
    let error = ended(&client.status).await;
    assert!(
        matches!(error.kind(), ErrorKind::ParsingError(_)),
        "{error}"
    );
    assert_eq!(client.peer.written(), written);
    client.join().await;

    // The positive case's seven bytes with type 9, in one read.
    let (client, _connection) = Client::new().established().await;
    let written = client.peer.written();
    client
        .peer
        .send(prefix(9, CEILING + 1)[..7].to_vec(), false);
    let error = ended(&client.status).await;
    assert_frame_too_large(&error, CEILING + 1);
    assert!(client.status.rejection().is_none());
    assert_eq!(client.peer.written(), written);
    client.join().await;
}

/// Before Open is wholly written the prefix gets silence; once it is, before
/// OpenOk, one Close(501).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_refusal_starts_once_open_is_wholly_written() {
    // In place of Tune, after StartOk.
    let mut client = Client::new();
    client.started().await;
    let written = client.peer.written();
    client.peer.send(prefix(1, CEILING + 1), false);
    let error = ends(&mut client.handshake).await.unwrap().unwrap_err();
    assert_frame_too_large(&error, CEILING + 1);
    assert!(client.status.rejection().is_none());
    assert_eq!(client.peer.written(), written);
    client.join().await;

    // TuneOk written, Open held at its last byte.
    let mut client = Client::new();
    client.started().await;
    let tune_ok = encode(&AMQPFrame::Method(
        0,
        AMQPClass::Connection(connection::AMQPMethod::TuneOk(connection::TuneOk {
            channel_max: 8,
            frame_max: CEILING,
            heartbeat: 0,
        })),
    ));
    let open = encode(&AMQPFrame::Method(
        0,
        AMQPClass::Connection(connection::AMQPMethod::Open(connection::Open {
            virtual_host: "/".into(),
        })),
    ));
    let held = client.peer.written() + tune_ok.len() + open.len() - 1;
    client.peer.set_write_cap(Some(held));
    client.tune();
    until(|| client.peer.written() == held && client.peer.write_held()).await;
    client.peer.send(prefix(1, CEILING + 1), false);
    let error = ends(&mut client.handshake).await.unwrap().unwrap_err();
    assert_frame_too_large(&error, CEILING + 1);
    assert!(client.status.rejection().is_none());
    assert_eq!(client.peer.written(), held);
    client.join().await;

    // Open wholly written, before OpenOk.
    let mut client = Client::new();
    client.opened().await;
    client.peer.send(prefix(1, CEILING + 1), false);
    let error = ends(&mut client.handshake).await.unwrap().unwrap_err();
    assert_frame_too_large(&error, CEILING + 1);
    assert_one_close_501(&client.after_handshake(), CEILING + 1);
    client.join().await;
}
