#![cfg(feature = "tokio")]
mod support;
use async_rs::Runtime;
use futures_io::{AsyncRead, AsyncWrite};
use lapin::{Connection, ConnectionProperties, auth::AuthProvider};
use std::{
    io,
    pin::Pin,
    sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    task::{Context, Poll},
    time::Duration,
};

struct External;
impl AuthProvider for External {}

struct Probe {
    dropped: Arc<AtomicBool>,
    writes: Arc<AtomicUsize>,
    mode: Mode,
}
#[derive(Clone, Copy)]
enum Mode {
    Pending,
    Eof,
    Write,
}
impl Drop for Probe {
    fn drop(&mut self) {
        self.dropped.store(true, Ordering::SeqCst);
    }
}
impl AsyncRead for Probe {
    fn poll_read(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        _: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        match self.mode {
            Mode::Eof => Poll::Ready(Ok(0)),
            _ => Poll::Pending,
        }
    }
}
impl AsyncWrite for Probe {
    fn poll_write(
        self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.writes.fetch_add(1, Ordering::SeqCst);
        match self.mode {
            Mode::Write => Poll::Ready(Ok(bytes.len())),
            _ => Poll::Pending,
        }
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        panic!("owner must not implicitly close supplied transport")
    }
}
fn probe(mode: Mode) -> (Probe, Arc<AtomicBool>, Arc<AtomicUsize>) {
    let dropped = Arc::new(AtomicBool::new(false));
    let writes = Arc::new(AtomicUsize::new(0));
    (
        Probe {
            dropped: dropped.clone(),
            writes: writes.clone(),
            mode,
        },
        dropped,
        writes,
    )
}

#[tokio::test]
async fn abandoned_native_handshake_completes_to_its_owner_on_stop() {
    let (stream, dropped, writes) = probe(Mode::Write);
    let (owner, handshake) = Connection::from_connector_completion(
        "amqp://invalid.invalid/%2f".parse().unwrap(),
        Runtime::tokio_current(),
        support::once(stream),
        ConnectionProperties::default().with_auth_provider(External),
    )
    .unwrap();
    let (send, recv) = std::sync::mpsc::channel();
    drop(handshake.with_sink(move |result| {
        let _ = send.send(result);
    }));
    until(|| writes.load(Ordering::SeqCst) != 0).await;
    owner.stop();
    until(|| owner.is_finished()).await;
    tokio::task::spawn_blocking(move || owner.join())
        .await
        .unwrap()
        .unwrap();
    assert!(recv.try_recv().unwrap().is_err());
    assert!(recv.try_recv().is_err());
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn immediate_stop_aborts_the_handshake_once_and_releases_the_transport() {
    let (stream, dropped, _) = probe(Mode::Write);
    let (owner, handshake) = Connection::from_connector_completion(
        "amqp://invalid.invalid/%2f".parse().unwrap(),
        Runtime::tokio_current(),
        support::once(stream),
        ConnectionProperties::default().with_auth_provider(External),
    )
    .unwrap();
    let (send, recv) = std::sync::mpsc::channel();
    drop(handshake.with_sink(move |result| {
        let _ = send.send(result);
    }));
    owner.stop();
    until(|| owner.is_finished()).await;
    tokio::task::spawn_blocking(move || owner.join())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(recv.try_recv(), Ok(Err(error)) if matches!(error.kind(), lapin::ErrorKind::IOError(cause) if cause.kind() == io::ErrorKind::ConnectionAborted))
    );
    assert!(recv.try_recv().is_err());
    assert!(dropped.load(Ordering::SeqCst));
}
async fn until(mut check: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(3), async {
        while !check() {
            tokio::task::yield_now().await;
        }
    })
    .await
    .unwrap();
}

#[tokio::test]
async fn stopped_during_connect_releases_transport() {
    let (stream, dropped, writes) = probe(Mode::Pending);
    let entered = Arc::new(AtomicBool::new(false));
    let connecting = entered.clone();
    let (owner, handshake) = Connection::from_connector_completion(
        "amqp://invalid.invalid/%2f".parse().unwrap(),
        Runtime::tokio_current(),
        async move |_, _| {
            // Admission is eager. Stop before this transport reaches the writer.
            let _held = &stream;
            connecting.store(true, Ordering::SeqCst);
            std::future::pending::<lapin::Result<Probe>>().await
        },
        ConnectionProperties::default().with_auth_provider(External),
    )
    .unwrap();
    until(|| entered.load(Ordering::SeqCst)).await;
    owner.stop();
    drop(handshake);
    until(|| owner.is_finished()).await;
    tokio::task::spawn_blocking(move || owner.join())
        .await
        .unwrap()
        .unwrap();
    assert!(dropped.load(Ordering::SeqCst));
    assert_eq!(writes.load(Ordering::SeqCst), 0);
}

#[tokio::test]
async fn blocked_header_write_can_be_canceled_and_joined() {
    let (stream, dropped, writes) = probe(Mode::Pending);
    let (owner, handshake) = Connection::from_connector_completion(
        "amqp://invalid.invalid/%2f".parse().unwrap(),
        Runtime::tokio_current(),
        support::once(stream),
        ConnectionProperties::default().with_auth_provider(External),
    )
    .unwrap();
    let handshake = tokio::spawn(handshake);
    until(|| writes.load(Ordering::SeqCst) != 0).await;
    owner.stop();
    until(|| owner.is_finished()).await;
    assert!(
        tokio::time::timeout(Duration::from_secs(3), handshake)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    tokio::task::spawn_blocking(move || owner.join())
        .await
        .unwrap()
        .unwrap();
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn dropping_owner_stops_pending_server_reply() {
    let (stream, dropped, writes) = probe(Mode::Write);
    let (owner, handshake) = Connection::from_connector_completion(
        "amqp://invalid.invalid/%2f".parse().unwrap(),
        Runtime::tokio_current(),
        support::once(stream),
        ConnectionProperties::default().with_auth_provider(External),
    )
    .unwrap();
    let handshake = tokio::spawn(handshake);
    until(|| writes.load(Ordering::SeqCst) != 0).await;
    drop(owner);
    until(|| dropped.load(Ordering::SeqCst)).await;
    assert!(
        tokio::time::timeout(Duration::from_secs(3), handshake)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
}

#[tokio::test]
async fn eof_does_not_retry_supplied_transport() {
    let (stream, dropped, _) = probe(Mode::Eof);
    let (owner, handshake) = Connection::from_connector_completion(
        "amqp://invalid.invalid/%2f".parse().unwrap(),
        Runtime::tokio_current(),
        support::once(stream),
        ConnectionProperties::default().with_auth_provider(External),
    )
    .unwrap();
    assert!(
        tokio::time::timeout(Duration::from_secs(3), handshake)
            .await
            .unwrap()
            .is_err()
    );
    until(|| owner.is_finished()).await;
    let _ = tokio::task::spawn_blocking(move || owner.join())
        .await
        .unwrap();
    assert!(dropped.load(Ordering::SeqCst));
}

#[tokio::test]
async fn rejects_implicit_authentication_and_refresh_before_io() {
    struct Expiring;
    impl AuthProvider for Expiring {
        fn valid_for(&self) -> Option<Duration> {
            Some(Duration::from_secs(60))
        }
    }
    for options in [
        ConnectionProperties::default(),
        ConnectionProperties::default().with_auth_provider(Expiring),
    ] {
        let (stream, dropped, writes) = probe(Mode::Write);
        assert!(
            Connection::from_connector_completion(
                "amqp://invalid.invalid/%2f".parse().unwrap(),
                Runtime::tokio_current(),
                support::once(stream),
                options
            )
            .is_err()
        );
        assert!(dropped.load(Ordering::SeqCst));
        assert_eq!(writes.load(Ordering::SeqCst), 0);
    }
}

struct StartStream {
    bytes: io::Cursor<Vec<u8>>,
    header_sent: bool,
    read_waker: Option<std::task::Waker>,
    eof_after_start: bool,
    close_observed: Option<Arc<AtomicBool>>,
    written: Arc<AtomicUsize>,
}
impl StartStream {
    fn new() -> Self {
        Self::offer("EXTERNAL", "en_US")
    }
    fn offer(mechanisms: &str, locales: &str) -> Self {
        use amq_protocol::{
            frame::{AMQPFrame, gen_frame},
            protocol::{AMQPClass, connection},
        };
        let frame = AMQPFrame::Method(
            0,
            AMQPClass::Connection(connection::AMQPMethod::Start(connection::Start {
                version_major: 0,
                version_minor: 9,
                mechanisms: mechanisms.into(),
                locales: locales.into(),
                ..Default::default()
            })),
        );
        Self {
            bytes: io::Cursor::new(gen_frame(&frame)(Vec::new().into()).unwrap().into_inner().0),
            header_sent: false,
            read_waker: None,
            eof_after_start: false,
            close_observed: None,
            written: Arc::default(),
        }
    }
}
impl AsyncRead for StartStream {
    fn poll_read(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
        bytes: &mut [u8],
    ) -> Poll<io::Result<usize>> {
        self.read_waker = Some(cx.waker().clone());
        if !self.header_sent {
            return Poll::Pending;
        }
        if self.bytes.position() == self.bytes.get_ref().len() as u64 {
            return if self.eof_after_start
                && self
                    .close_observed
                    .as_ref()
                    .is_none_or(|seen| seen.load(Ordering::Acquire))
            {
                Poll::Ready(Ok(0))
            } else {
                Poll::Pending
            };
        }
        Poll::Ready(io::Read::read(&mut self.bytes, bytes))
    }
}
impl AsyncWrite for StartStream {
    fn poll_write(
        mut self: Pin<&mut Self>,
        _: &mut Context<'_>,
        bytes: &[u8],
    ) -> Poll<io::Result<usize>> {
        self.header_sent = true;
        self.written.fetch_add(bytes.len(), Ordering::SeqCst);
        if let Some(waker) = self.read_waker.take() {
            waker.wake();
        }
        Poll::Ready(Ok(bytes.len()))
    }
    fn poll_flush(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
    fn poll_close(self: Pin<&mut Self>, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }
}
struct PendingAuth {
    entered: Arc<AtomicBool>,
    dropped: Arc<AtomicBool>,
}
impl AuthProvider for PendingAuth {
    fn auth_starter(&self) -> Result<lapin::types::LongString, String> {
        panic!("async provider must be used")
    }
    fn auth_starter_async(
        &self,
    ) -> Pin<
        Box<dyn std::future::Future<Output = Result<lapin::types::LongString, String>> + Send + '_>,
    > {
        Box::pin(async move {
            struct OnDrop(Arc<AtomicBool>);
            impl Drop for OnDrop {
                fn drop(&mut self) {
                    self.0.store(true, Ordering::SeqCst);
                }
            }
            let _guard = OnDrop(self.dropped.clone());
            self.entered.store(true, Ordering::SeqCst);
            std::future::pending().await
        })
    }
}
#[tokio::test]
async fn canceled_async_authentication_rejects_handshake_and_drains_resources() {
    let entered = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let options = ConnectionProperties::default().with_auth_provider(PendingAuth {
        entered: entered.clone(),
        dropped: dropped.clone(),
    });
    let (owner, handshake) = Connection::from_connector_completion(
        "amqp://invalid.invalid/%2f".parse().unwrap(),
        Runtime::tokio_current(),
        support::once(StartStream::new()),
        options,
    )
    .unwrap();
    let handshake = tokio::spawn(handshake);
    until(|| entered.load(Ordering::SeqCst)).await;
    owner.stop();
    until(|| owner.is_finished()).await;
    assert!(dropped.load(Ordering::SeqCst));
    assert!(
        tokio::time::timeout(Duration::from_secs(3), handshake)
            .await
            .unwrap()
            .unwrap()
            .is_err()
    );
    tokio::task::spawn_blocking(move || owner.join())
        .await
        .unwrap()
        .unwrap();
}
struct FailedAuth;
impl AuthProvider for FailedAuth {
    fn auth_starter(&self) -> Result<lapin::types::LongString, String> {
        Err("fixture authentication failed".into())
    }
}
#[tokio::test]
async fn authentication_failure_resolves_waiter_without_waiting_for_server() {
    let (owner, handshake) = Connection::from_connector_completion(
        "amqp://invalid.invalid/%2f".parse().unwrap(),
        Runtime::tokio_current(),
        support::once(StartStream::new()),
        ConnectionProperties::default().with_auth_provider(FailedAuth),
    )
    .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(3), handshake)
        .await
        .unwrap()
        .unwrap_err();
    assert_eq!(error.to_string(), "failure during authentication");
    assert!(!format!("{error:?}").contains("fixture authentication failed"));
    assert!(matches!(
        error.kind(),
        lapin::ErrorKind::AuthProviderError(_)
    ));
    owner.stop();
    until(|| owner.is_finished()).await;
    let _ = tokio::task::spawn_blocking(move || owner.join())
        .await
        .unwrap();
}

/// A Start mismatch must be settled before asking for a PLAIN response.
struct UnofferedAuth;
impl AuthProvider for UnofferedAuth {
    fn mechanism(&self) -> lapin::types::ShortString {
        "PLAIN".into()
    }
    fn auth_starter(&self) -> Result<lapin::types::LongString, String> {
        panic!("an incompatible offer must not start authentication")
    }
}
#[tokio::test]
async fn an_unoffered_mechanism_fails_the_handshake_before_start_ok() {
    refused_offer("EXTERNAL", "en_US", true).await;
}

#[tokio::test]
async fn start_requires_space_delimited_mechanism_and_locale_before_authentication() {
    refused_offer("EXTERNAL\tPLAIN", "en_US", true).await;
    refused_offer("EXTERNAL\u{a0}PLAIN", "en_US", true).await;
    refused_offer("EXTERNAL  PLAIN", "fr_FR", false).await;
    refused_offer("PLAIN", "fr_FR\ten_US", false).await;
}

async fn refused_offer(mechanisms: &str, locales: &str, missing_mechanism: bool) {
    let stream = StartStream::offer(mechanisms, locales);
    let written = stream.written.clone();
    let (owner, handshake) = Connection::from_connector_completion(
        "amqp://invalid.invalid/%2f".parse().unwrap(),
        Runtime::tokio_current(),
        support::once(stream),
        ConnectionProperties::default().with_auth_provider(UnofferedAuth),
    )
    .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(3), handshake)
        .await
        .unwrap()
        .unwrap_err();
    let offered = Arc::new(lapin::protocol::connection::Start {
        version_major: 0,
        version_minor: 9,
        mechanisms: mechanisms.into(),
        locales: locales.into(),
        ..Default::default()
    });
    let (kind, message) = if missing_mechanism {
        (
            lapin::ErrorKind::UnsupportedMechanism {
                mechanism: "PLAIN".into(),
                offered,
            },
            "the server does not offer SASL mechanism PLAIN",
        )
    } else {
        (
            lapin::ErrorKind::UnsupportedLocale {
                locale: "en_US".into(),
                offered,
            },
            "the server does not offer locale en_US",
        )
    };
    assert_eq!(error, lapin::Error::from(kind));
    assert_eq!(error.to_string(), message);
    assert!(!error.can_be_recovered());
    owner.stop();
    until(|| owner.is_finished()).await;
    let _ = tokio::task::spawn_blocking(move || owner.join())
        .await
        .unwrap();
    // Only the protocol header was written: no Start-Ok.
    assert_eq!(written.load(Ordering::SeqCst), 8);
}

#[tokio::test]
async fn eof_during_authentication_ends_handshake_without_explicit_stop() {
    let entered = Arc::new(AtomicBool::new(false));
    let dropped = Arc::new(AtomicBool::new(false));
    let mut stream = StartStream::new();
    stream.eof_after_start = true;
    let (owner, handshake) = Connection::from_connector_completion(
        "amqp://invalid.invalid/%2f".parse().unwrap(),
        Runtime::tokio_current(),
        support::once(stream),
        ConnectionProperties::default().with_auth_provider(PendingAuth { entered, dropped }),
    )
    .unwrap();
    let error = tokio::time::timeout(Duration::from_secs(3), handshake)
        .await
        .unwrap()
        .unwrap_err();
    assert!(matches!(error.kind(), lapin::ErrorKind::IOError(cause)
        if cause.kind() == io::ErrorKind::UnexpectedEof));
    until(|| owner.is_finished()).await;
    let _ = tokio::task::spawn_blocking(move || owner.join())
        .await
        .unwrap();
}

#[tokio::test]
async fn close_during_async_authentication_retains_peer_facts() {
    use amq_protocol::{
        frame::{AMQPFrame, gen_frame},
        protocol::{AMQPClass, channel, connection},
    };
    struct CloseSeen(Arc<AtomicBool>);
    impl lapin::RemoteCloseObserver for CloseSeen {
        fn received(
            &self,
            close: &lapin::RemoteClose,
            accepted: bool,
        ) -> Option<Box<dyn std::error::Error + Send + Sync>> {
            if accepted
                && matches!(close, lapin::RemoteClose::Connection(close) if close.reply_code == 403)
            {
                self.0.store(true, Ordering::Release);
            }
            None
        }
    }
    for eof_after_start in [false, true] {
        for route in 0..3 {
            let close = connection::Close {
                reply_code: 403,
                reply_text: "private peer text".into(),
                class_id: 0,
                method_id: 0,
            };
            let (id, method, expected) = match route {
                0 | 1 => (
                    if route == 0 { 0 } else { 7 },
                    AMQPClass::Connection(connection::AMQPMethod::Close(close.clone())),
                    lapin::RemoteClose::Connection(close),
                ),
                _ => {
                    let close = channel::Close {
                        reply_code: close.reply_code,
                        reply_text: close.reply_text,
                        class_id: close.class_id,
                        method_id: close.method_id,
                    };
                    (
                        7,
                        AMQPClass::Channel(channel::AMQPMethod::Close(close.clone())),
                        lapin::RemoteClose::Channel(close),
                    )
                }
            };
            let mut stream = StartStream::new();
            stream.eof_after_start = eof_after_start;
            let observed = Arc::new(AtomicBool::new(false));
            // This arm claims a received peer Close, then EOF during auth.
            // Do not let an eager EOF overtake parsing the supplied Close bytes.
            if route == 0 {
                stream.close_observed = Some(observed.clone());
            }
            let mut properties = ConnectionProperties::default().with_auth_provider(PendingAuth {
                entered: Arc::new(AtomicBool::new(false)),
                dropped: Arc::new(AtomicBool::new(false)),
            });
            if route == 0 {
                properties = properties.with_remote_close_observer(Arc::new(CloseSeen(observed)));
            }
            // The codec encodes only valid frames; route 1 names channel 7
            // for a connection method, so the header is rewritten after it.
            let valid = if method.is_channel0_only() { 0 } else { 1 };
            let frame = AMQPFrame::Method(valid, method);
            let mut bytes = gen_frame(&frame)(Vec::new().into()).unwrap().into_inner().0;
            bytes[1..3].copy_from_slice(&u16::to_be_bytes(id));
            stream.bytes.get_mut().extend(bytes);
            let (owner, handshake) = Connection::from_connector_completion(
                "amqp://invalid.invalid/%2f".parse().unwrap(),
                Runtime::tokio_current(),
                support::once(stream),
                properties,
            )
            .unwrap();
            let result = tokio::time::timeout(Duration::from_secs(10), handshake).await;
            until(|| owner.is_finished()).await;
            let driver = tokio::task::spawn_blocking(move || owner.join())
                .await
                .unwrap()
                .unwrap_err();
            let handshake = result.unwrap().unwrap_err();
            match route {
                0 => {
                    for end in [&handshake, &driver] {
                        assert!(
                            matches!(end.kind(), lapin::ErrorKind::ProtocolError(error)
                        if error.get_id() == 403),
                            "accepted Close, eof={eof_after_start}, end={end:?}"
                        );
                    }
                }
                1 => {
                    for end in [&handshake, &driver] {
                        assert!(
                            matches!(end.kind(), lapin::ErrorKind::ProtocolViolation(error)
                        if error.get_id() == 503),
                            "misrouted Close, eof={eof_after_start}, end={end:?}"
                        );
                        assert!(matches!(
                            end.rejected_frame(),
                            Some(lapin::RejectedFrame::Method {
                                channel: 7,
                                class_id: 10,
                                method_id: 50,
                                ..
                            })
                        ));
                    }
                }
                _ => {
                    assert!(matches!(handshake.kind(), lapin::ErrorKind::IOError(cause)
                        if cause.kind() == io::ErrorKind::ConnectionAborted));
                    assert!(matches!(driver.kind(), lapin::ErrorKind::InvalidChannel(7)));
                }
            }
            assert_eq!(
                (handshake.remote_close(), driver.remote_close()),
                (Some(&expected), Some(&expected)),
                "handshake and driver errors"
            );
        }
    }
}
