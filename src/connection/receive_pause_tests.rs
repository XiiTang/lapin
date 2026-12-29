//! A full receive budget or event queue pauses reading until the program
//! takes what it holds (Boundless ADR-0192): nothing is refused, and reading
//! resumes with no heartbeat or other input to wake it.
use crate::{Connection, ConnectionProperties, ReceiveLimits};
use amq_protocol::{
    frame::{AMQPContentHeader, AMQPFrame, gen_frame, parse_frame},
    protocol::{AMQPClass, basic, channel, connection},
};
use async_rs::Runtime;
use futures_lite::StreamExt;
use std::{future::Future, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

async fn ends<T>(future: impl Future<Output = T>) -> T {
    tokio::time::timeout(Duration::from_secs(60), future)
        .await
        .expect("owned peer stalled")
}

fn cancel(
    channel: &crate::Channel,
    consumer: &crate::Consumer,
) -> (
    bool,
    tokio::sync::oneshot::Receiver<crate::Result<Option<()>>>,
) {
    let (answer, receipt) = tokio::sync::oneshot::channel();
    let issued = channel.observe_consumer_cancel(consumer, move |result, _| {
        let _ = answer.send(result);
    });
    (issued, receipt)
}
/// Waits for a state the connection reaches on its I/O thread.
async fn until(state: impl Fn() -> bool) {
    ends(async {
        while !state() {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    })
    .await;
}
async fn write(stream: &mut TcpStream, frame: AMQPFrame) {
    let bytes = gen_frame(&frame)(Vec::new().into()).unwrap().into_inner().0;
    stream.write_all(&bytes).await.unwrap();
}
async fn send(stream: &mut TcpStream, id: u16, method: AMQPClass) {
    write(stream, AMQPFrame::Method(id, method)).await;
}
async fn read(stream: &mut TcpStream) -> AMQPFrame {
    let mut header = [0; 7];
    stream.read_exact(&mut header).await.unwrap();
    let n = u32::from_be_bytes(header[3..].try_into().unwrap()) as usize;
    assert!(n <= 8192);
    let mut bytes = header.to_vec();
    bytes.resize(n + 8, 0);
    stream.read_exact(&mut bytes[7..]).await.unwrap();
    let (rest, frame) = parse_frame(bytes.as_slice()).unwrap();
    assert!(rest.is_empty());
    frame
}
/// An established connection with heartbeats off and channel 1 open.
async fn established(listener: TcpListener) -> TcpStream {
    let (mut stream, _) = listener.accept().await.unwrap();
    let mut header = [0; 8];
    stream.read_exact(&mut header).await.unwrap();
    assert_eq!(&header, b"AMQP\0\0\x09\x01");
    send(
        &mut stream,
        0,
        AMQPClass::Connection(connection::AMQPMethod::Start(connection::Start {
            version_major: 0,
            version_minor: 9,
            mechanisms: "PLAIN".into(),
            locales: "en_US".into(),
            ..Default::default()
        })),
    )
    .await;
    assert!(matches!(
        read(&mut stream).await,
        AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::StartOk(_)))
    ));
    send(
        &mut stream,
        0,
        AMQPClass::Connection(connection::AMQPMethod::Tune(connection::Tune {
            channel_max: 8,
            frame_max: 8192,
            heartbeat: 0,
        })),
    )
    .await;
    assert!(matches!(
        read(&mut stream).await,
        AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::TuneOk(_)))
    ));
    assert!(matches!(
        read(&mut stream).await,
        AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::Open(_)))
    ));
    send(
        &mut stream,
        0,
        AMQPClass::Connection(connection::AMQPMethod::OpenOk(connection::OpenOk {})),
    )
    .await;
    stream
}
/// Answers the client's Connection.Close, whatever it sent before it.
async fn close(stream: &mut TcpStream) {
    while !matches!(
        read(stream).await,
        AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::Close(_)))
    ) {}
    send(
        stream,
        0,
        AMQPClass::Connection(connection::AMQPMethod::CloseOk(connection::CloseOk {})),
    )
    .await;
}
async fn open_channel(stream: &mut TcpStream) {
    assert!(matches!(
        read(stream).await,
        AMQPFrame::Method(1, AMQPClass::Channel(channel::AMQPMethod::Open(_)))
    ));
    send(
        stream,
        1,
        AMQPClass::Channel(channel::AMQPMethod::OpenOk(channel::OpenOk {})),
    )
    .await;
}
async fn connect(address: std::net::SocketAddr, limits: Option<ReceiveLimits>) -> Connection {
    let mut options = ConnectionProperties::default().configure_backoff(|b| b.with_max_times(0));
    if let Some(limits) = limits {
        options = options.with_receive_limits(limits);
    }
    ends(Connection::connect_with_runtime(
        &format!("amqp://{address}/%2f"),
        options,
        Runtime::tokio_current(),
    ))
    .await
    .unwrap()
}

/// A delivery header with no room waits for it: dropping a delivery frees
/// room and wakes reading, and an RPC reply read behind the held header,
/// across the loop's later passes, arrives after it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_delivery_header_resumes_once_a_delivery_is_dropped() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (qos_seen, qos_read) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener).await;
        open_channel(&mut stream).await;
        let AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::Consume(consume))) =
            read(&mut stream).await
        else {
            panic!("Basic.Consume expected")
        };
        send(
            &mut stream,
            1,
            AMQPClass::Basic(basic::AMQPMethod::ConsumeOk(basic::ConsumeOk {
                consumer_tag: consume.consumer_tag.clone(),
            })),
        )
        .await;
        for tag in 1..=3u8 {
            send(
                &mut stream,
                1,
                AMQPClass::Basic(basic::AMQPMethod::Deliver(basic::Deliver {
                    consumer_tag: consume.consumer_tag.clone(),
                    delivery_tag: u64::from(tag),
                    redelivered: false,
                    exchange: "".into(),
                    routing_key: "held".into(),
                })),
            )
            .await;
            write(
                &mut stream,
                AMQPFrame::Header(
                    1,
                    AMQPContentHeader {
                        class_id: 60,
                        body_size: 1,
                        properties: Default::default(),
                    },
                ),
            )
            .await;
            write(&mut stream, AMQPFrame::Body(1, vec![tag])).await;
        }
        assert!(matches!(
            read(&mut stream).await,
            AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::Qos(_)))
        ));
        qos_seen.send(()).unwrap();
        send(
            &mut stream,
            1,
            AMQPClass::Basic(basic::AMQPMethod::QosOk(basic::QosOk {})),
        )
        .await;
        close(&mut stream).await;
    });
    let connection = connect(
        address,
        Some(ReceiveLimits {
            message_bytes: 1,
            retained_bytes: 2,
            retained_messages: 2,
        }),
    )
    .await;
    let channel = ends(connection.create_channel()).await.unwrap();
    let mut consumer = ends(channel.basic_consume(
        "held".into(),
        "pause".into(),
        Default::default(),
        Default::default(),
    ))
    .await
    .unwrap();
    // Both deliveries keep their reservations: the third header has no room.
    let first = ends(consumer.next()).await.unwrap().unwrap();
    let second = ends(consumer.next()).await.unwrap().unwrap();
    assert_eq!(
        (first.data.as_slice(), second.data.as_slice()),
        (&[1][..], &[2][..])
    );
    let budget = connection
        .configuration
        .negotiated_config
        .budget
        .clone()
        .unwrap();
    until(|| budget.waiting()).await;
    // A write and later loop passes leave the held header waiting.
    let qos = tokio::spawn({
        let channel = channel.clone();
        async move { channel.basic_qos(1, Default::default()).await }
    });
    ends(qos_read).await.unwrap();
    assert!(budget.waiting());
    assert!(connection.status().connected());
    drop(first);
    let third = ends(consumer.next()).await.unwrap().unwrap();
    assert_eq!(third.data, [3]);
    ends(qos).await.unwrap().unwrap();
    assert!(connection.status().connected());
    drop((second, third));
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}

// OpenOk resolves connect before dispatching Connected. Only the first
// read can race that event into an otherwise empty listener.
async fn expect_unblocked(
    events: &mut (impl futures_lite::Stream<Item = crate::Event> + Unpin),
    first: bool,
) {
    let mut event = events.next().await.unwrap();
    if first && matches!(event, crate::Event::Connected) {
        event = events.next().await.unwrap();
    }
    assert!(
        matches!(event, crate::Event::ConnectionUnblocked),
        "expected Unblocked, got {event:?}"
    );
}

/// A connection event that finds the event queue full is held, not an
/// overflow: reading the first queued event moves it in and wakes reading,
/// and every event arrives in order before the reply read behind them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_held_event_resumes_reading_once_an_event_is_read() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (unblocked, sent) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener).await;
        assert!(matches!(
            read(&mut stream).await,
            AMQPFrame::Method(1, AMQPClass::Channel(channel::AMQPMethod::Open(_)))
        ));
        for _ in 0..70 {
            send(
                &mut stream,
                0,
                AMQPClass::Connection(connection::AMQPMethod::Unblocked(connection::Unblocked {})),
            )
            .await;
        }
        send(
            &mut stream,
            1,
            AMQPClass::Channel(channel::AMQPMethod::OpenOk(channel::OpenOk {})),
        )
        .await;
        unblocked.send(()).unwrap();
        close(&mut stream).await;
    });
    let connection = connect(address, None).await;
    let mut events = Box::pin(connection.events_listener());
    let (opened, ()) = ends(async {
        tokio::join!(connection.create_channel(), async {
            sent.await.unwrap();
            // The 65th event waits in the held slot: no overflow is queued.
            until(|| connection.events.held()).await;
            for index in 0..70 {
                expect_unblocked(&mut events, index == 0).await;
            }
        })
    })
    .await;
    let _channel = opened.unwrap();
    assert!(connection.status().connected());
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}

/// A release that comes while the I/O loop runs, so its wake is consumed by
/// the loop's next notification poll, still resumes reading: the loop checks
/// what the pause left before it sleeps. Nothing else arrives to wake it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_release_whose_wake_the_loop_consumed_resumes_a_held_header() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener).await;
        open_channel(&mut stream).await;
        let AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::Consume(consume))) =
            read(&mut stream).await
        else {
            panic!("Basic.Consume expected")
        };
        let mut bytes = Vec::new();
        let mut frame = |frame: AMQPFrame| {
            bytes.extend(gen_frame(&frame)(Vec::new().into()).unwrap().into_inner().0)
        };
        frame(AMQPFrame::Method(
            1,
            AMQPClass::Basic(basic::AMQPMethod::ConsumeOk(basic::ConsumeOk {
                consumer_tag: consume.consumer_tag.clone(),
            })),
        ));
        for tag in 1..=3u8 {
            frame(AMQPFrame::Method(
                1,
                AMQPClass::Basic(basic::AMQPMethod::Deliver(basic::Deliver {
                    consumer_tag: consume.consumer_tag.clone(),
                    delivery_tag: u64::from(tag),
                    redelivered: false,
                    exchange: "".into(),
                    routing_key: "held".into(),
                })),
            ));
            frame(AMQPFrame::Header(
                1,
                AMQPContentHeader {
                    class_id: 60,
                    body_size: 1,
                    properties: Default::default(),
                },
            ));
            frame(AMQPFrame::Body(1, vec![tag]));
        }
        // One write: the loop reads it all before it holds the third header.
        stream.write_all(&bytes).await.unwrap();
        close(&mut stream).await;
    });
    let connection = connect(
        address,
        Some(ReceiveLimits {
            message_bytes: 1,
            retained_bytes: 2,
            retained_messages: 2,
        }),
    )
    .await;
    let gate = connection.events.hold_next_paused_pass();
    let channel = ends(connection.create_channel()).await.unwrap();
    let mut consumer = ends(channel.basic_consume(
        "held".into(),
        "pause".into(),
        Default::default(),
        Default::default(),
    ))
    .await
    .unwrap();
    let first = ends(consumer.next()).await.unwrap().unwrap();
    let second = ends(consumer.next()).await.unwrap().unwrap();
    // The loop ended the pass that held the third header; its next pass
    // polls the wake this release sends.
    until(|| gate.entered()).await;
    drop(first);
    gate.release();
    let third = ends(consumer.next()).await.unwrap().unwrap();
    assert_eq!(third.data, [3]);
    assert!(connection.status().connected());
    drop((second, third));
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}

/// The same for a held event: once the program reads an event, the frames
/// the loop already read behind the held one are parsed, though the socket
/// has nothing more to read.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_whose_wake_the_loop_consumed_resumes_parsing_behind_a_held_event() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener).await;
        assert!(matches!(
            read(&mut stream).await,
            AMQPFrame::Method(1, AMQPClass::Channel(channel::AMQPMethod::Open(_)))
        ));
        let mut bytes = Vec::new();
        let mut frame = |frame: AMQPFrame| {
            bytes.extend(gen_frame(&frame)(Vec::new().into()).unwrap().into_inner().0)
        };
        for _ in 0..70 {
            frame(AMQPFrame::Method(
                0,
                AMQPClass::Connection(connection::AMQPMethod::Unblocked(connection::Unblocked {})),
            ));
        }
        frame(AMQPFrame::Method(
            1,
            AMQPClass::Channel(channel::AMQPMethod::OpenOk(channel::OpenOk {})),
        ));
        // One write: the frames behind the held event are already read.
        stream.write_all(&bytes).await.unwrap();
        close(&mut stream).await;
    });
    let connection = connect(address, None).await;
    let mut events = Box::pin(connection.events_listener());
    let gate = connection.events.hold_next_paused_pass();
    let (opened, ()) = ends(async {
        tokio::join!(connection.create_channel(), async {
            until(|| gate.entered() && connection.events.held()).await;
            expect_unblocked(&mut events, true).await;
            gate.release();
            for _ in 1..70 {
                expect_unblocked(&mut events, false).await;
            }
        })
    })
    .await;
    let _channel = opened.unwrap();
    assert!(connection.status().connected());
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}

/// The program reads an event after parsing stopped for the held one but
/// before the loop recorded that pause, and the loop's next notification
/// poll takes the wake: the frames already read behind it are still parsed.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_read_before_the_pause_is_recorded_still_resumes_parsing() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener).await;
        assert!(matches!(
            read(&mut stream).await,
            AMQPFrame::Method(1, AMQPClass::Channel(channel::AMQPMethod::Open(_)))
        ));
        let mut bytes = Vec::new();
        let mut frame = |frame: AMQPFrame| {
            bytes.extend(gen_frame(&frame)(Vec::new().into()).unwrap().into_inner().0)
        };
        for _ in 0..70 {
            frame(AMQPFrame::Method(
                0,
                AMQPClass::Connection(connection::AMQPMethod::Unblocked(connection::Unblocked {})),
            ));
        }
        frame(AMQPFrame::Method(
            1,
            AMQPClass::Channel(channel::AMQPMethod::OpenOk(channel::OpenOk {})),
        ));
        // One write: the frames behind the held event are already read.
        stream.write_all(&bytes).await.unwrap();
        close(&mut stream).await;
    });
    let connection = connect(address, None).await;
    let mut events = Box::pin(connection.events_listener());
    let gate = connection.events.hold_next_parse_stop();
    let (opened, ()) = ends(async {
        tokio::join!(connection.create_channel(), async {
            until(|| gate.entered()).await;
            assert!(connection.events.held());
            expect_unblocked(&mut events, true).await;
            assert!(
                !connection.events.held(),
                "the read moved the held event in"
            );
            gate.release();
            for _ in 1..70 {
                expect_unblocked(&mut events, false).await;
            }
        })
    })
    .await;
    let _channel = opened.unwrap();
    assert!(connection.status().connected());
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}

async fn grant(stream: &mut TcpStream) -> crate::types::ShortString {
    let AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::Consume(consume))) =
        read(stream).await
    else {
        panic!("expected Basic.Consume");
    };
    send(
        stream,
        1,
        AMQPClass::Basic(basic::AMQPMethod::ConsumeOk(basic::ConsumeOk {
            consumer_tag: consume.consumer_tag.clone(),
        })),
    )
    .await;
    consume.consumer_tag
}

async fn delivery(stream: &mut TcpStream, consumer_tag: crate::types::ShortString, tag: u8) {
    send(
        stream,
        1,
        AMQPClass::Basic(basic::AMQPMethod::Deliver(basic::Deliver {
            consumer_tag,
            delivery_tag: u64::from(tag),
            ..Default::default()
        })),
    )
    .await;
    write(
        stream,
        AMQPFrame::Header(
            1,
            AMQPContentHeader {
                class_id: 60,
                body_size: 1,
                properties: Default::default(),
            },
        ),
    )
    .await;
    write(stream, AMQPFrame::Body(1, vec![tag])).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn abandonment_resumes_a_held_header_without_releasing_a_reservation() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener).await;
        open_channel(&mut stream).await;
        let healthy = grant(&mut stream).await;
        let abandoned = grant(&mut stream).await;
        delivery(&mut stream, healthy, 1).await;
        delivery(&mut stream, abandoned.clone(), 2).await;
        let AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::Cancel(cancel))) =
            read(&mut stream).await
        else {
            panic!("expected Basic.Cancel");
        };
        assert_eq!(cancel.consumer_tag, abandoned);
        send(
            &mut stream,
            1,
            AMQPClass::Basic(basic::AMQPMethod::CancelOk(basic::CancelOk {
                consumer_tag: abandoned,
            })),
        )
        .await;
        close(&mut stream).await;
    });
    let connection = connect(
        address,
        Some(ReceiveLimits {
            message_bytes: 1,
            retained_bytes: 1,
            retained_messages: 1,
        }),
    )
    .await;
    let channel = ends(connection.create_channel()).await.unwrap();
    let mut healthy = ends(channel.basic_consume(
        "q".into(),
        "healthy".into(),
        Default::default(),
        Default::default(),
    ))
    .await
    .unwrap();
    let abandoned = ends(channel.basic_consume(
        "q".into(),
        "abandoned".into(),
        Default::default(),
        Default::default(),
    ))
    .await
    .unwrap();
    let held = ends(healthy.next()).await.unwrap().unwrap();
    until(|| {
        connection
            .configuration
            .negotiated_config
            .budget
            .as_ref()
            .unwrap()
            .waiting()
    })
    .await;
    abandoned.abandon_deliveries();
    let (issued, receipt) = cancel(&channel, &abandoned);
    assert!(issued);
    assert_eq!(ends(receipt).await.unwrap().unwrap(), Some(()));
    assert!(abandoned.is_retired());
    assert_eq!(held.data, [1]);
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retirement_sink_follows_the_original_cancel_across_tag_reuse() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (delivered, retire) = tokio::sync::oneshot::channel();
    let (replacement_cancel_ack, acknowledgement) = tokio::sync::oneshot::channel();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener).await;
        open_channel(&mut stream).await;
        let old = grant(&mut stream).await;
        let AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::Cancel(cancel))) =
            read(&mut stream).await
        else {
            panic!("expected one Basic.Cancel");
        };
        assert_eq!(cancel.consumer_tag, old);
        send(
            &mut stream,
            1,
            AMQPClass::Basic(basic::AMQPMethod::Cancel(basic::Cancel {
                consumer_tag: old.clone(),
                nowait: false,
            })),
        )
        .await;
        // Accept both the peer acknowledgement and the unrelated Consume
        // regardless of their wire order.
        let mut replacement = false;
        let mut acknowledged = false;
        while !replacement || !acknowledged {
            match read(&mut stream).await {
                AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::CancelOk(ok))) => {
                    assert_eq!(ok.consumer_tag, old);
                    assert!(!acknowledged);
                    acknowledged = true;
                }
                AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::Consume(consume))) => {
                    assert_eq!(consume.consumer_tag, old);
                    assert!(!replacement);
                    send(
                        &mut stream,
                        1,
                        AMQPClass::Basic(basic::AMQPMethod::ConsumeOk(basic::ConsumeOk {
                            consumer_tag: old.clone(),
                        })),
                    )
                    .await;
                    replacement = true;
                }
                frame => panic!("unexpected frame {frame:?}"),
            }
        }
        send(
            &mut stream,
            1,
            AMQPClass::Basic(basic::AMQPMethod::CancelOk(basic::CancelOk {
                consumer_tag: old.clone(),
            })),
        )
        .await;
        delivery(&mut stream, old.clone(), 7).await;
        retire.await.unwrap();
        send(
            &mut stream,
            1,
            AMQPClass::Basic(basic::AMQPMethod::Cancel(basic::Cancel {
                consumer_tag: old.clone(),
                nowait: false,
            })),
        )
        .await;
        assert!(matches!(read(&mut stream).await,
            AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::CancelOk(ok)))
            if ok.consumer_tag == old
        ));
        replacement_cancel_ack.send(()).unwrap();
        close(&mut stream).await;
    });
    let connection = connect(address, None).await;
    let channel = ends(connection.create_channel()).await.unwrap();
    #[derive(Debug)]
    struct Sink(tokio::sync::oneshot::Sender<crate::Result<Option<()>>>);
    impl crate::ConsumerRetirement for Sink {
        fn try_issue(&self) -> bool {
            true
        }

        fn finish(
            self: Box<Self>,
            result: crate::Result<Option<()>>,
            implied: Option<crate::Error>,
        ) {
            assert!(implied.is_none());
            self.0.send(result).unwrap();
        }
    }
    let consume = || {
        let (tx, rx) = tokio::sync::oneshot::channel();
        let grant = channel
            .basic_consume_completion_with_retirement(
                "q".into(),
                "reused".into(),
                Default::default(),
                Default::default(),
                Some(Box::new(Sink(tx))),
            )
            .unwrap();
        (grant, rx)
    };
    let (grant, mut old_receipt) = consume();
    let old = ends(grant).await.unwrap();
    let (issued, first) = cancel(&channel, &old);
    assert!(issued);
    let (issued, joined) = cancel(&channel, &old);
    assert!(issued);
    ends(old.retired()).await;
    assert!(matches!(
        old_receipt.try_recv(),
        Err(tokio::sync::oneshot::error::TryRecvError::Empty)
    ));
    let (grant, mut replacement_receipt) = consume();
    let mut replacement = ends(grant).await.unwrap();
    assert_eq!(ends(old_receipt).await.unwrap().unwrap(), Some(()));
    assert_eq!(ends(first).await.unwrap().unwrap(), Some(()));
    assert_eq!(ends(joined).await.unwrap().unwrap(), Some(()));
    let (issued, already_joined) = cancel(&channel, &old);
    assert!(issued);
    assert_eq!(ends(already_joined).await.unwrap().unwrap(), Some(()));
    let message = ends(replacement.next()).await.unwrap().unwrap();
    assert_eq!(message.data, [7]);
    assert!(!replacement.is_retired());
    delivered.send(()).unwrap();
    ends(replacement.retired()).await;
    assert_eq!(replacement_receipt.try_recv().unwrap().unwrap(), None);
    let (issued, retired) = cancel(&channel, &replacement);
    assert!(!issued);
    assert_eq!(ends(retired).await.unwrap().unwrap(), None);
    ends(acknowledgement).await.unwrap();
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}

/// A Basic.Return of `body` on channel `id`, whole.
async fn give_back(stream: &mut TcpStream, id: u16, body: &[u8]) {
    let returned = basic::AMQPMethod::Return(basic::Return {
        reply_code: 312,
        reply_text: "NO_ROUTE".into(),
        exchange: "".into(),
        routing_key: "nowhere".into(),
    });
    send(stream, id, AMQPClass::Basic(returned)).await;
    let header = AMQPContentHeader {
        class_id: 60,
        body_size: body.len() as u64,
        properties: Default::default(),
    };
    write(stream, AMQPFrame::Header(id, header)).await;
    if !body.is_empty() {
        write(stream, AMQPFrame::Body(id, body.to_vec())).await;
    }
}

/// A returned message no confirmation is due for is an event in its place
/// among the others. It keeps its part of the receive limits until it is
/// dropped, so reading pauses at the full limit and goes on from there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returns_are_events_in_order_and_hold_the_limit_until_dropped() {
    const RETURNS: u8 = 5;
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (reported, report) = tokio::sync::oneshot::channel::<()>();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener).await;
        open_channel(&mut stream).await;
        report.await.unwrap();
        for index in 0..RETURNS {
            give_back(&mut stream, 1, &[index]).await;
            let unblocked = connection::AMQPMethod::Unblocked(connection::Unblocked {});
            send(&mut stream, 0, AMQPClass::Connection(unblocked)).await;
        }
        close(&mut stream).await;
    });
    let connection = connect(
        address,
        Some(ReceiveLimits {
            message_bytes: 1,
            retained_bytes: 2,
            retained_messages: 2,
        }),
    )
    .await;
    let mut events = Box::pin(connection.events_listener());
    let channel = ends(connection.create_channel()).await.unwrap();
    channel.report_returns_as_events();
    reported.send(()).unwrap();
    let budget = connection
        .configuration
        .negotiated_config
        .budget
        .clone()
        .unwrap();
    until(|| budget.waiting()).await;
    for index in 0..RETURNS {
        let mut event = ends(events.next()).await.unwrap();
        if index == 0 && matches!(event, crate::Event::Connected) {
            event = ends(events.next()).await.unwrap();
        }
        let crate::Event::Returned {
            channel: 1,
            message,
        } = event
        else {
            panic!("return {index} expected, got {event:?}")
        };
        assert_eq!(
            (message.reply_code, message.delivery.data.as_slice()),
            (312, &[index][..])
        );
        drop(message);
        ends(expect_unblocked(&mut events, false)).await;
    }
    assert!(ends(channel.wait_for_confirms()).await.unwrap().is_empty());
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}

/// Returns on two channels fill the limit while both confirmations are behind
/// them. The observer has each message at once, so the confirmations come.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn returns_with_a_confirmation_due_do_not_hold_up_the_confirmations() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener).await;
        for id in [1, 2] {
            assert!(matches!(
                read(&mut stream).await,
                AMQPFrame::Method(channel, AMQPClass::Channel(channel::AMQPMethod::Open(_)))
                    if channel == id
            ));
            let opened = channel::AMQPMethod::OpenOk(channel::OpenOk {});
            send(&mut stream, id, AMQPClass::Channel(opened)).await;
            assert!(matches!(
                read(&mut stream).await,
                AMQPFrame::Method(_, AMQPClass::Confirm(_))
            ));
            let selected = amq_protocol::protocol::confirm::AMQPMethod::SelectOk(
                amq_protocol::protocol::confirm::SelectOk {},
            );
            send(&mut stream, id, AMQPClass::Confirm(selected)).await;
        }
        let mut bodies = 0;
        while bodies < 2 {
            bodies += u8::from(matches!(read(&mut stream).await, AMQPFrame::Body(..)));
        }
        for id in [1, 2] {
            give_back(&mut stream, id, b"x").await;
        }
        for id in [1, 2] {
            let ack = basic::AMQPMethod::Ack(basic::Ack {
                delivery_tag: 1,
                multiple: false,
            });
            send(&mut stream, id, AMQPClass::Basic(ack)).await;
        }
        close(&mut stream).await;
    });
    let connection = connect(
        address,
        Some(ReceiveLimits {
            message_bytes: 1,
            retained_bytes: 1,
            retained_messages: 1,
        }),
    )
    .await;
    let (returned, mut returns) = tokio::sync::mpsc::unbounded_channel();
    let mut channels = Vec::new();
    for _ in 0..2 {
        let channel = ends(connection.create_channel()).await.unwrap();
        ends(channel.confirm_select(Default::default()))
            .await
            .unwrap();
        channels.push(channel);
    }
    let mut confirms = Vec::new();
    for channel in channels {
        let returned = returned.clone();
        channel.observe_confirmed_return(move |message| {
            // What outlives this call no longer holds the limit.
            returned.send(message.delivery.data.clone()).unwrap();
        });
        let options = crate::options::BasicPublishOptions {
            mandatory: true,
            ..Default::default()
        };
        let confirm = channel
            .basic_publish(
                "".into(),
                "nowhere".into(),
                options,
                b"x",
                Default::default(),
            )
            .await
            .unwrap();
        confirms.push((channel, confirm));
    }
    for (_channel, confirm) in confirms {
        assert_eq!(ends(confirm).await.unwrap(), crate::Confirmation::Ack(None));
        assert_eq!(ends(returns.recv()).await.unwrap(), b"x");
    }
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}
