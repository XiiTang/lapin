//! Native buffers, outbound frames, consumers, peer-requested replies and
//! heartbeats each have a plain bound (Boundless AMQP 0-9-1 memory batch).
use crate::{
    BasicProperties, Connection, ConnectionProperties, ErrorKind, OutboundLimit, ResourceLimit,
    options::{BasicConsumeOptions, BasicPublishOptions, ConfirmSelectOptions},
    types::{AMQPValue, FieldTable, LongString},
};
use amq_protocol::{
    frame::{AMQPContentHeader, AMQPFrame, gen_frame, parse_frame},
    protocol::{AMQPClass, basic, channel, confirm, connection, queue},
};
use async_rs::Runtime;
use std::{future::Future, sync::atomic::Ordering, time::Duration};
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, TcpStream},
};

#[track_caller]
fn ends<T>(future: impl Future<Output = T>) -> impl Future<Output = T> {
    let at = std::panic::Location::caller();
    async move {
        tokio::time::timeout(Duration::from_secs(60), future)
            .await
            .unwrap_or_else(|_| panic!("stalled at {at}"))
    }
}
/// Waits for a state the connection reaches on its I/O thread.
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
fn encode(frame: &AMQPFrame) -> Vec<u8> {
    gen_frame(frame)(Vec::new().into()).unwrap().into_inner().0
}
async fn write(stream: &mut TcpStream, frame: AMQPFrame) {
    stream.write_all(&encode(&frame)).await.unwrap();
}
async fn send(stream: &mut TcpStream, id: u16, method: AMQPClass) {
    write(stream, AMQPFrame::Method(id, method)).await;
}
/// The next whole frame and its encoded size.
async fn read_sized(stream: &mut TcpStream) -> (AMQPFrame, usize) {
    let mut header = [0; 7];
    stream.read_exact(&mut header).await.unwrap();
    let n = u32::from_be_bytes(header[3..].try_into().unwrap()) as usize;
    let mut bytes = header.to_vec();
    bytes.resize(n + 8, 0);
    stream.read_exact(&mut bytes[7..]).await.unwrap();
    let (rest, frame) = parse_frame(bytes.as_slice()).unwrap();
    assert!(rest.is_empty());
    (frame, n + 8)
}
async fn read(stream: &mut TcpStream) -> AMQPFrame {
    read_sized(stream).await.0
}
/// The client's next frame that is not a heartbeat.
async fn read_method(stream: &mut TcpStream) -> AMQPFrame {
    loop {
        match read(stream).await {
            AMQPFrame::Heartbeat => {}
            frame => return frame,
        }
    }
}
async fn start(stream: &mut TcpStream) {
    let mut header = [0; 8];
    stream.read_exact(&mut header).await.unwrap();
    assert_eq!(&header, b"AMQP\0\0\x09\x01");
    send(
        stream,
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
}
/// Start, Tune with `frame_max` and `heartbeat`, and the client's TuneOk and
/// Open, with OpenOk left to the caller.
async fn tuned(listener: TcpListener, frame_max: u32, heartbeat: u16) -> TcpStream {
    tuned_to(listener, frame_max, heartbeat, frame_max).await
}
/// [`tuned`] with the peer offering `frame_max` and the client's TuneOk
/// agreeing on `agreed`.
async fn tuned_to(listener: TcpListener, frame_max: u32, heartbeat: u16, agreed: u32) -> TcpStream {
    let (mut stream, _) = listener.accept().await.unwrap();
    start(&mut stream).await;
    assert!(matches!(
        read(&mut stream).await,
        AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::StartOk(_)))
    ));
    send(
        &mut stream,
        0,
        AMQPClass::Connection(connection::AMQPMethod::Tune(connection::Tune {
            channel_max: 8,
            frame_max,
            heartbeat,
        })),
    )
    .await;
    let AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::TuneOk(tune_ok))) =
        read(&mut stream).await
    else {
        panic!("Connection.TuneOk expected")
    };
    assert_eq!(tune_ok.frame_max, agreed);
    assert!(matches!(
        read(&mut stream).await,
        AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::Open(_)))
    ));
    stream
}
async fn established(listener: TcpListener, frame_max: u32, heartbeat: u16) -> TcpStream {
    established_to(listener, frame_max, heartbeat, frame_max).await
}
async fn established_to(
    listener: TcpListener,
    frame_max: u32,
    heartbeat: u16,
    agreed: u32,
) -> TcpStream {
    let mut stream = tuned_to(listener, frame_max, heartbeat, agreed).await;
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
async fn open_channel(stream: &mut TcpStream, id: u16) {
    assert!(matches!(
        read_method(stream).await,
        AMQPFrame::Method(got, AMQPClass::Channel(channel::AMQPMethod::Open(_))) if got == id
    ));
    send(
        stream,
        id,
        AMQPClass::Channel(channel::AMQPMethod::OpenOk(channel::OpenOk {})),
    )
    .await;
}
async fn connect(address: std::net::SocketAddr, query: &str) -> crate::Result<Connection> {
    ends(Connection::connect_with_runtime(
        &format!("amqp://{address}/%2f{query}"),
        ConnectionProperties::default().configure_backoff(|b| b.with_max_times(0)),
        Runtime::tokio_current(),
    ))
    .await
}
fn capacities(connection: &Connection) -> [usize; 2] {
    let [receive, send] = &*connection.configuration.negotiated_config.buffer_capacity;
    [
        receive.load(Ordering::Acquire),
        send.load(Ordering::Acquire),
    ]
}
fn assert_outbound(error: &crate::Error, limit: OutboundLimit, maximum: u64, observed: u64) {
    assert!(
        matches!(error.kind(), ErrorKind::OutboundLimitExceeded {
            limit: got, maximum: got_maximum, observed: got_observed,
        } if (*got, *got_maximum, *got_observed) == (limit, maximum, observed)),
        "{error}"
    );
}
fn assert_frame_too_large(error: &crate::Error, maximum: u64, observed: u64) {
    assert!(
        matches!(error.kind(), ErrorKind::FrameTooLarge { maximum: got_maximum, observed: got_observed }
            if (*got_maximum, *got_observed) == (maximum, observed)),
        "{error}"
    );
}
/// A field table whose only entry is a long string of `length` bytes.
fn table(length: usize) -> FieldTable {
    let mut table = FieldTable::default();
    table.insert(
        "x".into(),
        AMQPValue::LongString(LongString::from(vec![b'x'; length])),
    );
    table
}
fn declare(arguments: FieldTable) -> AMQPClass {
    AMQPClass::Queue(queue::AMQPMethod::Declare(queue::Declare {
        queue: "q".into(),
        arguments,
        ..Default::default()
    }))
}
/// A frame prefix advertising a method frame of `whole` bytes, and a few of
/// its payload bytes.
fn oversized_prefix(whole: u32) -> Vec<u8> {
    let mut bytes = vec![1, 0, 0];
    bytes.extend((whole - 8).to_be_bytes());
    bytes.extend([0; 16]);
    bytes
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_idle_connection_keeps_minimum_buffers_whatever_it_negotiates() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener, 16 * 1024 * 1024, 0).await;
        close(&mut stream).await;
    });
    let connection = connect(address, "").await.unwrap();
    assert_eq!(connection.configuration().frame_max(), 16 * 1024 * 1024);
    until(|| capacities(&connection) == [8192, 8192]).await;
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
    assert_eq!(capacities(&connection), [8192, 8192]);
}

/// A header frame larger than the buffer, arriving after a method frame in
/// the same write, grows the buffer to exactly its size and keeps every byte
/// and the read progress of the frames around it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_large_frame_after_an_earlier_one_grows_the_buffer_to_exactly_its_size() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let properties = BasicProperties::default().with_headers(table(200_000));
    let header = AMQPFrame::Header(
        1,
        AMQPContentHeader {
            class_id: 60,
            body_size: 3,
            properties: properties.clone(),
        },
    );
    let header_size = encode(&header).len();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener, 1024 * 1024, 0).await;
        open_channel(&mut stream, 1).await;
        assert!(matches!(
            read_method(&mut stream).await,
            AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::Get(_)))
        ));
        let mut bytes = encode(&AMQPFrame::Method(
            1,
            AMQPClass::Basic(basic::AMQPMethod::GetOk(basic::GetOk {
                delivery_tag: 1,
                redelivered: false,
                exchange: "".into(),
                routing_key: "q".into(),
                message_count: 0,
            })),
        ));
        bytes.extend(encode(&header));
        bytes.extend(encode(&AMQPFrame::Body(1, vec![7, 8, 9])));
        stream.write_all(&bytes).await.unwrap();
        close(&mut stream).await;
    });
    let connection = connect(address, "").await.unwrap();
    let channel = ends(connection.create_channel()).await.unwrap();
    let message = ends(channel.basic_get("q".into(), Default::default()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.delivery.data, [7, 8, 9]);
    assert_eq!(message.delivery.properties, properties);
    assert_eq!(capacities(&connection)[0], header_size);
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn an_oversized_frame_prefix_is_refused_without_growth() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (sent, done) = tokio::sync::oneshot::channel::<()>();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener, 8192, 0).await;
        stream.write_all(&oversized_prefix(9000)).await.unwrap();
        let _ = done.await;
    });
    let connection = connect(address, "").await.unwrap();
    until(|| connection.status().errored()).await;
    assert_frame_too_large(&connection.status().error().unwrap(), 8192, 9000);
    assert_eq!(capacities(&connection)[0], 8192);
    drop(sent);
    ends(peer).await.unwrap();
}

/// A peer's lower Tune offer is the ceiling from TuneOk on, before OpenOk.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_lower_tune_offer_governs_before_open_ok() {
    // The peer's offer, the client's proposal and the size TuneOk agrees.
    for (offer, query, agreed) in [
        (8192, "?frame_max=131072", 8192),
        (4096, "?frame_max=131072", 4096),
        (0, "?frame_max=4096", 4096),
    ] {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let peer = tokio::spawn(async move {
            let mut stream = tuned_to(listener, offer, 0, agreed).await;
            stream
                .write_all(&oversized_prefix(agreed + 1))
                .await
                .unwrap();
            let mut rest = Vec::new();
            let _ = stream.read_to_end(&mut rest).await;
        });
        let error = connect(address, query).await.unwrap_err();
        assert_frame_too_large(&error, u64::from(agreed), u64::from(agreed) + 1);
        ends(peer).await.unwrap();
    }
}

/// Bodies larger than any buffer fragment and reassemble both ways; each
/// buffer grows only to the largest whole frame it carried.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bodies_fragment_and_reassemble_across_smaller_buffers() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let body: Vec<u8> = (0..100_000u32).map(|n| n as u8).collect();
    let expected = body.clone();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener, 8192, 0).await;
        open_channel(&mut stream, 1).await;
        assert!(matches!(
            read_method(&mut stream).await,
            AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::Publish(_)))
        ));
        let (AMQPFrame::Header(1, header), _) = read_sized(&mut stream).await else {
            panic!("content header expected")
        };
        let mut received = Vec::new();
        while received.len() < header.body_size as usize {
            let (AMQPFrame::Body(1, chunk), size) = read_sized(&mut stream).await else {
                panic!("body frame expected")
            };
            assert!(size <= 8192);
            received.extend(chunk);
        }
        assert_eq!(received, expected);
        assert!(matches!(
            read_method(&mut stream).await,
            AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::Get(_)))
        ));
        send(
            &mut stream,
            1,
            AMQPClass::Basic(basic::AMQPMethod::GetOk(basic::GetOk {
                delivery_tag: 1,
                redelivered: false,
                exchange: "".into(),
                routing_key: "q".into(),
                message_count: 0,
            })),
        )
        .await;
        write(
            &mut stream,
            AMQPFrame::Header(
                1,
                AMQPContentHeader {
                    class_id: 60,
                    body_size: received.len() as u64,
                    properties: Default::default(),
                },
            ),
        )
        .await;
        for chunk in received.chunks(8192 - 8) {
            write(&mut stream, AMQPFrame::Body(1, chunk.to_vec())).await;
        }
        close(&mut stream).await;
    });
    let connection = connect(address, "").await.unwrap();
    let channel = ends(connection.create_channel()).await.unwrap();
    ends(channel.basic_publish(
        "".into(),
        "q".into(),
        Default::default(),
        &body,
        Default::default(),
    ))
    .await
    .unwrap();
    let message = ends(channel.basic_get("q".into(), Default::default()))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(message.delivery.data, body);
    assert_eq!(capacities(&connection), [8192, 8192]);
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}

/// A method or content header one byte over the frame ceiling is refused to
/// its caller before anything is queued or registered; one exactly at the
/// ceiling is sent, and sibling work continues on the same connection.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn outbound_frames_over_the_ceiling_are_refused_before_anything_is_sent() {
    // The peer's offer, the client's proposal and the size TuneOk agrees.
    for (offer, query, agreed) in [
        (8192, "", 8192u32),
        (4096, "?frame_max=131072", 4096),
        (0, "?frame_max=4096", 4096),
    ] {
        outbound_refusals(offer, query, agreed).await;
    }
}
/// At the agreed frame size, one byte more is refused locally with nothing
/// sent and no delivery tag taken; exactly that size is sent, and the
/// sibling channel's work completes.
async fn outbound_refusals(offer: u32, query: &str, agreed: u32) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    // A declare and a header of exactly `size` whole bytes.
    let declare_of = |size: u64| {
        let base = crate::frame_size::method_frame_bytes(&declare(table(0)));
        table((size - base) as usize)
    };
    let headers_of = |size: u64| {
        let base = crate::frame_size::header_frame_bytes(
            &BasicProperties::default().with_headers(table(0)),
        );
        BasicProperties::default().with_headers(table((size - base) as usize))
    };
    let peer = tokio::spawn(async move {
        let mut stream = established_to(listener, offer, 0, agreed).await;
        open_channel(&mut stream, 1).await;
        open_channel(&mut stream, 2).await;
        // The refused declare on channel 1 never arrives: Confirm.Select does.
        assert!(matches!(
            read_method(&mut stream).await,
            AMQPFrame::Method(2, AMQPClass::Confirm(confirm::AMQPMethod::Select(_)))
        ));
        send(
            &mut stream,
            2,
            AMQPClass::Confirm(confirm::AMQPMethod::SelectOk(confirm::SelectOk {})),
        )
        .await;
        // The refused publication sends nothing; the one at the limit does.
        assert!(matches!(
            read_method(&mut stream).await,
            AMQPFrame::Method(2, AMQPClass::Basic(basic::AMQPMethod::Publish(_)))
        ));
        let (AMQPFrame::Header(2, _), size) = read_sized(&mut stream).await else {
            panic!("content header expected")
        };
        assert_eq!(size, agreed as usize);
        assert!(matches!(
            read_sized(&mut stream).await,
            (AMQPFrame::Body(2, _), _)
        ));
        // Tag 1 belongs to the sent publication: the refused one took none.
        send(
            &mut stream,
            2,
            AMQPClass::Basic(basic::AMQPMethod::Ack(basic::Ack {
                delivery_tag: 1,
                multiple: false,
            })),
        )
        .await;
        let (AMQPFrame::Method(1, AMQPClass::Queue(queue::AMQPMethod::Declare(_))), size) =
            read_sized(&mut stream).await
        else {
            panic!("Queue.Declare expected")
        };
        assert_eq!(size, agreed as usize);
        send(
            &mut stream,
            1,
            AMQPClass::Queue(queue::AMQPMethod::DeclareOk(queue::DeclareOk {
                queue: "q".into(),
                message_count: 0,
                consumer_count: 0,
            })),
        )
        .await;
        close(&mut stream).await;
    });
    let connection = connect(address, query).await.unwrap();
    let one = ends(connection.create_channel()).await.unwrap();
    let two = ends(connection.create_channel()).await.unwrap();
    let refused = one
        .queue_declare(
            "q".into(),
            Default::default(),
            declare_of(u64::from(agreed) + 1),
        )
        .await
        .unwrap_err();
    assert_outbound(
        &refused,
        OutboundLimit::FrameBytes,
        u64::from(agreed),
        u64::from(agreed) + 1,
    );
    ends(two.confirm_select(ConfirmSelectOptions::default()))
        .await
        .unwrap();
    let refused = two
        .basic_publish(
            "".into(),
            "q".into(),
            BasicPublishOptions::default(),
            b"x",
            headers_of(u64::from(agreed) + 1),
        )
        .await
        .unwrap_err();
    assert_outbound(
        &refused,
        OutboundLimit::FrameBytes,
        u64::from(agreed),
        u64::from(agreed) + 1,
    );
    let refused = two
        .admit_publish(
            &"".into(),
            &"q".into(),
            BasicPublishOptions::default(),
            &headers_of(u64::from(agreed) + 1),
        )
        .unwrap_err();
    assert_outbound(
        &refused,
        OutboundLimit::FrameBytes,
        u64::from(agreed),
        u64::from(agreed) + 1,
    );
    let confirm = ends(two.basic_publish(
        "".into(),
        "q".into(),
        BasicPublishOptions::default(),
        b"x",
        headers_of(u64::from(agreed)),
    ))
    .await
    .unwrap();
    assert!(ends(confirm).await.unwrap().is_ack());
    ends(one.queue_declare(
        "q".into(),
        Default::default(),
        declare_of(u64::from(agreed)),
    ))
    .await
    .unwrap();
    assert!(connection.status().connected());
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}

/// Before Tune the ceiling is the proposal: a Start-Ok over it fails the
/// handshake locally and is never written.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_start_ok_over_the_pre_tune_ceiling_fails_the_handshake_locally() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (refused, checked) = tokio::sync::oneshot::channel::<()>();
    let peer = tokio::spawn(async move {
        let (mut stream, _) = listener.accept().await.unwrap();
        start(&mut stream).await;
        // The refusal happens where Start-Ok would be queued: once the
        // handshake has failed, whatever the client wrote is already here.
        checked.await.unwrap();
        let mut rest = Vec::new();
        let mut chunk = [0; 16384];
        loop {
            match stream.try_read(&mut chunk) {
                Ok(0) => break,
                Ok(n) => rest.extend(&chunk[..n]),
                Err(error) if error.kind() == std::io::ErrorKind::WouldBlock => break,
                Err(error) => panic!("{error}"),
            }
        }
        rest
    });
    let password = "p".repeat(10_000);
    let error = ends(Connection::connect_with_runtime(
        &format!("amqp://user:{password}@{address}/%2f"),
        ConnectionProperties::default().configure_backoff(|b| b.with_max_times(0)),
        Runtime::tokio_current(),
    ))
    .await
    .unwrap_err();
    assert!(
        matches!(error.kind(), ErrorKind::OutboundLimitExceeded {
            limit: OutboundLimit::FrameBytes, maximum: 8192, observed,
        } if *observed > 10_000),
        "{error}"
    );
    refused.send(()).unwrap();
    let mut rest = ends(peer).await.unwrap();
    let mut rest = rest.as_mut_slice() as &[u8];
    while !rest.is_empty() {
        let (left, frame) = parse_frame(rest).unwrap();
        assert!(
            !matches!(
                frame,
                AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::StartOk(_)))
            ),
            "Start-Ok was written"
        );
        rest = left;
    }
}

#[derive(Debug)]
enum Seen {
    Consume(String),
    Cancel(String),
}

/// 256 consumers may be registered or opening on one connection. The slot
/// follows the native consumer-map entry: a CancelOk, a peer Basic.Cancel
/// and a channel close return it, and handles kept by the caller hold none.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn consumer_slots_bound_registered_consumers_and_follow_deregistration() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (inject, mut injected) = tokio::sync::mpsc::unbounded_channel::<AMQPFrame>();
    let (seen_send, mut seen) = tokio::sync::mpsc::unbounded_channel::<Seen>();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener, 8192, 0).await;
        open_channel(&mut stream, 1).await;
        loop {
            tokio::select! {
                frame = injected.recv() => write(&mut stream, frame.unwrap()).await,
                frame = read_method(&mut stream) => match frame {
                    AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::Consume(consume))) => {
                        seen_send.send(Seen::Consume(consume.consumer_tag.to_string())).unwrap();
                        send(&mut stream, 1, AMQPClass::Basic(basic::AMQPMethod::ConsumeOk(
                            basic::ConsumeOk { consumer_tag: consume.consumer_tag },
                        ))).await;
                    }
                    AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::Cancel(cancel))) => {
                        seen_send.send(Seen::Cancel(cancel.consumer_tag.to_string())).unwrap();
                        send(&mut stream, 1, AMQPClass::Basic(basic::AMQPMethod::CancelOk(
                            basic::CancelOk { consumer_tag: cancel.consumer_tag },
                        ))).await;
                    }
                    AMQPFrame::Method(1, AMQPClass::Channel(channel::AMQPMethod::Close(_))) => {
                        send(&mut stream, 1, AMQPClass::Channel(channel::AMQPMethod::CloseOk(
                            channel::CloseOk {},
                        ))).await;
                    }
                    AMQPFrame::Method(0, AMQPClass::Connection(connection::AMQPMethod::Close(_))) => {
                        send(&mut stream, 0, AMQPClass::Connection(connection::AMQPMethod::CloseOk(
                            connection::CloseOk {},
                        ))).await;
                        return;
                    }
                    frame => panic!("unexpected {frame:?}"),
                },
            }
        }
    });
    let connection = connect(address, "").await.unwrap();
    let slots = connection
        .configuration
        .negotiated_config
        .consumer_slots
        .clone();
    let channel = ends(connection.create_channel()).await.unwrap();
    let consume = |tag: String| {
        channel.basic_consume(
            "q".into(),
            tag.into(),
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
    };
    let mut kept = Vec::new();
    for n in 0..256 {
        kept.push(ends(consume(format!("c{n}"))).await.unwrap());
    }
    assert_eq!(slots.used(), 256);
    let refused = consume("over".into()).await.unwrap_err();
    assert_outbound(&refused, OutboundLimit::Consumers, 256, 257);
    for n in 0..256 {
        assert!(matches!(seen.recv().await.unwrap(), Seen::Consume(tag) if tag == format!("c{n}")));
    }
    // A local CancelOk returns the slot; the refused Consume was never sent.
    ends(channel.basic_cancel("c0".into(), Default::default()))
        .await
        .unwrap();
    assert!(matches!(seen.recv().await.unwrap(), Seen::Cancel(tag) if tag == "c0"));
    kept.push(ends(consume("after-cancel".into())).await.unwrap());
    assert!(matches!(seen.recv().await.unwrap(), Seen::Consume(tag) if tag == "after-cancel"));
    // A peer Basic.Cancel returns it too.
    inject
        .send(AMQPFrame::Method(
            1,
            AMQPClass::Basic(basic::AMQPMethod::Cancel(basic::Cancel {
                consumer_tag: "c1".into(),
                nowait: true,
            })),
        ))
        .unwrap();
    until(|| slots.used() == 255).await;
    kept.push(ends(consume("after-peer-cancel".into())).await.unwrap());
    assert!(matches!(seen.recv().await.unwrap(), Seen::Consume(tag) if tag == "after-peer-cancel"));
    assert_eq!(slots.used(), 256);
    // Handles of deregistered consumers are still held here; closing the
    // channel returns every slot.
    assert_eq!(kept.len(), 258);
    ends(channel.close(200, "done".into())).await.unwrap();
    until(|| slots.used() == 0).await;
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}

/// The peer asks for Basic.Cancel replies while the connection is blocked.
async fn cancels_while_blocked(
    count: usize,
) -> (
    Connection,
    crate::Channel,
    tokio::task::JoinHandle<()>,
    tokio::sync::oneshot::Sender<()>,
) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (unblock, unblocked) = tokio::sync::oneshot::channel::<()>();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener, 8192, 0).await;
        open_channel(&mut stream, 1).await;
        send(
            &mut stream,
            0,
            AMQPClass::Connection(connection::AMQPMethod::Blocked(connection::Blocked {
                reason: "test".into(),
            })),
        )
        .await;
        for n in 0..count {
            send(
                &mut stream,
                1,
                AMQPClass::Basic(basic::AMQPMethod::Cancel(basic::Cancel {
                    consumer_tag: format!("t{n}").into(),
                    nowait: false,
                })),
            )
            .await;
        }
        if unblocked.await.is_err() {
            return;
        }
        send(
            &mut stream,
            0,
            AMQPClass::Connection(connection::AMQPMethod::Unblocked(connection::Unblocked {})),
        )
        .await;
        for n in 0..count {
            let AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::CancelOk(ok))) =
                read_method(&mut stream).await
            else {
                panic!("Basic.CancelOk expected")
            };
            assert_eq!(ok.consumer_tag.as_str(), format!("t{n}"));
        }
        close(&mut stream).await;
    });
    let connection = connect(address, "").await.unwrap();
    // The channel stays open: dropping it would close it.
    let channel = ends(connection.create_channel()).await.unwrap();
    // Dropping `unblock` ends the peer without unblocking.
    (connection, channel, peer, unblock)
}

#[tokio::test(flavor = "current_thread")]
async fn peer_replies_wait_while_blocked_and_drain_after_unblocked() {
    let (connection, _channel, peer, unblock) = cancels_while_blocked(256).await;
    until(|| connection.internal_rpc.peer_replies() == 256).await;
    assert!(connection.status().connected());
    assert!(connection.status().blocked());
    unblock.send(()).unwrap();
    until(|| connection.internal_rpc.peer_replies() == 0).await;
    assert!(connection.status().connected());
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}

#[tokio::test(flavor = "current_thread")]
async fn the_257th_outstanding_peer_reply_ends_the_connection() {
    let (connection, _channel, peer, unblock) = cancels_while_blocked(257).await;
    until(|| connection.status().errored()).await;
    let error = connection.status().error().unwrap();
    assert!(
        matches!(
            error.kind(),
            ErrorKind::ResourceLimitExceeded {
                limit: ResourceLimit::InternalRpcQueueMessages,
                maximum: 256,
                observed: Some(257),
            }
        ),
        "{error}"
    );
    drop(unblock);
    drop(connection);
    ends(peer).await.unwrap();
}

/// While writes are blocked across several heartbeat intervals, one
/// heartbeat waits; after Connection.Unblocked it is written, and the next
/// interval sends one again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_heartbeat_waits_while_writes_are_blocked() {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let (unblock, unblocked) = tokio::sync::oneshot::channel::<()>();
    let (again_send, again) = tokio::sync::oneshot::channel::<()>();
    let peer = tokio::spawn(async move {
        let mut stream = established(listener, 8192, 1).await;
        open_channel(&mut stream, 1).await;
        send(
            &mut stream,
            0,
            AMQPClass::Connection(connection::AMQPMethod::Blocked(connection::Blocked {
                reason: "test".into(),
            })),
        )
        .await;
        // The peer keeps its own heartbeats coming so the client's
        // missing-heartbeat check stays satisfied.
        let mut unblocked = std::pin::pin!(unblocked);
        loop {
            tokio::select! {
                _ = &mut unblocked => break,
                () = tokio::time::sleep(Duration::from_millis(200)) => {
                    write(&mut stream, AMQPFrame::Heartbeat).await;
                }
            }
        }
        send(
            &mut stream,
            0,
            AMQPClass::Connection(connection::AMQPMethod::Unblocked(connection::Unblocked {})),
        )
        .await;
        let mut heartbeats = 0;
        loop {
            match read(&mut stream).await {
                AMQPFrame::Heartbeat => heartbeats += 1,
                AMQPFrame::Method(1, AMQPClass::Basic(basic::AMQPMethod::Qos(_))) => break,
                frame => panic!("unexpected {frame:?}"),
            }
        }
        assert_eq!(heartbeats, 1);
        send(
            &mut stream,
            1,
            AMQPClass::Basic(basic::AMQPMethod::QosOk(basic::QosOk {})),
        )
        .await;
        // The next interval sends one again. `readable` is cancel-safe; a
        // frame is read whole once it starts arriving.
        loop {
            tokio::select! {
                ready = stream.readable() => {
                    ready.unwrap();
                    if matches!(read(&mut stream).await, AMQPFrame::Heartbeat) { break }
                }
                () = tokio::time::sleep(Duration::from_millis(200)) => {
                    write(&mut stream, AMQPFrame::Heartbeat).await;
                }
            }
        }
        again_send.send(()).unwrap();
        close(&mut stream).await;
    });
    let connection = connect(address, "").await.unwrap();
    let channel = ends(connection.create_channel()).await.unwrap();
    until(|| connection.status().blocked()).await;
    until(|| connection.internal_rpc.heartbeats_skipped() >= 3).await;
    unblock.send(()).unwrap();
    until(|| !connection.status().blocked()).await;
    ends(channel.basic_qos(1, Default::default()))
        .await
        .unwrap();
    ends(again).await.unwrap();
    ends(connection.close(200, "done".into())).await.unwrap();
    ends(peer).await.unwrap();
}
