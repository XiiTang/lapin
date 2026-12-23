#![cfg(feature = "tokio")]

//! Checks the reply to a consumer cancellation sent by the server with
//! `nowait`: a server advertising the `accept_consumer_cancel_ok` capability
//! (RabbitMQ 4.3 and later, when a delivery times out) waits for a
//! `Basic.CancelOk` before it releases the consumer tag, so the reply must
//! come before a consumer reusing the tag. Other servers get no reply.
//!
//! Runs against a fake broker.

use amq_protocol::{
    frame::{AMQPFrame, gen_frame, parse_frame},
    protocol::{AMQPClass, basic, channel, connection},
};
use futures_lite::stream::StreamExt;
use lapin::{
    Connection, ConnectionProperties,
    options::BasicConsumeOptions,
    types::{AMQPValue, FieldTable},
};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(5);

fn send(stream: &mut TcpStream, frame: AMQPFrame) {
    let bytes = gen_frame(&frame)(Vec::new().into()).unwrap().into_inner().0;
    stream.write_all(&bytes).unwrap();
}

fn send_connection(stream: &mut TcpStream, method: connection::AMQPMethod) {
    send(stream, AMQPFrame::Method(0, AMQPClass::Connection(method)));
}

fn read(stream: &mut TcpStream) -> AMQPFrame {
    let mut header = [0; 7];
    stream.read_exact(&mut header).unwrap();
    let size = u32::from_be_bytes(header[3..7].try_into().unwrap()) as usize;
    let mut bytes = vec![0; 7 + size + 1];
    bytes[..7].copy_from_slice(&header);
    stream.read_exact(&mut bytes[7..]).unwrap();
    parse_frame(bytes.as_slice()).unwrap().1
}

fn read_method(stream: &mut TcpStream) -> AMQPClass {
    match read(stream) {
        AMQPFrame::Method(_, method) => method,
        frame => panic!("unexpected frame: {frame:?}"),
    }
}

/// Runs the handshake, opens channel 1 and accepts a consumer, then cancels
/// it with `nowait`.
fn broker(listener: TcpListener, accept_cancel_ok: bool) -> Vec<AMQPClass> {
    let (mut stream, _) = listener.accept().unwrap();
    stream.set_nonblocking(false).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    let mut header = [0; 8];
    stream.read_exact(&mut header).unwrap();

    let mut capabilities = FieldTable::default();
    capabilities.insert(
        "accept_consumer_cancel_ok".into(),
        AMQPValue::Boolean(accept_cancel_ok),
    );
    let mut server_properties = FieldTable::default();
    server_properties.insert("capabilities".into(), AMQPValue::FieldTable(capabilities));
    send_connection(
        &mut stream,
        connection::AMQPMethod::Start(connection::Start {
            version_major: 0,
            version_minor: 9,
            server_properties,
            mechanisms: "PLAIN".into(),
            locales: "en_US".into(),
        }),
    );
    assert!(matches!(
        read_method(&mut stream),
        AMQPClass::Connection(connection::AMQPMethod::StartOk(_))
    ));
    send_connection(
        &mut stream,
        connection::AMQPMethod::Tune(connection::Tune {
            channel_max: 0,
            frame_max: 131072,
            heartbeat: 0,
        }),
    );
    assert!(matches!(
        read_method(&mut stream),
        AMQPClass::Connection(connection::AMQPMethod::TuneOk(_))
    ));
    assert!(matches!(
        read_method(&mut stream),
        AMQPClass::Connection(connection::AMQPMethod::Open(_))
    ));
    send_connection(
        &mut stream,
        connection::AMQPMethod::OpenOk(connection::OpenOk {}),
    );

    assert!(matches!(
        read_method(&mut stream),
        AMQPClass::Channel(channel::AMQPMethod::Open(_))
    ));
    send(
        &mut stream,
        AMQPFrame::Method(
            1,
            AMQPClass::Channel(channel::AMQPMethod::OpenOk(channel::OpenOk {})),
        ),
    );
    let AMQPClass::Basic(basic::AMQPMethod::Consume(consume)) = read_method(&mut stream) else {
        panic!("expected basic.consume");
    };
    send(
        &mut stream,
        AMQPFrame::Method(
            1,
            AMQPClass::Basic(basic::AMQPMethod::ConsumeOk(basic::ConsumeOk {
                consumer_tag: consume.consumer_tag.clone(),
            })),
        ),
    );
    send(
        &mut stream,
        AMQPFrame::Method(
            1,
            AMQPClass::Basic(basic::AMQPMethod::Cancel(basic::Cancel {
                consumer_tag: consume.consumer_tag,
                nowait: true,
            })),
        ),
    );

    // The client consumes again with the same tag once the first consumer
    // has ended: return what it sends until then.
    let mut sent = Vec::new();
    loop {
        let method = read_method(&mut stream);
        let consume = matches!(method, AMQPClass::Basic(basic::AMQPMethod::Consume(_)));
        sent.push(method);
        if consume {
            break;
        }
    }
    send(
        &mut stream,
        AMQPFrame::Method(
            1,
            AMQPClass::Basic(basic::AMQPMethod::ConsumeOk(basic::ConsumeOk {
                consumer_tag: "consumer".into(),
            })),
        ),
    );
    // Let the client close.
    loop {
        match read_method(&mut stream) {
            AMQPClass::Channel(channel::AMQPMethod::Close(_)) => send(
                &mut stream,
                AMQPFrame::Method(
                    1,
                    AMQPClass::Channel(channel::AMQPMethod::CloseOk(channel::CloseOk {})),
                ),
            ),
            AMQPClass::Connection(connection::AMQPMethod::Close(_)) => {
                send_connection(
                    &mut stream,
                    connection::AMQPMethod::CloseOk(connection::CloseOk {}),
                );
                break;
            }
            _ => {}
        }
    }
    sent
}

/// Returns the methods the client sends after the server cancels its
/// consumer, up to and including the Basic.Consume that reuses the tag.
async fn cancel_by_server(accept_cancel_ok: bool) -> Vec<AMQPClass> {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let uri = format!("amqp://{}", listener.local_addr().unwrap());
    let server = thread::spawn(move || broker(listener, accept_cancel_ok));

    let connection = Connection::connect(&uri, ConnectionProperties::default())
        .await
        .unwrap();
    let channel = connection.create_channel().await.unwrap();
    let consume = || {
        channel.basic_consume(
            "queue".into(),
            "consumer".into(),
            BasicConsumeOptions::default(),
            FieldTable::default(),
        )
    };
    let mut consumer = consume().await.unwrap();
    let end = tokio::time::timeout(TIMEOUT, consumer.next())
        .await
        .expect("the consumer was not cancelled");
    assert!(end.is_none());
    tokio::time::timeout(TIMEOUT, consume())
        .await
        .expect("the second basic.consume hung")
        .unwrap();
    connection.close(200, "bye".into()).await.unwrap();
    tokio::task::spawn_blocking(move || server.join().unwrap())
        .await
        .unwrap()
}

#[tokio::test]
async fn nowait_cancel_is_answered_when_the_server_accepts_cancel_ok() {
    let sent = cancel_by_server(true).await;
    assert!(
        matches!(
            sent.as_slice(),
            [
                AMQPClass::Basic(basic::AMQPMethod::CancelOk(cancel_ok)),
                AMQPClass::Basic(basic::AMQPMethod::Consume(_)),
            ] if cancel_ok.consumer_tag.as_str() == "consumer"
        ),
        "unexpected methods: {sent:?}"
    );
}

#[tokio::test]
async fn nowait_cancel_is_not_answered_otherwise() {
    let sent = cancel_by_server(false).await;
    assert!(
        matches!(
            sent.as_slice(),
            [AMQPClass::Basic(basic::AMQPMethod::Consume(_))]
        ),
        "unexpected methods: {sent:?}"
    );
}
