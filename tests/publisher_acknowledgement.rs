#![cfg(feature = "tokio")]

//! An acknowledgement from the server for a delivery tag that was never
//! published is a channel exception: the client closes the channel with 406,
//! and the connection and its other channels go on, also when another bad
//! acknowledgement arrives before the close is done.
//!
//! Runs against a fake broker.

use amq_protocol::{
    frame::{AMQPFrame, gen_frame, parse_frame},
    protocol::{AMQPClass, basic, channel, confirm, connection},
    types::ChannelId,
};
use lapin::{
    BasicProperties, Connection, ConnectionProperties,
    options::{BasicPublishOptions, BasicQosOptions, ConfirmSelectOptions},
    types::FieldTable,
};
use std::{
    io::{Read, Write},
    net::{TcpListener, TcpStream},
    thread,
    time::Duration,
};

const TIMEOUT: Duration = Duration::from_secs(5);

fn send(stream: &mut TcpStream, channel_id: ChannelId, method: AMQPClass) {
    let frame = AMQPFrame::Method(channel_id, method);
    let bytes = gen_frame(&frame)(Vec::new().into()).unwrap().into_inner().0;
    stream.write_all(&bytes).unwrap();
}

/// Reads frames up to the next method, skipping content headers and bodies.
fn read_method(stream: &mut TcpStream) -> (ChannelId, AMQPClass) {
    loop {
        let mut header = [0; 7];
        stream.read_exact(&mut header).unwrap();
        let size = u32::from_be_bytes(header[3..7].try_into().unwrap()) as usize;
        let mut bytes = vec![0; 7 + size + 1];
        bytes[..7].copy_from_slice(&header);
        stream.read_exact(&mut bytes[7..]).unwrap();
        match parse_frame(bytes.as_slice()).unwrap().1 {
            AMQPFrame::Method(channel_id, method) => return (channel_id, method),
            AMQPFrame::Header(..) | AMQPFrame::Body(..) => {}
            frame => panic!("unexpected frame: {frame:?}"),
        }
    }
}

fn expect(stream: &mut TcpStream, what: &str, check: impl FnOnce(&AMQPClass) -> bool) -> ChannelId {
    let (channel_id, method) = read_method(stream);
    assert!(check(&method), "expected {what}, got {method:?}");
    channel_id
}

/// Runs the handshake, opens channel 1 with confirms, takes one publish and
/// answers it with a multiple ack and a nack of a tag above it. Returns what the
/// client sends from then on, up to its Connection.Close.
fn broker(listener: TcpListener) -> Vec<(ChannelId, AMQPClass)> {
    let (mut stream, _) = listener.accept().unwrap();
    stream.set_nonblocking(false).unwrap();
    stream.set_read_timeout(Some(TIMEOUT)).unwrap();
    let mut header = [0; 8];
    stream.read_exact(&mut header).unwrap();

    let connection = |method| AMQPClass::Connection(method);
    send(
        &mut stream,
        0,
        connection(connection::AMQPMethod::Start(connection::Start {
            version_major: 0,
            version_minor: 9,
            server_properties: FieldTable::default(),
            mechanisms: "PLAIN".into(),
            locales: "en_US".into(),
        })),
    );
    expect(&mut stream, "connection.start-ok", |m| {
        matches!(m, AMQPClass::Connection(connection::AMQPMethod::StartOk(_)))
    });
    send(
        &mut stream,
        0,
        connection(connection::AMQPMethod::Tune(connection::Tune {
            channel_max: 0,
            frame_max: 131072,
            heartbeat: 0,
        })),
    );
    expect(&mut stream, "connection.tune-ok", |m| {
        matches!(m, AMQPClass::Connection(connection::AMQPMethod::TuneOk(_)))
    });
    expect(&mut stream, "connection.open", |m| {
        matches!(m, AMQPClass::Connection(connection::AMQPMethod::Open(_)))
    });
    send(
        &mut stream,
        0,
        connection(connection::AMQPMethod::OpenOk(connection::OpenOk {})),
    );

    let id = expect(&mut stream, "channel.open", |m| {
        matches!(m, AMQPClass::Channel(channel::AMQPMethod::Open(_)))
    });
    send(
        &mut stream,
        id,
        AMQPClass::Channel(channel::AMQPMethod::OpenOk(channel::OpenOk {})),
    );
    expect(&mut stream, "confirm.select", |m| {
        matches!(m, AMQPClass::Confirm(confirm::AMQPMethod::Select(_)))
    });
    send(
        &mut stream,
        id,
        AMQPClass::Confirm(confirm::AMQPMethod::SelectOk(confirm::SelectOk {})),
    );
    expect(&mut stream, "basic.publish", |m| {
        matches!(m, AMQPClass::Basic(basic::AMQPMethod::Publish(_)))
    });
    // Delivery tag 1 is published, tag 2 is not.
    send(
        &mut stream,
        id,
        AMQPClass::Basic(basic::AMQPMethod::Ack(basic::Ack {
            delivery_tag: 2,
            multiple: true,
        })),
    );
    send(
        &mut stream,
        id,
        AMQPClass::Basic(basic::AMQPMethod::Nack(basic::Nack {
            delivery_tag: 2,
            multiple: false,
            requeue: false,
        })),
    );

    let mut sent = Vec::new();
    loop {
        let (channel_id, method) = read_method(&mut stream);
        let reply = match &method {
            AMQPClass::Channel(channel::AMQPMethod::Close(_)) => Some(AMQPClass::Channel(
                channel::AMQPMethod::CloseOk(channel::CloseOk {}),
            )),
            AMQPClass::Channel(channel::AMQPMethod::Open(_)) => Some(AMQPClass::Channel(
                channel::AMQPMethod::OpenOk(channel::OpenOk {}),
            )),
            AMQPClass::Basic(basic::AMQPMethod::Qos(_)) => {
                Some(AMQPClass::Basic(basic::AMQPMethod::QosOk(basic::QosOk {})))
            }
            AMQPClass::Connection(connection::AMQPMethod::Close(_)) => Some(connection(
                connection::AMQPMethod::CloseOk(connection::CloseOk {}),
            )),
            _ => None,
        };
        let done = matches!(
            method,
            AMQPClass::Connection(connection::AMQPMethod::Close(_))
        );
        sent.push((channel_id, method));
        if let Some(reply) = reply {
            send(&mut stream, channel_id, reply);
        }
        if done {
            return sent;
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unknown_delivery_tag_closes_only_the_channel() {
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let uri = format!("amqp://{}", listener.local_addr().unwrap());
    let server = thread::spawn(move || broker(listener));

    let connection = Connection::connect(&uri, ConnectionProperties::default())
        .await
        .unwrap();
    let first = connection.create_channel().await.unwrap();
    first
        .confirm_select(ConfirmSelectOptions::default())
        .await
        .unwrap();
    let confirm = first
        .basic_publish(
            "".into(),
            "queue".into(),
            BasicPublishOptions::default(),
            b"payload",
            BasicProperties::default(),
        )
        .await
        .unwrap();
    // The pending confirm fails when the channel is closed.
    let confirmation = tokio::time::timeout(TIMEOUT, confirm)
        .await
        .expect("the publisher confirm hung");
    assert!(confirmation.is_err(), "{confirmation:?}");
    assert!(connection.status().connected());

    let second = tokio::time::timeout(TIMEOUT, connection.create_channel())
        .await
        .expect("channel.open hung")
        .unwrap();
    tokio::time::timeout(TIMEOUT, second.basic_qos(1, BasicQosOptions::default()))
        .await
        .expect("basic.qos hung")
        .unwrap();
    connection.close(200, "bye".into()).await.unwrap();
    let sent = tokio::task::spawn_blocking(move || server.join().unwrap())
        .await
        .unwrap();

    let first_id = first.id();
    let closes = sent
        .iter()
        .filter_map(|(channel_id, method)| match method {
            AMQPClass::Channel(channel::AMQPMethod::Close(close)) => Some((*channel_id, close)),
            _ => None,
        })
        .collect::<Vec<_>>();
    assert!(
        matches!(closes.as_slice(), [(id, close)] if *id == first_id && close.reply_code == 406),
        "unexpected methods: {sent:?}"
    );
    assert!(
        sent.iter()
            .any(|(channel_id, method)| *channel_id == second.id()
                && matches!(method, AMQPClass::Basic(basic::AMQPMethod::Qos(_)))),
        "unexpected methods: {sent:?}"
    );
}
