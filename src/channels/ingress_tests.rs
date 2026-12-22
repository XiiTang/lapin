use super::*;
use crate::{
    BasicProperties, Configuration, ConnectionProperties, Consumer, heartbeat::Heartbeat,
    internal_rpc::InternalRPC, options::*, secret_update::SecretUpdate, socket_state::SocketState,
    types::FieldTable,
};
use amq_protocol::frame::AMQPContentHeader;
use futures_core::Stream;
use std::{
    pin::Pin,
    task::{Context, Poll, Waker},
};

fn fixture() -> (
    Channels,
    Frames,
    InternalRPC<crate::runtime::DefaultRuntimeKit>,
) {
    let runtime = crate::runtime::default_runtime().unwrap();
    let configuration = Configuration::new(
        &"amqp://localhost/%2f".parse().unwrap(),
        ConnectionProperties::default(),
    );
    configuration.negotiated_config.set_channel_max(8);
    let status = ConnectionStatus::default();
    status.set_state(ConnectionState::Connected);
    let frames = Frames::default();
    let socket = SocketState::default();
    let rpc = InternalRPC::new(
        runtime.clone(),
        Heartbeat::new(status.clone(), runtime.clone()),
        SecretUpdate::new(status.clone(), runtime, configuration.auth_provider.clone()),
        frames.clone(),
        socket.handle(),
        status.clone(),
    );
    let channels = Channels::new(
        configuration,
        status,
        socket.handle(),
        rpc.handle(),
        frames.clone(),
        Events::new(),
    );
    (channels, frames, rpc)
}

fn channel(channels: &Channels, rpc: &InternalRPC<crate::runtime::DefaultRuntimeKit>) -> Channel {
    let channel = channels
        .create(
            Arc::new(ConnectionCloser::new(
                channels.connection_status.clone(),
                rpc.handle(),
            )),
            None,
        )
        .unwrap();
    channel.set_state(ChannelState::Connected);
    channel
}

fn consumer(
    channel: &Channel,
    rpc: &InternalRPC<crate::runtime::DefaultRuntimeKit>,
    tag: &str,
    no_ack: bool,
) -> Consumer {
    let consumer = Consumer::new(
        tag.into(),
        rpc.handle(),
        None,
        "queue".into(),
        BasicConsumeOptions {
            no_ack,
            ..Default::default()
        },
        FieldTable::default(),
    );
    channel.register_consumer(tag.into(), consumer.clone());
    consumer
}

fn deliver(channels: &Channels, channel: &Channel, tag: u64, consumer: &str) {
    channels
        .handle_frame(AMQPFrame::Method(
            channel.id(),
            AMQPClass::Basic(crate::protocol::basic::AMQPMethod::Deliver(
                crate::protocol::basic::Deliver {
                    consumer_tag: consumer.into(),
                    delivery_tag: tag,
                    redelivered: false,
                    exchange: "".into(),
                    routing_key: "queue".into(),
                },
            )),
        ))
        .unwrap();
}

fn content(channels: &Channels, channel: &Channel, data: &[u8]) {
    channels
        .handle_frame(AMQPFrame::Header(
            channel.id(),
            AMQPContentHeader {
                class_id: 60,
                body_size: data.len() as u64,
                properties: BasicProperties::default(),
            },
        ))
        .unwrap();
    if !data.is_empty() {
        channels
            .handle_frame(AMQPFrame::Body(channel.id(), data.into()))
            .unwrap();
    }
}

fn get_ok(channels: &Channels, channel: &Channel, tag: u64) {
    channels
        .handle_frame(AMQPFrame::Method(
            channel.id(),
            AMQPClass::Basic(crate::protocol::basic::AMQPMethod::GetOk(
                crate::protocol::basic::GetOk {
                    delivery_tag: tag,
                    redelivered: false,
                    exchange: "".into(),
                    routing_key: "queue".into(),
                    message_count: 0,
                },
            )),
        ))
        .unwrap();
}

fn next(consumer: &mut Consumer) -> Poll<Option<Result<crate::message::Delivery>>> {
    Pin::new(consumer).poll_next(&mut Context::from_waker(Waker::noop()))
}

#[test]
fn consumer_and_get_results_keep_their_tags_and_a_pending_get_reports_connection_error() {
    let (channels, _frames, rpc) = fixture();
    let first = channel(&channels, &rpc);
    let second = channel(&channels, &rpc);
    let mut a = consumer(&first, &rpc, "a", false);
    let mut b = consumer(&first, &rpc, "b", true);
    let mut c = consumer(&second, &rpc, "c", false);
    deliver(&channels, &first, 2, "a");
    content(&channels, &first, b"a");
    deliver(&channels, &first, 13, "b");
    content(&channels, &first, b"b");
    let get = first
        .basic_get_completion("queue".into(), BasicGetOptions::default())
        .unwrap();
    get_ok(&channels, &first, 21);
    content(&channels, &first, b"get");
    deliver(&channels, &second, 7, "c");
    content(&channels, &second, b"");
    let later_get = first
        .basic_get_completion("queue".into(), BasicGetOptions::default())
        .unwrap();
    for (consumer, tag, data) in [
        (&mut a, 2, b"a".as_slice()),
        (&mut b, 13, b"b".as_slice()),
        (&mut c, 7, b"".as_slice()),
    ] {
        match next(consumer) {
            Poll::Ready(Some(Ok(delivery))) => {
                assert_eq!(delivery.delivery_tag, tag);
                assert_eq!(delivery.generation, 0);
                assert_eq!(delivery.data, data);
            }
            result => panic!("accepted delivery lost: {result:?}"),
        }
        assert!(next(consumer).is_pending());
    }
    let message = get.try_wait().unwrap().unwrap().unwrap();
    assert_eq!(message.delivery_tag, 21);
    assert_eq!(message.generation, 0);
    assert_eq!(message.data, b"get");
    assert!(later_get.try_wait().is_none());
    // Retirement cannot replace an already completed broker result.
    channels.set_connection_error(
        ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into(),
    );
    assert_eq!(message.data, b"get");
    assert!(
        matches!(later_get.try_wait(), Some(Err(error)) if matches!(error.kind(), ErrorKind::MissingHeartbeatError(_)))
    );
}

#[test]
fn incomplete_deliveries_stay_pending_and_the_get_sink_receives_one_connection_error() {
    let (channels, _frames, rpc) = fixture();
    let first = channel(&channels, &rpc);
    let second = channel(&channels, &rpc);
    let mut consumer = consumer(&first, &rpc, "partial", false);
    deliver(&channels, &first, 13, "partial");
    channels
        .handle_frame(AMQPFrame::Header(
            first.id(),
            AMQPContentHeader {
                class_id: 60,
                body_size: 4,
                properties: BasicProperties::default(),
            },
        ))
        .unwrap();
    channels
        .handle_frame(AMQPFrame::Body(first.id(), vec![1, 2]))
        .unwrap();
    let (send, recv) = std::sync::mpsc::channel();
    let get = second
        .basic_get_completion("queue".into(), BasicGetOptions::default())
        .unwrap()
        .with_sink(move |result| {
            let _ = send.send(result);
        });
    get_ok(&channels, &second, 25);
    channels
        .handle_frame(AMQPFrame::Header(
            second.id(),
            AMQPContentHeader {
                class_id: 60,
                body_size: 4,
                properties: BasicProperties::default(),
            },
        ))
        .unwrap();
    channels
        .handle_frame(AMQPFrame::Body(second.id(), vec![1, 2]))
        .unwrap();
    assert!(next(&mut consumer).is_pending());
    assert!(get.try_wait().is_none());
    drop(get);
    channels.set_connection_error(
        ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into(),
    );
    assert!(
        matches!(recv.try_recv(), Ok(Err(error)) if matches!(error.kind(), ErrorKind::MissingHeartbeatError(_)))
    );
    assert!(recv.try_recv().is_err());
}

#[test]
fn a_queued_delivery_keeps_the_maximum_tag_after_channel_removal() {
    let (channels, _frames, rpc) = fixture();
    let channel = channel(&channels, &rpc);
    let mut consumer = consumer(&channel, &rpc, "maximum", true);
    deliver(&channels, &channel, u64::MAX, "maximum");
    content(&channels, &channel, b"");
    channels
        .remove(
            channel.id(),
            ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into(),
        )
        .unwrap();
    assert!(
        matches!(next(&mut consumer), Poll::Ready(Some(Ok(delivery))) if delivery.delivery_tag == u64::MAX)
    );
}

#[test]
fn reusing_a_channel_number_keeps_each_consumers_queued_delivery() {
    let (channels, _frames, rpc) = fixture();
    channels.configuration.negotiated_config.set_channel_max(1);
    let old = channel(&channels, &rpc);
    let mut old_consumer = consumer(&old, &rpc, "old", false);
    deliver(&channels, &old, 13, "old");
    content(&channels, &old, b"old body");
    old.set_closed(ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into());
    channels
        .remove(
            old.id(),
            ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into(),
        )
        .unwrap();
    let replacement = channel(&channels, &rpc);
    assert_eq!(replacement.id(), old.id());
    let mut new_consumer = consumer(&replacement, &rpc, "new", false);
    deliver(&channels, &replacement, 1, "new");
    content(&channels, &replacement, b"new body");
    assert!(
        matches!(next(&mut old_consumer), Poll::Ready(Some(Ok(delivery))) if delivery.delivery_tag == 13 && delivery.data == b"old body")
    );
    assert!(
        matches!(next(&mut new_consumer), Poll::Ready(Some(Ok(delivery))) if delivery.delivery_tag == 1 && delivery.data == b"new body")
    );
}

#[test]
fn completed_consumer_and_get_results_survive_connection_error() {
    let (channels, _frames, rpc) = fixture();
    let channel = channel(&channels, &rpc);
    let mut consumer = consumer(&channel, &rpc, "failed-candidate", true);
    deliver(&channels, &channel, 13, "failed-candidate");
    content(&channels, &channel, b"old candidate");
    let get = channel
        .basic_get_completion("queue".into(), BasicGetOptions::default())
        .unwrap();
    get_ok(&channels, &channel, 15);
    content(&channels, &channel, b"candidate get");
    channels.set_connection_error(
        ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into(),
    );
    assert!(
        matches!(next(&mut consumer), Poll::Ready(Some(Ok(delivery))) if delivery.delivery_tag == 13 && delivery.generation == 0 && delivery.data == b"old candidate")
    );
    assert!(
        matches!(next(&mut consumer), Poll::Ready(Some(Err(error))) if matches!(error.kind(), ErrorKind::MissingHeartbeatError(_)))
    );
    let message = get.try_wait().unwrap().unwrap().unwrap();
    assert_eq!(message.delivery_tag, 15);
    assert_eq!(message.generation, 0);
    assert_eq!(message.data, b"candidate get");
}
