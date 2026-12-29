use super::topology_collection_tests::channel;
use super::*;
use std::sync::mpsc;

#[test]
fn rpc_completion_reaches_the_sink_before_or_after_waiter_drop() {
    for ready in [false, true] {
        let (channel, _rpc) = channel(crate::ConnectionProperties::default());
        let (send, recv) = mpsc::channel();
        let completion = channel
            .queue_declare_completion(
                "".into(),
                QueueDeclareOptions::default(),
                FieldTable::default(),
            )
            .unwrap()
            .with_sink(move |result| send.send(result).unwrap());
        assert!(channel.frames.pop().is_some());
        let reply = || {
            channel
                .receive_method(AMQPClass::Queue(protocol::queue::AMQPMethod::DeclareOk(
                    protocol::queue::DeclareOk {
                        queue: "peer-name".into(),
                        message_count: 7,
                        consumer_count: 3,
                    },
                )))
                .unwrap()
        };
        if ready {
            reply();
        }
        drop(completion);
        if !ready {
            reply();
        }
        let queue = recv.try_recv().unwrap().unwrap();
        assert_eq!(queue.name().as_str(), "peer-name");
        assert_eq!(queue.message_count(), 7);
        assert_eq!(queue.consumer_count(), 3);
        channel.set_connection_error(
            ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into(),
        );
        assert!(recv.try_recv().is_err());
    }
}

#[test]
fn get_completion_keeps_body_reservation_empty_and_error_results() {
    for ready in [false, true] {
        for outcome in 0..3 {
            let (channel, _rpc) = channel(
                crate::ConnectionProperties::default().with_receive_limits(crate::ReceiveLimits {
                    message_bytes: 4,
                    retained_bytes: 4,
                    retained_messages: 1,
                }),
            );
            let (send, recv) = mpsc::channel();
            let completion = channel
                .basic_get_completion("queue".into(), BasicGetOptions::default())
                .unwrap()
                .with_sink(move |result| send.send(result).unwrap());
            assert!(channel.frames.pop().is_some());
            let reply = || match outcome {
                0 => {
                    channel
                        .receive_method(AMQPClass::Basic(protocol::basic::AMQPMethod::GetOk(
                            protocol::basic::GetOk {
                                delivery_tag: 13,
                                redelivered: true,
                                exchange: "".into(),
                                routing_key: "queue".into(),
                                message_count: 2,
                            },
                        )))
                        .unwrap();
                    channel
                        .handle_content_header_frame(60, 4, BasicProperties::default())
                        .unwrap();
                    channel.handle_body_frame(vec![1, 2]).unwrap();
                    assert!(recv.try_recv().is_err());
                    channel.handle_body_frame(vec![3, 4]).unwrap();
                }
                1 => channel
                    .receive_method(AMQPClass::Basic(protocol::basic::AMQPMethod::GetEmpty(
                        protocol::basic::GetEmpty {},
                    )))
                    .unwrap(),
                _ => {
                    // The native owner cancels expected replies when a physical
                    // connection fails; this harness does not run its RPC pump.
                    let error: Error =
                        ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into();
                    channel.set_connection_error(error.clone());
                    channel.frames.clear_expected_replies(channel.id, error);
                }
            };
            if ready {
                reply();
            }
            drop(completion);
            if !ready {
                reply();
            }
            let result = recv.try_recv().unwrap();
            match outcome {
                0 => {
                    let message = result.unwrap().unwrap();
                    assert_eq!(message.delivery_tag, 13);
                    assert_eq!(message.generation, channel.status.generation());
                    assert_eq!(message.data, [1, 2, 3, 4]);
                    let budget = channel.configuration.budget.as_ref().unwrap();
                    assert!(budget.reserve(1).is_err());
                    channel.set_connection_error(
                        ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into(),
                    );
                    assert_eq!(message.data, [1, 2, 3, 4]);
                    drop(message);
                    assert!(budget.reserve(4).is_ok());
                }
                1 => assert!(matches!(result, Ok(None))),
                _ => assert!(
                    matches!(result, Err(error) if matches!(error.kind(), ErrorKind::MissingHeartbeatError(_)))
                ),
            }
            assert!(recv.try_recv().is_err());
        }
    }
}

#[test]
fn confirm_completion_keeps_ack_nack_returned_message_and_error() {
    for ready in [false, true] {
        for outcome in 0..3 {
            let (channel, _rpc) = channel(crate::ConnectionProperties::default());
            let (send, recv) = mpsc::channel();
            channel.status.set_confirm();
            let completion = channel
                .acknowledgements
                .register_pending(true)
                .unwrap()
                .into_completion()
                .with_sink(move |result| send.send(result).unwrap());
            let reply = || {
                if outcome == 2 {
                    channel.set_connection_error(
                        ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into(),
                    );
                    return;
                }
                channel
                    .receive_method(AMQPClass::Basic(protocol::basic::AMQPMethod::Return(
                        protocol::basic::Return {
                            reply_code: 312,
                            reply_text: "NO_ROUTE".into(),
                            exchange: "".into(),
                            routing_key: "missing".into(),
                        },
                    )))
                    .unwrap();
                channel
                    .handle_content_header_frame(60, 4, BasicProperties::default())
                    .unwrap();
                channel.handle_body_frame(vec![1, 2, 3, 4]).unwrap();
                if outcome == 0 {
                    channel
                        .receive_method(AMQPClass::Basic(protocol::basic::AMQPMethod::Ack(
                            protocol::basic::Ack {
                                delivery_tag: 1,
                                multiple: false,
                            },
                        )))
                        .unwrap();
                } else {
                    channel
                        .receive_method(AMQPClass::Basic(protocol::basic::AMQPMethod::Nack(
                            protocol::basic::Nack {
                                delivery_tag: 1,
                                multiple: false,
                                requeue: false,
                            },
                        )))
                        .unwrap();
                }
            };
            if ready {
                reply();
            }
            drop(completion);
            if !ready {
                reply();
            }
            let result = recv.try_recv().unwrap();
            if outcome == 2 {
                assert!(
                    matches!(result, Err(error) if matches!(error.kind(), ErrorKind::MissingHeartbeatError(_)))
                );
            } else {
                let confirmation = result.unwrap();
                assert_eq!(confirmation.is_ack(), outcome == 0);
                assert_eq!(confirmation.is_nack(), outcome == 1);
                let message = confirmation.take_message().unwrap();
                assert_eq!(message.reply_code, 312);
                assert_eq!(message.data, [1, 2, 3, 4]);
            }
            assert!(recv.try_recv().is_err());
        }
    }
}

#[test]
fn abandoned_publish_write_hands_its_confirm_to_the_owner() {
    let (channel, _rpc) = channel(crate::ConnectionProperties::default());
    channel.status.set_confirm();
    let (send, recv) = mpsc::channel();
    let completion = channel
        .basic_publish_completion(
            "".into(),
            "queue".into(),
            BasicPublishOptions::default(),
            b"body",
            BasicProperties::default(),
        )
        .unwrap()
        .with_sink(move |result| send.send(result).unwrap());
    drop(completion);
    // Serialization ownership advances only when the real frame owner resolves it.
    while let Some(frame) = channel.frames.pop() {
        frame.into_serialized_frame(1).1.resolve();
    }
    let confirm = recv.try_recv().unwrap().unwrap();
    let (send, recv) = mpsc::channel();
    drop(
        confirm
            .into_completion()
            .with_sink(move |result| send.send(result).unwrap()),
    );
    channel.acknowledgements.nack(1).unwrap();
    assert!(matches!(recv.try_recv(), Ok(Ok(Confirmation::Nack(None)))));
}

#[test]
fn split_publish_observes_the_last_write_even_before_dispatch_returns() {
    for blocked in [true, false] {
        let (channel, _rpc) = channel(crate::ConnectionProperties::default());
        let (send, written) = mpsc::channel();
        let (confirmed, confirmation) = mpsc::channel();
        crate::observe_dispatch(
            || {
                let write = channel.basic_publish_split_completion(
                    "".into(),
                    "queue".into(),
                    BasicPublishOptions::default(),
                    b"body",
                    BasicProperties::default(),
                    move |result| confirmed.send(result).unwrap(),
                )?;
                assert!(matches!(
                    confirmation.try_recv(),
                    Ok(Ok(Confirmation::NotRequested))
                ));
                if blocked {
                    // Flow is off. The writer cannot take the publication.
                    channel.frames.set_flow(channel.id(), false);
                    assert!(channel.frames.pop().is_none());
                } else {
                    // Keep dispatch parked before it can return the receiver.
                    // Writing the method and header still leaves the body owed.
                    let write_next = || {
                        let frame = channel.frames.pop().unwrap();
                        frame.into_serialized_frame(1).1.resolve();
                    };
                    write_next();
                    write_next();
                    assert!(matches!(written.try_recv(), Err(mpsc::TryRecvError::Empty)));
                    write_next();
                    assert!(matches!(written.try_recv(), Ok(Ok(()))));
                }
                Ok(write)
            },
            move |result| send.send(result).unwrap(),
        );
        if blocked {
            assert!(matches!(written.try_recv(), Err(mpsc::TryRecvError::Empty)));
            channel.frames.drop_pending(
                ErrorKind::MissingHeartbeatError(std::time::Duration::from_secs(2)).into(),
            );
            assert!(matches!(
                written.try_recv(),
                Ok(Err(error)) if matches!(error.kind(), ErrorKind::MissingHeartbeatError(_))
            ));
        }
    }
}

#[test]
fn split_publish_keeps_confirm_on_write_failure() {
    for write_ok in [false, true] {
        for confirm_first in [false, true] {
            for ack in [false, true] {
                for returned in [false, true] {
                    let (channel, _rpc) =
                        channel(crate::ConnectionProperties::default().with_receive_limits(
                            crate::ReceiveLimits {
                                message_bytes: 4,
                                retained_bytes: 4,
                                retained_messages: 1,
                            },
                        ));
                    channel.status.set_confirm();
                    let (write_send, write_recv) = mpsc::channel();
                    let (confirm_send, confirm_recv) = mpsc::channel();
                    let write = channel
                        .basic_publish_split_completion(
                            "".into(),
                            "missing".into(),
                            BasicPublishOptions {
                                mandatory: returned,
                                ..Default::default()
                            },
                            b"body",
                            BasicProperties::default(),
                            move |value| {
                                let _ = confirm_send.send(value);
                            },
                        )
                        .unwrap();
                    drop(write.with_sink(move |value| {
                        let _ = write_send.send(value);
                    }));
                    let write = || {
                        while let Some(frame) = channel.frames.pop() {
                            let sending = frame.into_serialized_frame(1).1;
                            if write_ok {
                                sending.resolve();
                            } else {
                                sending.reject(
                                    ErrorKind::MissingHeartbeatError(
                                        std::time::Duration::from_secs(2),
                                    )
                                    .into(),
                                );
                            }
                        }
                    };
                    let confirm = || {
                        if returned {
                            channel
                                .receive_method(AMQPClass::Basic(
                                    protocol::basic::AMQPMethod::Return(protocol::basic::Return {
                                        reply_code: 312,
                                        reply_text: "NO_ROUTE".into(),
                                        exchange: "".into(),
                                        routing_key: "missing".into(),
                                    }),
                                ))
                                .unwrap();
                            channel
                                .handle_content_header_frame(60, 4, BasicProperties::default())
                                .unwrap();
                            channel.handle_body_frame(vec![1, 2, 3, 4]).unwrap();
                        }
                        if ack {
                            channel.acknowledgements.ack(1).unwrap();
                        } else {
                            channel.acknowledgements.nack(1).unwrap();
                        }
                    };
                    if confirm_first {
                        confirm();
                        write();
                    } else {
                        write();
                        assert!(confirm_recv.try_recv().is_err());
                        confirm();
                    }
                    let written = write_recv.try_recv().unwrap();
                    assert_eq!(written.is_ok(), write_ok);
                    if let Err(error) = written {
                        assert!(matches!(error.kind(), ErrorKind::MissingHeartbeatError(_)));
                    }
                    // The legacy consumer cannot take the split owner's verdict or return.
                    assert!(channel.returned_messages.drain().is_empty());
                    let confirmation = confirm_recv.try_recv().unwrap().unwrap();
                    assert_eq!(confirmation.is_ack(), ack);
                    assert_eq!(confirmation.is_nack(), !ack);
                    let message = confirmation.take_message();
                    assert_eq!(message.is_some(), returned);
                    let budget = channel.configuration.budget.as_ref().unwrap();
                    if let Some(message) = message {
                        assert_eq!(message.reply_code, 312);
                        assert_eq!(message.data, [1, 2, 3, 4]);
                        assert!(budget.reserve(1).is_err());
                        drop(message);
                    }
                    assert!(budget.reserve(4).is_ok());
                    assert!(write_recv.try_recv().is_err());
                    assert!(confirm_recv.try_recv().is_err());
                }
            }
        }
    }
    let (channel, _rpc) = channel(crate::ConnectionProperties::default());
    let (confirm_send, confirm_recv) = mpsc::channel();
    let write = channel
        .basic_publish_split_completion(
            "".into(),
            "queue".into(),
            BasicPublishOptions::default(),
            b"",
            BasicProperties::default(),
            move |value| {
                let _ = confirm_send.send(value);
            },
        )
        .unwrap();
    assert!(matches!(
        confirm_recv.try_recv(),
        Ok(Ok(Confirmation::NotRequested))
    ));
    while let Some(frame) = channel.frames.pop() {
        frame.into_serialized_frame(1).1.resolve();
    }
    assert!(matches!(write.try_wait(), Some(Ok(()))));
}

#[tokio::test]
async fn split_publish_generation_refusal_retires_its_confirm_registration() {
    use crate::{
        configuration::Configuration, connection_closer::ConnectionCloser, events::Events,
        heartbeat::Heartbeat, internal_rpc::InternalRPC, secret_update::SecretUpdate,
        socket_state::SocketState,
    };
    let runtime = crate::runtime::default_runtime().unwrap();
    let configuration = Configuration::new(
        &"amqp://localhost/%2f".parse().unwrap(),
        crate::ConnectionProperties::default(),
    );
    configuration.negotiated_config.set_channel_max(16);
    let status = ConnectionStatus::default();
    status.set_state(ConnectionState::Connected);
    let socket = SocketState::default();
    let frames = Frames::default();
    let rpc = InternalRPC::new(
        runtime.clone(),
        Heartbeat::new(status.clone(), runtime.clone()),
        SecretUpdate::new(status.clone(), runtime, configuration.auth_provider.clone()),
        frames.clone(),
        socket.handle(),
        status.clone(),
    );
    let handle = rpc.handle();
    let channels = crate::channels::Channels::new(
        configuration,
        status.clone(),
        socket.handle(),
        handle.clone(),
        frames.clone(),
        Events::new(),
    );
    let closer = Arc::new(ConnectionCloser::new(status, handle.clone()));
    closer.noop();
    let channel = channels.create(closer, None).unwrap();
    channel.set_state(ChannelState::Connected);
    channel.status.set_confirm();
    let stale = channel.at_generation(channel.status.generation() + 1);
    let (confirm_send, confirm_recv) = mpsc::channel();
    let error = stale
        .basic_publish_split_completion(
            "".into(),
            "queue".into(),
            BasicPublishOptions::default(),
            b"body",
            BasicProperties::default(),
            move |value| {
                let _ = confirm_send.send(value);
            },
        )
        .unwrap_err();
    assert!(matches!(error.kind(), ErrorKind::StaleGeneration));
    assert!(frames.pop().is_none());
    let pending = channel.acknowledgements.wait_for_pending().unwrap();
    rpc.start(channels);
    // The pending completion is the barrier for the real RPC owner's error path.
    assert!(matches!(
        pending.await.unwrap_err().kind(),
        ErrorKind::StaleGeneration
    ));
    // The confirmation registered at the refused admission reaches its sink as
    // the refusal, not as a peer confirmation.
    assert!(matches!(
        confirm_recv.try_recv().unwrap().unwrap_err().kind(),
        ErrorKind::StaleGeneration
    ));
    assert!(frames.pop().is_none());
    handle.task_scope.stop();
}

#[test]
fn single_and_batch_confirms_keep_returns_with_the_eligible_tag() {
    use protocol::basic::{self, AMQPMethod as Method};
    for multiple in [false, true] {
        for nack in [false, true] {
            for (all, observed) in [(false, false), (false, true), (true, false), (true, true)] {
                if all && !multiple {
                    continue;
                }
                let (channel, _rpc) = channel(crate::ConnectionProperties::default());
                channel.status.set_confirm();
                let (notify, noticed) = mpsc::channel();
                let watched = channel.clone();
                if observed {
                    channel.observe_confirmed_return(move |message| {
                        // The publish still waits, and nothing is locked.
                        assert!(watched.return_pending());
                        assert!(watched.returned_messages.has_return());
                        notify.send(message).unwrap();
                    });
                }
                let publish = |mandatory, key: &'static str| {
                    let (send, recv) = mpsc::channel();
                    let write = channel
                        .basic_publish_split_completion(
                            "".into(),
                            key.into(),
                            BasicPublishOptions {
                                mandatory,
                                ..Default::default()
                            },
                            key.as_bytes(),
                            BasicProperties::default(),
                            move |result| send.send(result).unwrap(),
                        )
                        .unwrap();
                    while let Some(frame) = channel.frames.pop() {
                        frame.into_serialized_frame(1).1.resolve();
                    }
                    drop(write);
                    recv
                };
                let a = publish(false, "aa");
                let b = publish(true, "bb");
                assert!(channel.return_pending());
                let receive = |m| channel.receive_method(AMQPClass::Basic(m)).unwrap();
                receive(Method::Return(basic::Return {
                    reply_code: 312,
                    reply_text: "NO_ROUTE".into(),
                    exchange: "".into(),
                    routing_key: "bb".into(),
                }));
                channel
                    .handle_content_header_frame(60, 2, BasicProperties::default())
                    .unwrap();
                assert!(noticed.try_recv().is_err());
                channel.handle_body_frame(b"bb".to_vec()).unwrap();
                assert!(channel.returned_messages.has_return());
                let confirm = |delivery_tag| {
                    receive(if nack {
                        Method::Nack(basic::Nack {
                            delivery_tag,
                            multiple,
                            requeue: false,
                        })
                    } else {
                        Method::Ack(basic::Ack {
                            delivery_tag,
                            multiple,
                        })
                    })
                };
                if !multiple {
                    confirm(1);
                    assert!(channel.return_pending());
                }
                confirm(if all { 0 } else { 2 });
                assert!(!channel.return_pending());
                let message = |confirmation| match confirmation {
                    Confirmation::Ack(message) if !nack => message,
                    Confirmation::Nack(message) if nack => message,
                    _ => panic!("wrong confirmation"),
                };
                assert!(message(a.try_recv().unwrap().unwrap()).is_none());
                // One place has the message: its observer, or the confirmation.
                let confirmed = message(b.try_recv().unwrap().unwrap());
                assert_eq!(confirmed.is_none(), observed);
                let returned = confirmed.or_else(|| noticed.try_recv().ok()).unwrap();
                assert_eq!(
                    (returned.reply_code, returned.delivery.routing_key.as_str()),
                    (312, "bb")
                );
                assert_eq!(returned.delivery.data, b"bb");
                assert!(!channel.returned_messages.has_return());
            }
        }
    }
}
