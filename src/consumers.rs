use crate::{
    BasicProperties, Error,
    consumer::Consumer,
    error_holder::ErrorHolder,
    limits::ConsumerSlot,
    message::Delivery,
    shared::SharedRwLock,
    types::{PayloadSize, ShortString},
};
use std::{
    borrow::Borrow,
    collections::HashMap,
    fmt,
    hash::Hash,
    sync::{RwLockReadGuard, RwLockWriteGuard},
};

/// A registered consumer and its place in the connection's consumer limit,
/// which this entry alone owns: handle clones given to the caller hold none.
struct Registered {
    consumer: Consumer,
    _slot: Option<ConsumerSlot>,
}

impl fmt::Debug for Registered {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.consumer.fmt(f)
    }
}

type Inner = HashMap<ShortString, Registered>;

#[derive(Clone, Default)]
pub(crate) struct Consumers(SharedRwLock<Inner>);

impl Consumers {
    pub(crate) fn register(
        &self,
        tag: ShortString,
        consumer: Consumer,
        slot: Option<ConsumerSlot>,
    ) {
        self.write().insert(
            tag,
            Registered {
                consumer,
                _slot: slot,
            },
        );
    }

    pub(crate) fn deregister<S: Hash + Eq + ?Sized>(&self, consumer_tag: &S)
    where
        ShortString: Borrow<S>,
    {
        if let Some(registered) = self.write().remove(consumer_tag) {
            registered.consumer.cancel();
        }
    }

    pub(crate) fn start_cancel_one<S: Hash + Eq + ?Sized>(&self, consumer_tag: &S)
    where
        ShortString: Borrow<S>,
    {
        if let Some(registered) = self.read().get(consumer_tag) {
            registered.consumer.start_cancel();
        }
    }

    pub(crate) fn start_delivery<S: Hash + Eq + ?Sized, F: FnOnce(ErrorHolder) -> Delivery>(
        &self,
        consumer_tag: &S,
        message: F,
    ) where
        ShortString: Borrow<S>,
    {
        if let Some(registered) = self.read().get(consumer_tag) {
            let consumer = &registered.consumer;
            consumer.start_new_delivery(message(consumer.error()));
        }
    }

    pub(crate) fn handle_content_header_frame<S: Hash + Eq + ?Sized>(
        &self,
        consumer_tag: &S,
        size: PayloadSize,
        properties: BasicProperties,
        reservation: Option<crate::limits::Reservation>,
    ) where
        ShortString: Borrow<S>,
    {
        if let Some(registered) = self.read().get(consumer_tag) {
            registered
                .consumer
                .handle_content_header_frame(size, properties, reservation);
        }
    }

    pub(crate) fn handle_body_frame<S: Hash + Eq + ?Sized>(
        &self,
        consumer_tag: &S,
        remaining_size: PayloadSize,
        payload: Vec<u8>,
    ) where
        ShortString: Borrow<S>,
    {
        if let Some(registered) = self.read().get(consumer_tag) {
            registered
                .consumer
                .handle_body_frame(remaining_size, payload);
        }
    }

    pub(crate) fn drop_prefetched_messages(&self) {
        for registered in self.read().values() {
            registered.consumer.drop_prefetched_messages();
        }
    }

    pub(crate) fn start_cancel(&self) {
        for registered in self.read().values() {
            registered.consumer.start_cancel();
        }
    }

    pub(crate) fn cancel(&self) {
        for (_, registered) in self.write().drain() {
            registered.consumer.cancel();
        }
    }

    pub(crate) fn error(&self, error: Error, recover: bool) {
        for (_, registered) in self.write().drain() {
            if recover {
                registered.consumer.send_error(error.clone());
            } else {
                registered.consumer.set_error(error.clone());
            }
        }
    }

    pub(crate) fn topology(&self) -> Vec<Consumer> {
        self.read()
            .values()
            .map(|registered| registered.consumer.clone())
            .collect()
    }

    fn read(&self) -> RwLockReadGuard<'_, Inner> {
        self.0.read()
    }

    fn write(&self) -> RwLockWriteGuard<'_, Inner> {
        self.0.write()
    }
}

impl fmt::Debug for Consumers {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_tuple("Consumers");
        if let Some(consumers) = self.0.try_read() {
            debug.field(&*consumers);
        }
        debug.finish()
    }
}
