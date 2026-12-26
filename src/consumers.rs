use crate::{
    Error, ErrorKind, Result,
    consumer::{CancelExchange, Consumer, Retirement},
    limits::ConsumerSlot,
    shared::SharedRwLock,
    types::ShortString,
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
    retirement: Retirement,
}

impl Registered {
    fn retire(&mut self, result: Result<()>) {
        if let Some(sink) = self.retirement.take() {
            sink.finish(result.map(|()| None), None);
        }
    }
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
        original: Option<Consumer>,
        create: impl FnOnce() -> Consumer,
        slot: Option<ConsumerSlot>,
        retirement: Retirement,
    ) -> Option<Consumer> {
        let mut entries = self.write();
        use std::collections::hash_map::Entry;
        let entry = match entries.entry(tag) {
            Entry::Vacant(entry) => entry,
            // Recovery may redeclare the very same consumer on the restored channel.
            Entry::Occupied(entry) => return original.filter(|c| *c == entry.get().consumer),
        };
        let consumer = original.unwrap_or_else(create);
        entry.insert(Registered {
            consumer: consumer.clone(),
            _slot: slot,
            retirement,
        });
        Some(consumer)
    }

    pub(crate) fn deregister<S: Hash + Eq + ?Sized>(&self, consumer_tag: &S)
    where
        ShortString: Borrow<S>,
    {
        let mut entries = self.write();
        if let Some(registered) = entries.get_mut(consumer_tag) {
            registered.retire(Ok(()));
            registered.consumer.cancel_by_peer();
            entries.remove(consumer_tag);
        }
    }

    pub(crate) fn contains(&self, tag: &str) -> bool {
        self.read().contains_key(tag)
    }

    pub(crate) fn get(&self, tag: &ShortString) -> Option<Consumer> {
        self.read().get(tag).map(|entry| entry.consumer.clone())
    }

    /// Admit an exchange or join the original one, independently of tag reuse.
    /// The wire callback can complete synchronously and never enters this registry.
    pub(crate) fn cancel_exact(
        &self,
        consumer: &Consumer,
        dispatch: impl FnOnce(Consumer, CancelExchange),
    ) -> Result<Option<CancelExchange>> {
        let mut entries = self.write();
        if let Some(exchange) = consumer.cancel_exchange() {
            return Ok(Some(exchange));
        }
        if consumer.retired_before_cancel() {
            return Ok(None);
        }
        let entry = entries
            .get_mut(&consumer.tag())
            .filter(|entry| entry.consumer == *consumer)
            .ok_or_else(|| Error::from(ErrorKind::StaleGeneration))?;
        if entry
            .retirement
            .as_ref()
            .is_some_and(|sink| !sink.try_issue())
        {
            return Err(ErrorKind::StaleGeneration.into());
        }
        let exchange = CancelExchange::new(entry.retirement.take());
        entry.consumer.start_cancel_exchange(exchange.clone());
        dispatch(entry.consumer.clone(), exchange.clone());
        Ok(Some(exchange))
    }

    pub(crate) fn finish_cancel(&self, tag: &ShortString, target: Option<&Consumer>) {
        let mut entries = self.write();
        if let Some(entry) = entries
            .get_mut(tag)
            .filter(|entry| Some(&entry.consumer) == target)
        {
            entry.retire(Ok(()));
            entry.consumer.cancel();
            entries.remove(tag);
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
        for (_, mut registered) in self.write().drain() {
            registered.retire(Ok(()));
            registered.consumer.cancel();
        }
    }

    pub(crate) fn error(&self, error: Error, recover: bool) {
        for (_, mut registered) in self.write().drain() {
            registered.retire(Err(error.clone()));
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
