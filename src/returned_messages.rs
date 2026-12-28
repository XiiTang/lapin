use crate::{
    BasicProperties, Promise,
    message::{BasicReturnMessage, ReturnNotice},
    publisher_confirm::Confirmation,
    types::PayloadSize,
};
use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard},
};
use tracing::{trace, warn};

type ReturnObserver = Box<dyn FnOnce(ReturnNotice) + Send>;

#[derive(Clone, Default)]
pub(crate) struct ReturnedMessages(Arc<Mutex<Inner>>);

impl ReturnedMessages {
    pub(crate) fn discard_non_confirm_returns(&self) {
        self.lock_inner().discard_non_confirm = true;
    }

    pub(crate) fn start_new_delivery(&self, message: BasicReturnMessage) {
        self.lock_inner().current_message = Some(message);
    }

    pub(crate) fn handle_content_header_frame(
        &self,
        size: PayloadSize,
        properties: BasicProperties,
        reservation: Option<crate::limits::Reservation>,
        confirm_mode: bool,
    ) {
        self.lock_inner()
            .handle_content_header_frame(size, properties, reservation, confirm_mode);
    }

    pub(crate) fn handle_body_frame(
        &self,
        remaining_size: PayloadSize,
        payload: Vec<u8>,
        confirm_mode: bool,
    ) {
        self.lock_inner()
            .handle_body_frame(remaining_size, payload, confirm_mode);
    }

    pub(crate) fn drain(&self) -> Vec<BasicReturnMessage> {
        self.lock_inner().drain()
    }

    pub(crate) fn register_dropped_confirm(&self, promise: Promise<Confirmation>) {
        self.lock_inner().register_dropped_confirm(promise);
    }

    pub(crate) fn has_return(&self) -> bool {
        self.lock_inner().waiting_message.is_some()
    }

    /// Ends the returnable publish, with its observer.
    pub(crate) fn take_return(&self) -> Option<BasicReturnMessage> {
        let mut inner = self.lock_inner();
        let observer = inner.observer.take();
        let message = inner.waiting_message.take();
        drop(inner);
        drop(observer);
        message
    }

    pub(crate) fn observe_return(&self, observer: ReturnObserver) {
        let replaced = self.lock_inner().observer.replace(observer);
        drop(replaced);
    }

    /// Hands a complete return to its publish's observer. The caller holds no
    /// channel lock.
    pub(crate) fn report_return(&self) {
        let news = self.lock_inner().news.take();
        if let Some((observer, notice)) = news {
            observer(notice);
        }
    }

    pub(crate) fn clear_dropped_confirms(&self) {
        self.lock_inner().dropped_confirms.clear();
    }

    fn lock_inner(&self) -> MutexGuard<'_, Inner> {
        self.0.lock().unwrap_or_else(|e| e.into_inner())
    }
}

impl fmt::Debug for ReturnedMessages {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("ReturnedMessages");
        if let Ok(inner) = self.0.try_lock() {
            debug
                .field("waiting_message", &inner.waiting_message)
                .field("messages", &inner.messages)
                .field("non_confirm_messages", &inner.non_confirm_messages);
        }
        debug.finish()
    }
}

#[derive(Default)]
struct Inner {
    discard_non_confirm: bool,
    observer: Option<ReturnObserver>,
    news: Option<(ReturnObserver, ReturnNotice)>,
    current_message: Option<BasicReturnMessage>,
    non_confirm_messages: Vec<BasicReturnMessage>,
    waiting_message: Option<BasicReturnMessage>,
    messages: Vec<BasicReturnMessage>,
    dropped_confirms: Vec<Promise<Confirmation>>,
}

impl Inner {
    fn handle_content_header_frame(
        &mut self,
        size: PayloadSize,
        properties: BasicProperties,
        reservation: Option<crate::limits::Reservation>,
        confirm_mode: bool,
    ) {
        if let Some(message) = self.current_message.as_mut() {
            message.properties = properties;
            message.reservation = reservation;
        }
        if size == 0 {
            self.new_delivery_complete(confirm_mode);
        }
    }

    fn handle_body_frame(
        &mut self,
        remaining_size: PayloadSize,
        payload: Vec<u8>,
        confirm_mode: bool,
    ) {
        if let Some(message) = self.current_message.as_mut() {
            message.receive_content(payload);
        }
        if remaining_size == 0 {
            self.new_delivery_complete(confirm_mode);
        }
    }

    fn new_delivery_complete(&mut self, confirm_mode: bool) {
        if let Some(message) = self.current_message.take() {
            warn!("Server returned us a message");
            if confirm_mode {
                self.news = self
                    .observer
                    .take()
                    .map(|observer| (observer, ReturnNotice::of(&message)));
                self.waiting_message = Some(message);
            } else if !self.discard_non_confirm {
                self.non_confirm_messages.push(message);
            }
        }
    }

    fn process_dropped_confirm(
        &mut self,
        promise: Promise<Confirmation>,
        messages: Option<&mut Vec<BasicReturnMessage>>,
    ) {
        let messages = messages.unwrap_or(&mut self.messages);

        if let Some(confirmation) = promise.try_wait() {
            if let Ok(Confirmation::Nack(Some(message))) | Ok(Confirmation::Ack(Some(message))) =
                confirmation
            {
                trace!("PublisherConfirm was carrying a message, storing it");
                messages.push(message);
            } else {
                trace!("PublisherConfirm was ready but didn't carry a message, discarding");
            }
        } else {
            trace!("PublisherConfirm wasn't ready yet, storing it for further use");
            self.dropped_confirms.push(promise);
        }
    }

    fn register_dropped_confirm(&mut self, promise: Promise<Confirmation>) {
        trace!("Registering new dropped PublisherConfirm");
        self.process_dropped_confirm(promise, None)
    }

    fn drain(&mut self) -> Vec<BasicReturnMessage> {
        let mut messages = std::mem::take(&mut self.messages);
        if !self.non_confirm_messages.is_empty() {
            let mut non_confirm_messages = std::mem::take(&mut self.non_confirm_messages);
            non_confirm_messages.append(&mut messages);
            messages = non_confirm_messages;
        }
        let before = self.dropped_confirms.len();
        if before != 0 {
            for promise in std::mem::take(&mut self.dropped_confirms) {
                self.process_dropped_confirm(promise, Some(&mut messages))
            }
            trace!(
                %before,
                after=%self.dropped_confirms.len(),
                "PublisherConfirms processed"
            );
        }
        messages
    }
}

#[test]
fn returns_without_a_reader_release_the_shared_budget_at_completion() {
    use crate::limits::{Budget, ReceiveLimits};
    let budget = Budget::new(ReceiveLimits {
        message_bytes: 1,
        retained_bytes: 1,
        retained_messages: 64,
    });
    let tx = ReturnedMessages::default();
    tx.discard_non_confirm_returns();
    let normal = ReturnedMessages::default();
    for (owner, count) in [(&tx, 65), (&normal, 1)] {
        for _ in 0..count {
            owner.start_new_delivery(BasicReturnMessage::new(
                "".into(),
                "missing".into(),
                312,
                "no route".into(),
                Default::default(),
            ));
            owner.handle_content_header_frame(
                0,
                Default::default(),
                Some(budget.reserve(0).unwrap()),
                false,
            );
        }
        owner.start_new_delivery(BasicReturnMessage::new(
            "".into(),
            "missing".into(),
            312,
            "no route".into(),
            Default::default(),
        ));
        owner.handle_content_header_frame(
            1,
            Default::default(),
            Some(budget.reserve(1).unwrap()),
            false,
        );
        assert!(!budget.has_room(1));
        owner.handle_body_frame(0, vec![1], false);
    }
    assert!(tx.drain().is_empty());
    assert_eq!(normal.drain().len(), 2);
    assert!(budget.has_room(1));
}
