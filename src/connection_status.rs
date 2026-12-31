use crate::error::ReceivedClose;
use crate::{
    Error, ErrorKind, Result,
    connection_step::{HandshakeResolver, WeakHandshakeResolver},
    types::ShortString,
    uri::AMQPUri,
};
use std::{
    fmt,
    sync::{Arc, Mutex, MutexGuard, RwLock, RwLockReadGuard, RwLockWriteGuard},
};

/// Shared, cheaply cloneable view of a connection's current state.
///
/// Obtained from [`Connection::status`].
///
/// [`Connection::status`]: crate::Connection::status
#[derive(Clone, Default)]
pub struct ConnectionStatus(Arc<Inner>);

impl ConnectionStatus {
    pub(crate) fn new(uri: &AMQPUri) -> Self {
        Self(Arc::new(Inner {
            vhost: uri.vhost.as_str().into(),
            username: uri.authority.userinfo.username.clone(),
            state: RwLock::new(StateInner::default()),
            shutdown: Mutex::new(()),
        }))
    }

    // Serializes receive admission with shutdown effects, including driver stop.
    // Acquire before any channel lock; never hold a channel lock on entry.
    pub(crate) fn shutdown_guard(&self) -> MutexGuard<'_, ()> {
        self.0.shutdown.lock().unwrap_or_else(|e| e.into_inner())
    }

    /// Selects a frame rejection as this connection's end, unless one is
    /// already selected or the connection is over.
    pub(crate) fn admit_rejection(&self, error: Error) -> bool {
        let mut inner = self.write();
        if inner.rejection.is_some()
            || inner.error.is_some()
            || matches!(
                inner.state,
                ConnectionState::Closed | ConnectionState::Error
            )
        {
            return false;
        }
        inner.error = Some(error.clone());
        inner.rejection = Some(error);
        true
    }

    pub(crate) fn set_accept_consumer_cancel_ok(&self, offered: bool) {
        self.write().accept_consumer_cancel_ok = offered;
    }

    pub(crate) fn accept_consumer_cancel_ok(&self) -> bool {
        self.read().accept_consumer_cancel_ok
    }

    /// Only a complete Connection.Open write permits a rejection reply
    /// on this transport (AMQP 0-9-1 §2.2.4).
    pub(crate) fn open_written(&self) -> bool {
        self.read().open_written
    }

    pub(crate) fn set_open_written(&self, written: bool) {
        self.write().open_written = written;
    }

    pub(crate) fn rejection(&self) -> Option<Error> {
        self.read().rejection.clone()
    }

    pub(crate) fn set_handshake(&self, resolver: &HandshakeResolver) {
        self.write().handshake = resolver.downgrade();
    }

    pub(crate) fn reject_handshake(&self, error: Error) {
        let handshake = self.read().handshake.upgrade();
        if let Some(handshake) = handshake {
            handshake.reject(error);
        }
    }

    pub(crate) fn defer_handshake_close(&self, error: Error) -> Option<HandshakeResolver> {
        self.read().handshake.defer_close(error)
    }

    pub(crate) fn state(&self) -> ConnectionState {
        self.read().state
    }

    pub(crate) fn set_state(&self, state: ConnectionState) -> ConnectionState {
        let mut inner = self.write();
        std::mem::replace(&mut inner.state, state)
    }

    /// Selects `error` as this connection's end where it is raised, unless
    /// one is already selected, and returns the selected end. Callers hold
    /// the shutdown guard, which frame dispatch also holds, so no frame is
    /// dispatched between a selection and the dispatch check that follows.
    pub(crate) fn select_end(&self, error: Error) -> Error {
        self.write().error.get_or_insert(error).clone()
    }

    /// The error selected as this connection's end, if any: the first of a
    /// frame rejection, an accepted peer Close, the peer-reply limit
    /// selected while the frame that raised it is dispatched (and applied
    /// later on the RPC worker), or an error applied before the transition
    /// into [`ConnectionState::Error`]. The selected error is available even
    /// when a full event queue omits its notification. Pending completions use
    /// this error, except that a handshake held by the authentication guard
    /// can report `ConnectionAborted` on teardown. A write accepted by the
    /// socket between selection and application completes as written. No
    /// frame is dispatched after selection.
    #[must_use]
    pub fn error(&self) -> Option<Error> {
        self.read().error.clone()
    }

    pub(crate) fn handshake_failure(&self, error: Error) -> Error {
        if !matches!(error.kind(), ErrorKind::InvalidConnectionState(_)) {
            return error;
        }
        // A failed dial leaves its error in poison before teardown can
        // mark the driver stopped. After a successful dial use the I/O end.
        let state = self.read();
        state
            .poison
            .as_ref()
            .or(state.error.as_ref())
            .cloned()
            .unwrap_or(error)
    }

    pub(crate) fn set_connecting(&self) -> Result<()> {
        self.write().set_connecting()
    }

    pub(crate) fn set_reconnecting(&self) {
        self.write().set_reconnecting();
    }

    /// The virtual host this connection is attached to.
    #[must_use]
    pub fn vhost(&self) -> ShortString {
        self.0.vhost.clone()
    }

    /// The username used to authenticate this connection.
    #[must_use]
    pub fn username(&self) -> String {
        self.0.username.clone()
    }

    pub(crate) fn block(&self) {
        self.write().blocked = true;
    }

    pub(crate) fn unblock(&self) {
        self.write().blocked = false;
    }

    /// Returns `true` while writes are held by the broker's `Connection.Blocked`.
    /// A peer's closing handshake or a local protocol violation releases this
    /// hold for its mandatory CloseOk or Close.
    #[must_use]
    pub fn blocked(&self) -> bool {
        self.read().blocked
    }

    /// Returns `true` if the connection is in [`ConnectionState::Connected`].
    #[must_use]
    pub fn connected(&self) -> bool {
        self.state() == ConnectionState::Connected
    }

    pub(crate) fn ensure_connected(&self) -> Result<()> {
        if !self.connected() {
            return Err(self.state_error());
        }
        Ok(())
    }

    pub(crate) fn state_error(&self) -> Error {
        let inner = self.read();
        Error::from(ErrorKind::InvalidConnectionState(inner.state))
            .with_remote_close(inner.remote_close.clone())
    }

    pub(crate) fn set_remote_close(&self, close: Arc<ReceivedClose>) -> Arc<ReceivedClose> {
        self.write().remote_close.get_or_insert(close).clone()
    }

    // An invalid channel Close can end the connection too. Retain its facts
    // at the terminal boundary without inferring its scope from the error kind.
    pub(crate) fn retain_remote_close(&self, error: Error) -> Error {
        let mut inner = self.write();
        if inner.remote_close.is_none() {
            inner.remote_close = error.remote_close_shared();
        }
        error.with_remote_close(inner.remote_close.clone())
    }

    pub(crate) fn remote_close(&self) -> Option<Arc<ReceivedClose>> {
        self.read().remote_close.clone()
    }

    /// Returns `true` if the connection is in [`ConnectionState::Connecting`].
    #[must_use]
    pub fn connecting(&self) -> bool {
        self.state() == ConnectionState::Connecting
    }

    /// Returns `true` if the connection is in [`ConnectionState::Reconnecting`].
    #[must_use]
    pub fn reconnecting(&self) -> bool {
        self.state() == ConnectionState::Reconnecting
    }

    /// Returns `true` if the connection is in [`ConnectionState::Closing`].
    #[must_use]
    pub fn closing(&self) -> bool {
        self.state() == ConnectionState::Closing
    }

    /// Returns `true` if the connection is in [`ConnectionState::Closed`].
    #[must_use]
    pub fn closed(&self) -> bool {
        self.state() == ConnectionState::Closed
    }

    /// Returns `true` if the connection is in [`ConnectionState::Error`].
    #[must_use]
    pub fn errored(&self) -> bool {
        self.state() == ConnectionState::Error
    }

    pub(crate) fn poison(&self, err: Error) {
        self.write().poison(err);
    }

    pub(crate) fn auto_close(&self) -> bool {
        [
            ConnectionState::Connecting,
            ConnectionState::Connected,
            ConnectionState::Reconnecting,
        ]
        .contains(&self.state())
    }

    fn read(&self) -> RwLockReadGuard<'_, StateInner> {
        self.0.state.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write(&self) -> RwLockWriteGuard<'_, StateInner> {
        self.0.state.write().unwrap_or_else(|e| e.into_inner())
    }
}

/// The lifecycle state of an AMQP connection.
#[derive(Clone, Copy, Debug, Default, PartialEq)]
pub enum ConnectionState {
    /// The connection object has been created but the TCP handshake has not started.
    #[default]
    Initial,
    /// The TCP connection is open and the AMQP handshake is in progress.
    Connecting,
    /// The AMQP handshake completed successfully; the connection is ready.
    Connected,
    /// `Connection.Close` has been sent; waiting for `Connection.Close-Ok`.
    Closing,
    /// The connection has been closed normally.
    Closed,
    /// The connection was lost and is being re-established (auto-recovery).
    Reconnecting,
    /// The connection has been closed due to a protocol or IO error.
    Error,
}

impl fmt::Debug for ConnectionStatus {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let mut debug = f.debug_struct("ConnectionStatus");
        debug
            .field("vhost", &self.0.vhost)
            .field("username", &self.0.username);
        if let Ok(inner) = self.0.state.try_read() {
            debug
                .field("state", &inner.state)
                .field("blocked", &inner.blocked);
        }
        debug.finish()
    }
}

struct Inner {
    vhost: ShortString,
    username: String,
    state: RwLock<StateInner>,
    shutdown: Mutex<()>,
}

impl Default for Inner {
    fn default() -> Self {
        Self {
            vhost: "/".into(),
            username: "guest".into(),
            state: RwLock::new(StateInner::default()),
            shutdown: Mutex::new(()),
        }
    }
}

#[derive(Default)]
struct StateInner {
    handshake: WeakHandshakeResolver,
    state: ConnectionState,
    blocked: bool,
    accept_consumer_cancel_ok: bool,
    poison: Option<Error>,
    rejection: Option<Error>,
    open_written: bool,
    remote_close: Option<Arc<ReceivedClose>>,
    error: Option<Error>,
}

impl StateInner {
    fn set_connecting(&mut self) -> Result<()> {
        if matches!(
            self.state,
            ConnectionState::Closing | ConnectionState::Closed | ConnectionState::Error
        ) {
            return Err(ErrorKind::InvalidConnectionState(self.state).into());
        }

        self.remote_close = None;
        self.error = None;
        self.state = ConnectionState::Connecting;
        self.poison.take().map(Err).unwrap_or(Ok(()))
    }

    fn set_reconnecting(&mut self) {
        let _ = self.poison.take();
        self.rejection = None;
        self.error = None;
        self.state = ConnectionState::Reconnecting;
        self.blocked = false;
    }

    fn poison(&mut self, err: Error) {
        self.poison = Some(err);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_selected_error_is_released_on_reconnect() {
        let status = ConnectionStatus::default();
        status.set_state(ConnectionState::Connected);
        assert!(status.error().is_none());
        let first = Error::from(ErrorKind::MissingHeartbeatError(
            std::time::Duration::from_secs(2),
        ));
        let second = Error::from(ErrorKind::ChannelsLimitReached);
        status.select_end(first);
        status.set_state(ConnectionState::Error);
        assert!(matches!(
            status.error().unwrap().kind(),
            ErrorKind::MissingHeartbeatError(_)
        ));
        assert!(status.errored());
        // A new generation records its own first error.
        status.set_reconnecting();
        assert!(status.error().is_none());
        status.select_end(second);
        assert!(matches!(
            status.error().unwrap().kind(),
            ErrorKind::ChannelsLimitReached
        ));
    }
}
