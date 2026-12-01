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

    /// Enters [`ConnectionState::Error`] and, on the transition into it,
    /// selects `error` as this connection's end unless one is already
    /// selected, in the same step and before any effect of the error is
    /// published.
    pub(crate) fn set_error_state(&self, error: &Error) -> ConnectionState {
        let mut inner = self.write();
        let previous = std::mem::replace(&mut inner.state, ConnectionState::Error);
        if previous != ConnectionState::Error && inner.error.is_none() {
            inner.error = Some(error.clone());
        }
        previous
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
    /// later on the RPC worker), or an error applied when the connection
    /// entered [`ConnectionState::Error`]. Events report errors in queue
    /// order and can overflow; this is the error that actually ended the
    /// connection. Native completions still pending when the end is applied
    /// are answered with it; a write the socket accepts between selection
    /// and application completes as written. No frame is dispatched once it
    /// is selected.
    #[must_use]
    pub fn error(&self) -> Option<Error> {
        self.read().error.clone()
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
        [ConnectionState::Connecting, ConnectionState::Connected].contains(&self.state())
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
    poison: Option<Error>,
    rejection: Option<Error>,
    remote_close: Option<Arc<ReceivedClose>>,
    error: Option<Error>,
}

impl StateInner {
    fn set_connecting(&mut self) -> Result<()> {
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
    fn the_first_applied_error_is_recorded_with_the_transition_and_kept() {
        let status = ConnectionStatus::default();
        status.set_state(ConnectionState::Connected);
        assert!(status.error().is_none());
        let first = Error::from(ErrorKind::MissingHeartbeatError);
        let second = Error::from(ErrorKind::ChannelsLimitReached);
        assert_eq!(status.set_error_state(&first), ConnectionState::Connected);
        assert_eq!(status.set_error_state(&second), ConnectionState::Error);
        assert!(matches!(
            status.error().unwrap().kind(),
            ErrorKind::MissingHeartbeatError
        ));
        assert!(status.errored());
        // A new generation records its own first error.
        status.set_reconnecting();
        assert!(status.error().is_none());
        status.set_error_state(&second);
        assert!(matches!(
            status.error().unwrap().kind(),
            ErrorKind::ChannelsLimitReached
        ));
    }
}
