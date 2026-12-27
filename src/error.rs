use crate::{
    ChannelState, ConnectionState,
    notifier::Notifier,
    protocol::AMQPError,
    types::{ChannelId, ShortString},
};
use amq_protocol::{
    frame::{GenError, ParserError, ProtocolVersion},
    protocol::AMQPErrorKind,
};
use async_rs::{Runtime, traits::*};
use std::{
    error, fmt, io,
    panic::{RefUnwindSafe, UnwindSafe},
    sync::Arc,
};

/// A std Result with a lapin::Error error type
pub type Result<T> = std::result::Result<T, Error>;

/// The error that can be returned in this crate.
#[derive(Clone)]
pub struct Error {
    kind: ErrorKind,
    driver_stop: bool,
    unexpected_method: bool,
    rejected: Option<Arc<RejectedFrame>>,
    notifier: Option<Notifier>,
    remote_close: Option<Arc<ReceivedClose>>,
}

/// Fixed, non-secret facts of a frame rejected at negotiation, decoding or routing.
#[derive(Clone, Debug, PartialEq)]
pub enum RejectedFrame {
    /// An impossible offer before Open.
    Tune(crate::protocol::connection::Tune),
    /// The method envelope and, for Flow, the requested state.
    Method {
        /// Channel number from the frame envelope.
        channel: u16,
        /// Received class number.
        class_id: u16,
        /// Received method number.
        method_id: u16,
        /// Flow state if applicable.
        active: Option<bool>,
    },
    /// The fixed prefix of an undecodable content header (at most 14 bytes).
    Header {
        /// Channel number from the frame envelope.
        channel: u16,
        /// Payload length in bytes.
        size: u32,
        /// The bytes up through the first property flag word.
        prefix: Vec<u8>,
    },
    /// Content carried on channel zero.
    Body {
        /// Payload length in bytes.
        size: usize,
    },
    /// A heartbeat on another channel or with a payload.
    Heartbeat {
        /// Channel number from the frame envelope.
        channel: u16,
        /// Payload length in bytes.
        size: u32,
    },
}

/// The complete Close method received from the peer.
///
/// The variant identifies the received method's scope. Reply codes and the
/// reported class/method identifiers are retained verbatim, without inference.
#[derive(Clone, Debug, PartialEq)]
pub enum RemoteClose {
    /// A received `Connection.Close`.
    Connection(crate::protocol::connection::Close),
    /// A received `Channel.Close`.
    Channel(crate::protocol::channel::Close),
}

/// Immutable method and observer context captured before native completion.
pub(crate) struct ReceivedClose {
    method: RemoteClose,
    context: Option<Box<dyn error::Error + Send + Sync>>,
}
impl ReceivedClose {
    pub(crate) fn new(
        method: RemoteClose,
        context: Option<Box<dyn error::Error + Send + Sync>>,
    ) -> Self {
        Self { method, context }
    }
    pub(crate) fn method(&self) -> &RemoteClose {
        &self.method
    }
}
impl fmt::Debug for ReceivedClose {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("ReceivedClose")
            .field("method", &self.method)
            .field("context", &self.context.is_some())
            .finish()
    }
}
/// Observe an actual received Close before shutdown or promise completion.
pub trait RemoteCloseObserver: Send + Sync + 'static {
    /// Application correlation key for events on this channel allocation.
    fn channel_key(&self) -> Option<u64> {
        None
    }

    /// Called with the original method after pure validation and before any shutdown effects.
    /// Runs synchronously on the I/O thread under the shutdown guard.
    /// Do not wait or reenter native code.
    fn received(
        &self,
        close: &RemoteClose,
        accepted: bool,
    ) -> Option<Box<dyn error::Error + Send + Sync>>;

    /// A Close rejected at routing has both its own fields and a bad envelope.
    fn rejected_route(
        &self,
        close: &RemoteClose,
        _route: &RejectedFrame,
    ) -> Option<Box<dyn error::Error + Send + Sync>> {
        self.received(close, false)
    }

    /// An accepted channel Close can also answer one exact, written request.
    /// The identity exists only while the native method reply is still expected.
    fn received_with_dispatch(
        &self,
        close: &RemoteClose,
        accepted: bool,
        _dispatch: Option<&crate::DispatchKey>,
    ) -> Option<Box<dyn error::Error + Send + Sync>> {
        self.received(close, accepted)
    }
}

impl fmt::Debug for dyn RemoteCloseObserver {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("RemoteCloseObserver")
    }
}

/// The type of error that can be returned in this crate.
///
/// Even though we expose the complete enumeration of possible error variants, it is not
/// considered stable to exhaustively match on this enumeration: do it at your own risk.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum ErrorKind {
    /// The maximum number of channels allowed on this connection has been reached.
    ChannelsLimitReached,
    /// The server only supports an AMQP version that this client does not speak.
    InvalidProtocolVersion(ProtocolVersion),
    /// The server's Connection.Start does not offer the configured SASL
    /// mechanism; nothing was sent in answer.
    UnsupportedMechanism {
        /// The mechanism the authentication provider uses.
        mechanism: ShortString,
        /// The server's offer before any authentication response.
        offered: Arc<crate::protocol::connection::Start>,
    },
    /// The selected locale was absent. No authentication response was sent.
    UnsupportedLocale {
        /// The locale configured for Start-Ok.
        locale: ShortString,
        /// The server's offer before any authentication response.
        offered: Arc<crate::protocol::connection::Start>,
    },

    /// An operation was attempted on a channel number that does not exist.
    InvalidChannel(ChannelId),
    /// An operation was attempted while the channel was in an incompatible state.
    InvalidChannelState(ChannelState, &'static str),
    /// An operation was attempted while the connection was in an incompatible state.
    InvalidConnectionState(ConnectionState),

    /// An underlying IO error occurred (e.g. connection reset, broken pipe).
    IOError(Arc<io::Error>),
    /// The async runtime was shut down while an IO operation was in progress.
    RuntimeShutdownError(Arc<io::Error>),
    /// The AMQP frame parser encountered malformed data.
    ParsingError(ParserError),
    /// The broker sent an AMQP error (channel or connection level).
    ProtocolError(AMQPError),
    /// This client closed the channel or connection because the broker broke
    /// the protocol; the error is the close this client sent.
    ProtocolViolation(AMQPError),
    /// An AMQP frame could not be serialised.
    SerialisationError(Arc<GenError>),
    /// The authentication provider returned an error.
    AuthProviderError(String),
    /// A [`crate::PublisherConfirm`] future was polled after it had already resolved.
    FutureCompleted,
    /// No default async runtime is available (no runtime feature flag was enabled).
    NoDefaultRuntime,
    /// A configured local allocation or queue bound was exceeded. Never recoverable.
    ResourceLimitExceeded {
        /// The local bound that refused the value.
        limit: crate::ResourceLimit,
        /// The configured maximum, in the limit's units.
        maximum: u64,
        /// The attempted total, when representable.
        observed: Option<u64>,
    },
    /// A peer advertised a frame exceeding the receiving frame limit.
    FrameTooLarge {
        /// The maximum whole frame size, including its header and end marker.
        maximum: u64,
        /// The whole frame size advertised by the peer.
        observed: u64,
    },
    /// An operation belongs to an invalidated channel generation.
    StaleGeneration,
    /// A local bound refused an operation before anything was sent: a whole
    /// outbound frame above the connection's frame ceiling, or a consumer
    /// beyond the connection's consumer limit. Nothing is ended.
    OutboundLimitExceeded {
        /// The local bound that refused the operation.
        limit: crate::OutboundLimit,
        /// The bound, in the limit's units.
        maximum: u64,
        /// The refused value: the encoded frame size, or the consumer count.
        observed: u64,
    },

    /// The broker was silent beyond the receive threshold carried here.
    MissingHeartbeatError(std::time::Duration),
}

impl Error {
    pub(crate) fn invalid_tune(offer: crate::protocol::connection::Tune) -> Self {
        Self::unexpected_method("Connection.Tune frame-max below the protocol minimum")
            .with_rejected_frame(RejectedFrame::Tune(offer))
    }

    pub(crate) fn with_rejected_frame(mut self, frame: RejectedFrame) -> Self {
        self.unexpected_method =
            matches!(frame, RejectedFrame::Method { .. } | RejectedFrame::Tune(_));
        self.rejected = Some(Arc::new(frame));
        self
    }

    /// The peer facts captured before rejection, including a refused Tune.
    pub fn rejected_frame(&self) -> Option<&RejectedFrame> {
        self.rejected.as_deref()
    }

    pub(crate) fn unexpected_method(message: &'static str) -> Self {
        Self {
            unexpected_method: true,
            ..ErrorKind::ProtocolViolation(AMQPError::new(
                crate::protocol::AMQPHardError::UNEXPECTEDFRAME.into(),
                message.into(),
            ))
            .into()
        }
    }

    /// A decoded method contradicted the protocol or a pending operation.
    #[must_use]
    pub fn is_unexpected_method(&self) -> bool {
        self.unexpected_method
    }

    pub(crate) fn driver_stop() -> Self {
        Self {
            driver_stop: true,
            ..io::Error::from(io::ErrorKind::ConnectionAborted).into()
        }
    }

    /// Whether stopping the supplied driver synthesized this failure.
    #[must_use]
    pub fn is_driver_stop(&self) -> bool {
        self.driver_stop
    }

    pub(crate) fn other<E: Into<Box<dyn error::Error + Send + Sync>>>(error: E) -> Self {
        io::Error::other(error).into()
    }

    pub(crate) fn serialisation(error: GenError) -> Self {
        ErrorKind::SerialisationError(Arc::new(error)).into()
    }

    pub(crate) fn io<RK: RuntimeKit>(error: io::Error, rt: &Runtime<RK>) -> Self {
        if rt.is_runtime_shutdown_error(&error) {
            ErrorKind::RuntimeShutdownError(Arc::new(error)).into()
        } else {
            error.into()
        }
    }

    /// Return the specific error kind.
    #[must_use]
    pub fn kind(&self) -> &ErrorKind {
        &self.kind
    }

    /// Return the complete peer Close associated with this error, if any.
    ///
    /// This is independent of the error kind: unrecognized or successful reply
    /// codes retain their Close too. Without a received peer Close this is `None`.
    #[must_use]
    pub fn remote_close(&self) -> Option<&RemoteClose> {
        self.remote_close.as_deref().map(ReceivedClose::method)
    }

    /// The context captured with this exact received method, shared by clones.
    #[must_use]
    pub fn remote_close_context(&self) -> Option<&(dyn error::Error + Send + Sync + 'static)> {
        self.remote_close
            .as_ref()
            .and_then(|close| close.context.as_deref())
    }
    pub(crate) fn remote_close_shared(&self) -> Option<Arc<ReceivedClose>> {
        self.remote_close.clone()
    }

    // Keep an already captured Close when an error crosses another boundary.
    pub(crate) fn with_remote_close(mut self, close: Option<Arc<ReceivedClose>>) -> Self {
        if self.remote_close.is_none() {
            self.remote_close = close;
        }
        self
    }

    pub(crate) fn notifier(&self) -> Option<Notifier> {
        self.notifier.clone()
    }

    pub(crate) fn with_notifier(mut self, notifier: Option<Notifier>) -> Self {
        self.notifier = notifier;
        self
    }

    /// Returns `true` if this is an IO error with `WouldBlock` kind.
    #[must_use]
    pub fn wouldblock(&self) -> bool {
        matches!(self.kind(), ErrorKind::IOError(e) if e.kind() == io::ErrorKind::WouldBlock)
    }

    /// Returns `true` if this is an IO error with `Interrupted` kind.
    #[must_use]
    pub fn interrupted(&self) -> bool {
        matches!(self.kind(), ErrorKind::IOError(e) if e.kind() == io::ErrorKind::Interrupted)
    }

    /// Returns `true` if this is an [`ErrorKind::IOError`] or
    /// [`ErrorKind::RuntimeShutdownError`].
    #[must_use]
    pub fn is_io_error(&self) -> bool {
        matches!(self.kind(), ErrorKind::IOError(_)) || self.is_runtime_shutdown_error()
    }

    /// Returns `true` if this is an [`ErrorKind::RuntimeShutdownError`].
    #[must_use]
    pub fn is_runtime_shutdown_error(&self) -> bool {
        matches!(self.kind(), ErrorKind::RuntimeShutdownError(_))
    }

    /// Returns `true` if this is an [`ErrorKind::ProtocolError`].
    #[must_use]
    pub fn is_amqp_error(&self) -> bool {
        matches!(self.kind(), ErrorKind::ProtocolError(_))
    }

    /// Returns `true` if this is a channel-level (soft) AMQP protocol error.
    #[must_use]
    pub fn is_amqp_soft_error(&self) -> bool {
        matches!(self.kind(), ErrorKind::ProtocolError(e) if matches!(e.kind(), AMQPErrorKind::Soft(_)))
    }

    /// Returns `true` if this is a connection-level (hard) AMQP protocol error.
    #[must_use]
    pub fn is_amqp_hard_error(&self) -> bool {
        matches!(self.kind(), ErrorKind::ProtocolError(e) if matches!(e.kind(), AMQPErrorKind::Hard(_)))
    }

    /// Returns `true` if automatic recovery can be attempted for this error.
    ///
    /// Used internally by the auto-recovery logic. Requires
    /// [`ConnectionProperties::enable_auto_recover`] to be set.
    ///
    /// [`ConnectionProperties::enable_auto_recover`]: crate::ConnectionProperties::enable_auto_recover
    #[must_use]
    pub fn can_be_recovered(&self) -> bool {
        match self.kind() {
            ErrorKind::ChannelsLimitReached => false,
            ErrorKind::InvalidProtocolVersion(_) => false,
            ErrorKind::UnsupportedMechanism { .. } | ErrorKind::UnsupportedLocale { .. } => false,

            ErrorKind::InvalidChannel(_) => true,
            ErrorKind::InvalidChannelState(..) => true,
            ErrorKind::InvalidConnectionState(_) => true,

            ErrorKind::IOError(_) => true,
            ErrorKind::RuntimeShutdownError(_) => false,
            ErrorKind::ParsingError(_) => false,
            ErrorKind::ProtocolError(_) => true,
            ErrorKind::ProtocolViolation(_) => true,
            ErrorKind::SerialisationError(_) => false,
            ErrorKind::AuthProviderError(_) => false,
            ErrorKind::FutureCompleted => false,
            ErrorKind::NoDefaultRuntime
            | ErrorKind::ResourceLimitExceeded { .. }
            | ErrorKind::FrameTooLarge { .. }
            | ErrorKind::OutboundLimitExceeded { .. }
            | ErrorKind::StaleGeneration => false,

            ErrorKind::MissingHeartbeatError(_) => true,
        }
    }
}

// io::Error can contain Box<dyn Error + Send + Sync>, which opts out of RefUnwindSafe
// even though the data is behind Arc (immutable shared reference). Error values carry
// no interior mutability of their own; a panic through code holding an Error cannot
// corrupt any invariant.
impl UnwindSafe for Error {}
impl RefUnwindSafe for Error {}

impl fmt::Display for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self.kind() {
            ErrorKind::ChannelsLimitReached => write!(
                f,
                "the maximum number of channels for this connection has been reached"
            ),
            ErrorKind::InvalidProtocolVersion(version) => {
                write!(f, "the server only supports AMQP {version}")
            }
            ErrorKind::UnsupportedMechanism { mechanism, .. } => {
                write!(f, "the server does not offer SASL mechanism {mechanism}")
            }

            ErrorKind::UnsupportedLocale { locale, .. } => {
                write!(f, "the server does not offer locale {locale}")
            }
            ErrorKind::InvalidChannel(channel) => write!(f, "invalid channel: {channel}"),
            ErrorKind::InvalidChannelState(state, context) => {
                write!(f, "invalid channel state: {state:?} ({context})")
            }
            ErrorKind::InvalidConnectionState(state) => {
                write!(f, "invalid connection state: {state:?}")
            }

            ErrorKind::IOError(e) => write!(f, "IO error: {e}"),
            ErrorKind::RuntimeShutdownError(e) => write!(f, "runtime shutdown error: {e}"),
            ErrorKind::ParsingError(e) => write!(f, "failed to parse: {e}"),
            ErrorKind::ProtocolError(e) => write!(f, "AMQP peer error code {}", e.get_id()),
            ErrorKind::ProtocolViolation(e) => {
                write!(
                    f,
                    "AMQP peer broke the protocol, closed with code {}",
                    e.get_id()
                )
            }
            ErrorKind::SerialisationError(e) => write!(f, "failed to serialise: {e}"),
            ErrorKind::AuthProviderError(_) => write!(f, "failure during authentication"),
            ErrorKind::FutureCompleted => write!(f, "future polled after completion"),
            ErrorKind::NoDefaultRuntime => write!(f, "no default configured runtime"),
            ErrorKind::ResourceLimitExceeded {
                limit,
                maximum,
                observed,
            } => {
                write!(f, "AMQP {limit:?} limit {maximum} exceeded")?;
                if let Some(observed) = observed {
                    write!(f, ": {observed}")?;
                }
                Ok(())
            }
            ErrorKind::FrameTooLarge { maximum, observed } => {
                write!(f, "AMQP peer frame size {observed} exceeds {maximum}")
            }
            ErrorKind::StaleGeneration => write!(f, "AMQP channel generation is stale"),
            ErrorKind::OutboundLimitExceeded {
                limit,
                maximum,
                observed,
            } => write!(
                f,
                "AMQP outbound {limit:?} limit {maximum} exceeded: {observed}"
            ),

            ErrorKind::MissingHeartbeatError(_) => {
                write!(f, "no heartbeat received from server for too long")
            }
        }
    }
}

impl error::Error for Error {
    fn source(&self) -> Option<&(dyn error::Error + 'static)> {
        match self.kind() {
            ErrorKind::IOError(e) => Some(&**e),
            ErrorKind::RuntimeShutdownError(e) => Some(&**e),
            ErrorKind::ParsingError(e) => Some(e),
            ErrorKind::ProtocolError(e) | ErrorKind::ProtocolViolation(e) => Some(e),
            ErrorKind::SerialisationError(e) => Some(&**e),
            _ => None,
        }
    }
}

impl From<ErrorKind> for Error {
    fn from(kind: ErrorKind) -> Self {
        Self {
            kind,
            notifier: None,
            remote_close: None,
            driver_stop: false,
            unexpected_method: false,
            rejected: None,
        }
    }
}

impl From<io::Error> for Error {
    fn from(other: io::Error) -> Self {
        ErrorKind::IOError(Arc::new(other)).into()
    }
}

impl PartialEq for Error {
    fn eq(&self, other: &Self) -> bool {
        use ErrorKind::*;

        match (self.kind(), other.kind()) {
            (ChannelsLimitReached, ChannelsLimitReached) => true,
            (InvalidProtocolVersion(left_inner), InvalidProtocolVersion(right_version)) => {
                left_inner == right_version
            }
            (
                UnsupportedMechanism {
                    mechanism: left_mechanism,
                    offered: left_offered,
                },
                UnsupportedMechanism {
                    mechanism: right_mechanism,
                    offered: right_offered,
                },
            ) => left_mechanism == right_mechanism && left_offered == right_offered,

            (
                UnsupportedLocale {
                    locale: left,
                    offered: left_offer,
                },
                UnsupportedLocale {
                    locale: right,
                    offered: right_offer,
                },
            ) => left == right && left_offer == right_offer,

            (InvalidChannel(left_inner), InvalidChannel(right_inner)) => left_inner == right_inner,
            (
                InvalidChannelState(left_inner, left_context),
                InvalidChannelState(right_inner, right_context),
            ) => left_inner == right_inner && left_context == right_context,
            (InvalidConnectionState(left_inner), InvalidConnectionState(right_inner)) => {
                left_inner == right_inner
            }

            (IOError(left_inner), IOError(right_inner)) => Arc::ptr_eq(left_inner, right_inner),
            (RuntimeShutdownError(left_inner), RuntimeShutdownError(right_inner)) => {
                Arc::ptr_eq(left_inner, right_inner)
            }
            (ParsingError(left_inner), ParsingError(right_inner)) => left_inner == right_inner,
            (ProtocolError(left_inner), ProtocolError(right_inner)) => left_inner == right_inner,
            (SerialisationError(left_inner), SerialisationError(right_inner)) => {
                Arc::ptr_eq(left_inner, right_inner)
            }
            (AuthProviderError(left_inner), AuthProviderError(right_inner)) => {
                left_inner == right_inner
            }
            (ProtocolViolation(left_inner), ProtocolViolation(right_inner)) => {
                left_inner == right_inner
            }
            (FutureCompleted, FutureCompleted) => true,
            (NoDefaultRuntime, NoDefaultRuntime) => true,
            (MissingHeartbeatError(a), MissingHeartbeatError(b)) => a == b,

            _ => false,
        }
    }
}

impl fmt::Debug for Error {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(self, f)
    }
}

#[cfg(test)]
mod equality_tests {
    use super::*;

    #[test]
    fn every_error_kind_compares_equal_to_its_clone() {
        let errors = [
            Error::from(ErrorKind::AuthProviderError("failed".into())),
            Error::from(ErrorKind::MissingHeartbeatError(
                std::time::Duration::from_secs(2),
            )),
            Error::from(io::Error::other("failed")),
            Error::from(ErrorKind::RuntimeShutdownError(Arc::new(io::Error::other(
                "failed",
            )))),
            Error::from(ErrorKind::SerialisationError(Arc::new(
                GenError::BufferTooSmall(1),
            ))),
        ];
        for error in errors {
            assert_eq!(error, error.clone());
        }
    }
}
