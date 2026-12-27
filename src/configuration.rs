use crate::{
    ConnectionProperties, Error,
    auth::{AuthProvider, DefaultAuthProvider},
    connection_properties::ConnectionErrorObserver,
    types::{ChannelId, FieldTable, FrameSize, Heartbeat, ShortString},
    uri::AMQPUri,
};
use backon::ExponentialBuilder;
use std::{
    fmt,
    sync::{Arc, RwLock, RwLockReadGuard, RwLockWriteGuard},
};

/// The negotiated connection parameters returned by the AMQP handshake.
///
/// Obtained from [`Connection::configuration`].
///
/// [`Connection::configuration`]: crate::Connection::configuration
pub struct Configuration {
    pub(crate) connection_error_observer: Option<Arc<ConnectionErrorObserver>>,
    connection_close_observer: Option<Arc<dyn crate::RemoteCloseObserver>>,
    pub(crate) amqp_client_properties: FieldTable,
    pub(crate) amqp_locale: ShortString,
    pub(crate) auth_provider: Arc<dyn AuthProvider>,
    pub(crate) backoff: ExponentialBuilder,
    pub(crate) negotiated_config: NegotiatedConfig,
    pub(crate) auto_recover: bool,
}

impl Configuration {
    pub(crate) fn connection_close_observer(&self) -> Option<Arc<dyn crate::RemoteCloseObserver>> {
        self.connection_close_observer.clone()
    }

    pub(crate) fn new(uri: &AMQPUri, options: ConnectionProperties) -> Self {
        let ConnectionProperties {
            locale,
            client_properties,
            auth_provider,
            backoff,
            auto_recover,
            ..
        } = options;
        Self {
            connection_error_observer: options.connection_error_observer,
            connection_close_observer: options.remote_close_observer,
            amqp_client_properties: client_properties,
            amqp_locale: locale,
            auth_provider: auth_provider.unwrap_or_else(|| Arc::new(DefaultAuthProvider::new(uri))),
            backoff,
            negotiated_config: NegotiatedConfig::new(
                uri,
                options.receive_limits,
                options.collect_topology,
            ),
            auto_recover,
        }
    }

    /// Maximum number of channels allowed on this connection (negotiated with the server).
    #[must_use]
    pub fn channel_max(&self) -> ChannelId {
        self.negotiated_config.channel_max()
    }

    /// Maximum AMQP frame size in bytes (negotiated with the server).
    #[must_use]
    pub fn frame_max(&self) -> FrameSize {
        self.negotiated_config.frame_max()
    }

    /// Heartbeat interval in seconds (negotiated with the server). `0` means disabled.
    #[must_use]
    pub fn heartbeat(&self) -> Heartbeat {
        self.negotiated_config.heartbeat()
    }

    pub(crate) fn recovery_config(&self) -> RecoveryConfig {
        RecoveryConfig(self.auto_recover)
    }
}

impl Clone for Configuration {
    fn clone(&self) -> Self {
        Self {
            connection_error_observer: self.connection_error_observer.clone(),
            connection_close_observer: self.connection_close_observer.clone(),
            amqp_client_properties: self.amqp_client_properties.clone(),
            amqp_locale: self.amqp_locale.clone(),
            auth_provider: self.auth_provider.clone(),
            backoff: self.backoff,
            negotiated_config: self.negotiated_config.clone(),
            auto_recover: self.auto_recover,
        }
    }
}

impl fmt::Debug for Configuration {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Configuration")
            .field(
                "connection_error_observer",
                &self.connection_error_observer.is_some(),
            )
            .field("negotiated_config", &self.negotiated_config)
            .field(
                "connection_close_observer",
                &self.connection_close_observer.is_some(),
            )
            .finish()
    }
}

#[derive(Clone)]
pub(crate) struct NegotiatedConfig {
    inner: Arc<RwLock<Inner>>,
    pub(crate) budget: Option<crate::limits::Budget>,
    pub(crate) collect_topology: bool,
    pub(crate) consumer_slots: crate::limits::ConsumerSlots,
    /// The receive and send buffer capacities the I/O loop last set.
    #[cfg(test)]
    pub(crate) buffer_capacity: Arc<[std::sync::atomic::AtomicUsize; 2]>,
    /// How often the I/O loop tried to parse a frame.
    #[cfg(test)]
    pub(crate) parse_attempts: Arc<std::sync::atomic::AtomicUsize>,
    /// How many I/O loop passes that applied a readable event finished.
    #[cfg(test)]
    pub(crate) readable_passes: Arc<std::sync::atomic::AtomicUsize>,
}

#[derive(Default, Clone, Copy)]
pub(crate) struct RecoveryConfig(pub(crate) bool);

struct Inner {
    channel_max: ChannelId,
    frame_max: FrameSize,
    heartbeat: Heartbeat,
}

/// AMQP 0-9-1's frame-min-size. amq-protocol's generated `FRAME_MIN_SIZE`
/// is 8192; the specification, amqplib and amqp091-go use 4096, and a
/// negotiated value below 8192 is the wire limit both sides keep. A
/// nonzero proposal below it is raised to it.
pub(crate) const FRAME_MIN_0_9_1: FrameSize = 4096;

impl NegotiatedConfig {
    fn new(uri: &AMQPUri, limits: Option<crate::ReceiveLimits>, collect_topology: bool) -> Self {
        Self {
            collect_topology,
            budget: limits.map(crate::limits::Budget::new),
            consumer_slots: Default::default(),
            #[cfg(test)]
            buffer_capacity: Default::default(),
            #[cfg(test)]
            parse_attempts: Default::default(),
            #[cfg(test)]
            readable_passes: Default::default(),
            inner: Arc::new(RwLock::new(Inner {
                frame_max: match uri.query.frame_max.unwrap_or_default() {
                    0 => 0,
                    proposal => std::cmp::max(proposal, FRAME_MIN_0_9_1),
                },
                channel_max: uri.query.channel_max.unwrap_or_default(),
                heartbeat: uri.query.heartbeat.unwrap_or_default(),
            })),
        }
    }

    pub(crate) fn channel_max(&self) -> ChannelId {
        self.read_inner().channel_max
    }

    pub(crate) fn set_channel_max(&self, channel_max: ChannelId) {
        self.write_inner().channel_max = channel_max;
    }

    pub(crate) fn frame_max(&self) -> FrameSize {
        self.read_inner().frame_max
    }

    /// The frame ceiling before the inbound content-header exception:
    /// `max(4096, frame_max)`. Before Tune `frame_max` is the proposal (0
    /// when omitted, so the protocol minimum); from Tune on it is the
    /// negotiated value TuneOk sends, already at least 4096. Every frame
    /// size check, body fragmentation and buffer growth reads this.
    pub(crate) fn frame_ceiling(&self) -> u64 {
        u64::from(std::cmp::max(FRAME_MIN_0_9_1, self.frame_max()))
    }

    pub(crate) fn set_frame_max(&self, frame_max: FrameSize) {
        self.write_inner().frame_max = std::cmp::max(frame_max, FRAME_MIN_0_9_1);
    }

    pub(crate) fn heartbeat(&self) -> Heartbeat {
        self.read_inner().heartbeat
    }

    pub(crate) fn set_heartbeat(&self, heartbeat: Heartbeat) {
        self.write_inner().heartbeat = heartbeat;
    }

    fn read_inner(&self) -> RwLockReadGuard<'_, Inner> {
        self.inner.read().unwrap_or_else(|e| e.into_inner())
    }

    fn write_inner(&self) -> RwLockWriteGuard<'_, Inner> {
        self.inner.write().unwrap_or_else(|e| e.into_inner())
    }
}

impl fmt::Debug for NegotiatedConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let inner = self.read_inner();
        f.debug_struct("Configuration")
            .field("channel_max", &inner.channel_max)
            .field("frame_max", &inner.frame_max)
            .field("heartbeat", &inner.heartbeat)
            .finish()
    }
}

impl RecoveryConfig {
    pub(crate) fn can_recover(&self, error: &Error) -> bool {
        self.0 && error.can_be_recovered()
    }
}
