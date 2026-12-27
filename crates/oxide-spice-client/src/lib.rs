//! Asynchronous SPICE client ownership and channel I/O.

mod agent;
mod auth;
mod channel;
mod cursor;
mod display;
pub use oxide_spice_codecs::{
    DecodeLimits as VideoLimits, DecodedVideoFrame, DisplayPicture, SpiceVideoCodec,
    SpiceVideoDecoder, StreamDecoder, VideoDecodeError, VideoDecoderFactory, VideoSurface,
    register_video_factory, supports_video_codec,
};
mod error;
mod inputs;
mod playback;
mod port;
mod proxy;
mod record;
mod sasl;
mod session;
mod smartcard;
#[cfg(feature = "tls-ring")]
mod tls_subject;
#[cfg(unix)]
mod unix_stream;
mod usbredir;

pub use channel::{AsyncStream, BoxedStream};
pub use cursor::{CursorEvents, CursorShape, CursorState};
pub use display::{
    DisplayQualityPreferences, DisplayTopology, DisplayTopologyEvents, FrameEvent, FrameSnapshot,
    PixelFormat, SurfaceHandle,
};
#[cfg(unix)]
pub use display::{DmaBufPlane, DmaBufScanout, GlFrame, GlFrameEvents};
pub use error::{ClientError, ErrorCategory};
pub use inputs::{InputSendError, InputsHandle, PointerPosition};
pub use oxide_spice_protocol::{
    AgentClipboardSelection, AgentDisplayConfig, ImageCompression, KeyboardModifiers, MonitorHead,
    MouseButton, MouseButtons, MouseMode, SMARTCARD_UNDEFINED_READER_ID, SmartcardMessageType,
    VideoCodec,
};
pub use oxide_spice_protocol::{ChannelType, MigrationDestination};
pub use playback::{
    PlaybackAudioSettings, PlaybackChannel, PlaybackFormat, PlaybackPackets, PlaybackPcmPacket,
    PlaybackState,
};
pub use port::{PortChannel, PortInbound, PortSendError, PortState, PortStateEvents};
pub use proxy::ProxyCredentials;
pub use record::{
    RecordAudioSettings, RecordChannel, RecordSendError, RecordState, RecordStateEvents,
};
pub use sasl::{SaslCredentials, SaslOptions};
pub use session::{
    ChannelConnector, ChannelSubscriptions, ConnectOptions, ConnectionEndpoint,
    PreconnectedChannelConnector, ServerIdentity, Session, SessionState, TicketSecret,
    TransportSecurity,
};
#[cfg(feature = "tls-ring")]
pub use session::{
    MigrationTlsConfiguration, MigrationTlsPolicy, ProxyMigrationTarget, ProxyMigrationTickets,
};
pub use smartcard::{SmartcardChannel, SmartcardInbound, SmartcardSendError, SmartcardState};
pub use usbredir::{UsbRedirChannel, UsbRedirInbound, UsbRedirSendError, UsbRedirState};

pub use agent::{
    AgentAudioVolumeState, AgentEvent, AgentEvents, AgentFeatures, AgentGraphicsDeviceState,
    AgentHandle, AgentSendError, AgentState, ClipboardOffer, ClipboardRequest,
    FileTransferMetadata, FileTransferState, GuestMonitor, GuestMonitorLayout,
    OutgoingFileTransfer,
};
/// Rustls types used to build caller-owned TLS identity policy for the `tls-ring` feature.
#[cfg(feature = "tls-ring")]
pub use tokio_rustls::rustls as tls;
