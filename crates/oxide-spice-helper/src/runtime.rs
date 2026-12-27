//! Helper-owned session lifecycle and public client API adaptation.

use std::collections::HashMap;
#[cfg(feature = "tls-ring")]
use std::sync::Arc;
use std::time::Duration;

#[cfg(feature = "tls-ring")]
use oxide_spice_client::tls::pki_types::CertificateDer;
#[cfg(feature = "tls-ring")]
use oxide_spice_client::tls::{ClientConfig, RootCertStore};
use oxide_spice_client::{
    AgentClipboardSelection, AgentEvent, AgentEvents, AgentFeatures, AgentHandle, AgentSendError,
    AgentState, ChannelSubscriptions, ClientError, ConnectOptions, CursorEvents,
    DisplayTopologyEvents, ErrorCategory, FileTransferMetadata, FileTransferState, GuestMonitor,
    GuestMonitorLayout, InputSendError, InputsHandle, KeyboardModifiers, MouseButton, MouseButtons,
    PlaybackAudioSettings, PlaybackPackets, PlaybackState, PointerPosition, PortChannel,
    PortInbound, PortState, RecordAudioSettings, RecordChannel, RecordState, SaslCredentials,
    SaslOptions, Session, SmartcardChannel, TicketSecret, TransportSecurity, UsbRedirChannel,
};
#[cfg(feature = "tls-ring")]
use oxide_spice_client::{MigrationTlsConfiguration, MigrationTlsPolicy};
use oxide_spice_helper_protocol::{
    HelperAgentFeatures, HelperAgentStateKind, HelperAudioDataMode, HelperButtonState,
    HelperChannelCapabilities, HelperClipboardFormat, HelperClipboardSelection,
    HelperConnectOptions, HelperEndpoint, HelperErrorCategory, HelperEvent,
    HelperFileTransferFailure, HelperFileTransferState, HelperGraphicsDevice, HelperIpcError,
    HelperKeyState, HelperMonitor, HelperMouseButton, HelperMouseMode, HelperNativeBackendStatus,
    HelperPixelFormat, HelperPlaybackStateKind, HelperPortStateKind, HelperRecordStateKind,
    HelperRect, HelperRequest, HelperSasl, HelperStatus, HelperTopologyMonitor,
    HelperTransportSecurity, HelperUsbDeviceIdentity,
};
use oxide_spice_protocol::{AgentClipboardType, ChannelType, Rect};
use tokio::sync::mpsc;
use tokio::task::JoinSet;

use crate::event_writer::EventSender;
#[cfg(unix)]
mod gl;
mod inventory;
#[cfg(feature = "smartcard")]
use crate::smartcard::{list_pcsc_readers, run_smartcard_redirection};
#[cfg(feature = "usbredir")]
use crate::usbredir::{UsbDeviceIdentity, list_usb_devices};
#[cfg(feature = "webdav")]
use crate::webdav::{WebDavConfig, run_webdav};

#[cfg(feature = "tls-ring")]
const MAX_TLS_ROOT_CERTIFICATES: usize = 64;
#[cfg(feature = "tls-ring")]
const MAX_TLS_ROOT_CERTIFICATE_BYTES: usize = 1024 * 1024;
const MAX_NATIVE_INTEGRATION_TASKS: usize = 64;
const MAX_HELPER_FILE_TRANSFERS: usize = 8;
const FILE_TRANSFER_COMMAND_QUEUE_CAPACITY: usize = 4;
const PORT_COMMAND_QUEUE_CAPACITY: usize = 16;

#[derive(Debug, thiserror::Error)]
pub enum HelperRuntimeError {
    #[error("SPICE client failed: {0}")]
    Client(#[from] ClientError),
    #[error("helper IPC failed: {0}")]
    Ipc(#[from] HelperIpcError),
    #[error("helper configuration is invalid: {0}")]
    Configuration(String),
    #[error("SPICE host API failed: {0}")]
    HostApi(String),
}

struct SessionResources {
    session: Session,
    inputs: Option<InputsHandle>,
    input_mouse_events: Option<InputsHandle>,
    input_modifier_events: Option<InputsHandle>,
    agent: AgentHandle,
    agent_state_events: AgentHandle,
    agent_offer_events: AgentHandle,
    agent_audio_events: AgentHandle,
    agent_graphics_events: AgentHandle,
    agent_events: Option<AgentEvents>,
    cursor_events: Option<CursorEvents>,
    topology_events: DisplayTopologyEvents,
    playback_packets: Option<PlaybackPackets>,
    record_channels: HashMap<u8, RecordChannel>,
    usbredir_channel_ids: Vec<u8>,
    smartcard_channel_ids: Vec<u8>,
    webdav_channel_ids: Vec<u8>,
    port_channel_ids: Vec<u8>,
    #[cfg(feature = "usbredir")]
    usb_slots: HashMap<u8, crate::usbredir::Slot>,
    virtual_cdrom_senders: HashMap<u8, mpsc::Sender<crate::usb_cdrom::VirtualCdromCommand>>,
    _usbredir_channels: Vec<UsbRedirChannel>,
    _smartcard_channels: Vec<SmartcardChannel>,
    _port_channels: Vec<oxide_spice_client::PortChannel>,
    integration_tasks: JoinSet<IntegrationCompletion>,
    file_transfer_senders: HashMap<u64, mpsc::Sender<FileTransferCommand>>,
    file_transfer_tasks: JoinSet<u64>,
    port_senders: HashMap<u8, mpsc::Sender<HelperPortCommand>>,
    port_tasks: JoinSet<u8>,
    background_tasks: JoinSet<()>,
    inventory: inventory::Watcher,
    #[cfg(unix)]
    gl_acks: Option<gl::Acks>,
    pending_clipboard_requests: HashMap<u64, oxide_spice_client::ClipboardRequest>,
    last_cursor_shape: CursorShapeCache,
}

struct IntegrationCompletion {
    context: String,
    result: Result<(), String>,
}

enum FileTransferCommand {
    Data(Vec<u8>),
    Finish,
    Cancel,
}

enum HelperPortCommand {
    Write(Vec<u8>),
    Break,
}

#[derive(Debug)]
#[cfg(feature = "tls-ring")]
struct HostnameMigrationTlsPolicy {
    client_config: Arc<ClientConfig>,
}

#[cfg(feature = "tls-ring")]
impl MigrationTlsPolicy for HostnameMigrationTlsPolicy {
    fn configure(
        &self,
        destination: &oxide_spice_protocol::MigrationDestination,
    ) -> Result<MigrationTlsConfiguration, ClientError> {
        Ok(MigrationTlsConfiguration {
            server_name: destination.host.clone(),
            client_config: self.client_config.clone(),
        })
    }
}

pub(crate) async fn run_helper(
    mut requests: mpsc::Receiver<HelperRequest>,
    events: EventSender,
    _encoding: oxide_spice_helper_protocol::WireEncoding,
    #[cfg(feature = "tls-ring")] migration: Arc<crate::migration::TicketBroker>,
) -> Result<(), HelperRuntimeError> {
    let Some(first_request) = requests.recv().await else {
        return Ok(());
    };
    let options = match first_request {
        HelperRequest::Connect { options } => options,
        HelperRequest::Close => return Ok(()),
        _ => {
            events.send_control(HelperEvent::Error {
                category: HelperErrorCategory::Configuration,
                message: "the first post-handshake helper request must be Connect or Close"
                    .to_owned(),
            })?;
            return Ok(());
        }
    };

    events.send_control(HelperEvent::Status {
        status: HelperStatus::Connecting,
        message: None,
    })?;
    #[cfg(feature = "tls-ring")]
    let request_tickets = options.request_migration_tickets;
    #[cfg(unix)]
    let receiver = match &options.endpoint {
        HelperEndpoint::UnixScanout { receiver, .. } => Some(receiver.clone()),
        _ => None,
    };
    #[cfg(unix)]
    let mut scanout = None;
    let connect_options = match build_connect_options(options).and_then(|config| {
        #[cfg(unix)]
        {
            scanout = receiver
                .map(|path| {
                    oxide_spice_helper_protocol::scanout::Sender::connect_with_encoding(
                        &path, _encoding,
                    )
                })
                .transpose()
                .map_err(|e| HelperRuntimeError::Configuration(e.to_string()))?;
        }
        Ok(config)
    }) {
        Ok(options) => options,
        Err(error) => {
            send_runtime_error(&events, &error)?;
            events.send_control(HelperEvent::Status {
                status: HelperStatus::Failed,
                message: Some(error.to_string()),
            })?;
            return Ok(());
        }
    };
    #[cfg(feature = "tls-ring")]
    let connect_options = {
        let mut options = connect_options;
        if request_tickets {
            options.proxy_migration_tickets = Some(migration);
        }
        options
    };
    let session = match Session::connect(connect_options).await {
        Ok(session) => session,
        Err(error) => {
            send_client_error(&events, &error)?;
            events.send_control(HelperEvent::Status {
                status: HelperStatus::Failed,
                message: Some(error.to_string()),
            })?;
            return Ok(());
        }
    };
    let mut resources = take_session_resources(session);
    #[cfg(unix)]
    if let Some(socket) = scanout {
        let frames = resources
            .session
            .take_gl_frames()
            .ok_or_else(|| HelperRuntimeError::HostApi("missing scanout receiver".into()))?;
        let acks = gl::Acks::default();
        resources.gl_acks = Some(acks.clone());
        resources.integration_tasks.spawn(async move {
            IntegrationCompletion {
                context: "local GPU scanout".into(),
                result: gl::forward(frames, socket, acks).await,
            }
        });
    }
    let drive_result = drive_session(&mut resources, &mut requests, &events).await;
    let shutdown_result = shutdown_session(resources, &events).await;
    let result = session_result(drive_result, shutdown_result);
    if let Err(error) = &result {
        send_runtime_error(&events, error)?;
        events.send_control(HelperEvent::Status {
            status: HelperStatus::Failed,
            message: Some(error.to_string()),
        })?;
    }
    result
}

fn session_result(
    drive: Result<(), HelperRuntimeError>,
    shutdown: Result<(), HelperRuntimeError>,
) -> Result<(), HelperRuntimeError> {
    // Watch receivers may close before the supervisor delivers the actual failure.
    // Prefer that failure over the resulting host API channel-closed error.
    match (drive, shutdown) {
        (Err(HelperRuntimeError::HostApi(_)), Err(error @ HelperRuntimeError::Client(_))) => {
            Err(error)
        }
        (Err(error), _) | (Ok(()), Err(error)) => Err(error),
        (Ok(()), Ok(())) => Ok(()),
    }
}

async fn drive_session(
    resources: &mut SessionResources,
    requests: &mut mpsc::Receiver<HelperRequest>,
    events: &EventSender,
) -> Result<(), HelperRuntimeError> {
    let capabilities = session_capabilities(resources);
    let server_identity = resources.session.server_identity();
    events.send_control(HelperEvent::Connected {
        session_id: resources.session.session_id(),
        capabilities,
    })?;
    events.send_control(HelperEvent::ServerIdentity {
        name: server_identity.name.map(|name| name.to_string()),
        uuid: server_identity.uuid,
    })?;
    events.send_control(HelperEvent::Status {
        status: HelperStatus::Connected,
        message: None,
    })?;
    if let Some(inputs) = resources.inputs.as_ref() {
        publish_mouse_mode(inputs.mouse_mode(), events)?;
        publish_keyboard_modifiers(inputs.modifiers_state(), events)?;
    }
    publish_agent_state(resources.agent.state(), events)?;
    publish_agent_audio_volume(resources.agent.audio_volume(), events)?;
    publish_agent_graphics_devices(resources.agent.graphics_devices(), events)?;
    start_generic_port_bridges(resources, events.clone());
    start_audio_state_watchers(resources, events.clone());

    let usb_notify = resources.inventory.usb_notify();
    let mut device_poll = tokio::time::interval(Duration::from_secs(1));
    device_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        let has_usb = !resources.usbredir_channel_ids.is_empty();
        let has_card = !resources.smartcard_channel_ids.is_empty();
        let poll_devices = resources.inventory.needs_poll_timer(has_usb, has_card);
        tokio::select! {
            _ = usb_notify.notified(), if resources.inventory.enabled && has_usb => {
                resources.inventory.schedule(has_usb, has_card);
            }
            _ = device_poll.tick(), if poll_devices => {
                resources.inventory.schedule(has_usb, has_card);
            }
            update=resources.inventory.next_snapshot(has_usb,has_card),if !resources.inventory.tasks.is_empty()=>{
                if let Some(Ok(snapshot))=update {
                    #[cfg(feature="usbredir")]
                    for slot in resources.usb_slots.values(){if let Some(d)=slot.device() && snapshot.removed(d){slot.remove(d);}}
                    let fresh=resources.inventory.accept(snapshot,events)?;
                    #[cfg(feature="usbredir")]
                    for device in fresh {
                        let Some(ch)=resources._usbredir_channels.first().map(|c|c.channel_id()).or_else(||resources.usb_slots.iter().filter(|(_,s)|s.device().is_none()).map(|(&id,_)|id).min()) else{break};
                        if let Err(msg)=start_filtered_usb(resources,ch,device,resources.inventory.filter.clone(),events){
                            send_action_error(events,&msg)?;
                        }
                    }
                    #[cfg(not(feature="usbredir"))] let _=fresh;
                }
            }
            request = requests.recv() => {
                let Some(request) = request else {
                    break;
                };
                if handle_request(request, resources, events).await? {
                    break;
                }
            }
            mouse_mode = next_mouse_mode(&mut resources.input_mouse_events) => {
                if let Some(mouse_mode) = mouse_mode {
                    publish_mouse_mode(
                        mouse_mode.map_err(|error| HelperRuntimeError::HostApi(error.to_string()))?,
                        events,
                    )?;
                }
            }
            modifiers = next_keyboard_modifiers(&mut resources.input_modifier_events) => {
                if let Some(modifiers) = modifiers {
                    publish_keyboard_modifiers(
                        modifiers.map_err(|error| HelperRuntimeError::HostApi(error.to_string()))?,
                        events,
                    )?;
                }
            }
            frame = resources.session.next_frame() => {
                match frame {
                    Ok(frame) => publish_frame(frame, events).await?,
                    Err(error) => {
                        if error.category() != ErrorCategory::Cancelled {
                            send_client_error(events, &error)?;
                        }
                        break;
                    }
                }
            }
            cursor = next_cursor(&mut resources.cursor_events) => {
                if let Some(cursor) = cursor {
                    publish_cursor(cursor?, &mut resources.last_cursor_shape, events)?;
                }
            }
            topology = resources.topology_events.next() => {
                publish_topology(topology?, events)?;
            }
            agent_event = next_agent_event(&mut resources.agent_events) => {
                if let Some(agent_event) = agent_event {
                    publish_agent_event(
                        agent_event.map_err(|error| HelperRuntimeError::HostApi(error.to_string()))?,
                        &mut resources.pending_clipboard_requests,
                        events,
                    )?;
                }
            }
            offers = resources.agent_offer_events.clipboard_offers_changed() => {
                publish_clipboard_offers(
                    offers.map_err(|error| HelperRuntimeError::HostApi(error.to_string()))?,
                    events,
                )?;
            }
            agent_state = resources.agent_state_events.changed() => {
                let agent_state = agent_state
                    .map_err(|error| HelperRuntimeError::HostApi(error.to_string()))?;
                publish_agent_state(agent_state, events)?;
            }
            volume = resources.agent_audio_events.audio_volume_changed() => {
                publish_agent_audio_volume(
                    volume.map_err(|error| HelperRuntimeError::HostApi(error.to_string()))?,
                    events,
                )?;
            }
            devices = resources.agent_graphics_events.graphics_devices_changed() => {
                publish_agent_graphics_devices(
                    devices.map_err(|error| HelperRuntimeError::HostApi(error.to_string()))?,
                    events,
                )?;
            }
            playback = next_playback(&mut resources.playback_packets) => {
                match playback {
                    Some(Ok(packet)) => {
                        events.send_control(HelperEvent::PlaybackData {
                            channel_id: packet.channel_id,
                            stream_generation: packet.stream_generation,
                            sequence: packet.sequence,
                            timestamp_ms: packet.timestamp_ms,
                            channels: packet.format.channels,
                            sample_rate_hz: packet.format.sample_rate_hz,
                            discontinuity: packet.discontinuity,
                            pcm_s16le: packet.interleaved_s16le,
                        })?;
                    }
                    // Playback is an optional channel: a malformed or aborted
                    // stream retires only its own pump. The client task has
                    // already published `PlaybackState::Closed`, and the queue
                    // replays the same terminal error forever, so stop
                    // consuming it instead of tearing down the desktop session
                    // (issue #5).
                    Some(Err(error)) => {
                        resources.playback_packets = None;
                        if error.category() != ErrorCategory::Cancelled {
                            send_client_error(events, &error)?;
                        }
                    }
                    None => {}
                }
            }
            integration = resources.integration_tasks.join_next(), if !resources.integration_tasks.is_empty() => {
                if let Some(integration) = integration {
                    publish_integration_completion(integration, events)?;
                }
            }
            transfer = resources.file_transfer_tasks.join_next(), if !resources.file_transfer_tasks.is_empty() => {
                if let Some(Ok(transfer_id)) = transfer {
                    resources.file_transfer_senders.remove(&transfer_id);
                }
            }
            port = resources.port_tasks.join_next(), if !resources.port_tasks.is_empty() => {
                if let Some(Ok(channel_id)) = port {
                    resources.port_senders.remove(&channel_id);
                }
            }
            _ = resources.background_tasks.join_next(), if !resources.background_tasks.is_empty() => {}
        }
    }

    Ok(())
}

async fn shutdown_session(
    mut resources: SessionResources,
    events: &EventSender,
) -> Result<(), HelperRuntimeError> {
    let mut first_error = events
        .send_control(HelperEvent::Status {
            status: HelperStatus::Closing,
            message: None,
        })
        .err()
        .map(HelperRuntimeError::Ipc);
    resources.integration_tasks.abort_all();
    while resources.integration_tasks.join_next().await.is_some() {}
    resources.file_transfer_senders.clear();
    resources.file_transfer_tasks.abort_all();
    while resources.file_transfer_tasks.join_next().await.is_some() {}
    resources.port_senders.clear();
    resources.port_tasks.abort_all();
    while resources.port_tasks.join_next().await.is_some() {}
    resources.background_tasks.abort_all();
    while resources.background_tasks.join_next().await.is_some() {}
    if let Err(error) = resources.session.shutdown().await
        && error.category() != ErrorCategory::Cancelled
        && first_error.is_none()
    {
        first_error = Some(HelperRuntimeError::Client(error));
    }
    if let Err(error) = events.send_control(HelperEvent::Status {
        status: HelperStatus::Disconnected,
        message: None,
    }) && first_error.is_none()
    {
        first_error = Some(HelperRuntimeError::Ipc(error));
    }
    match first_error {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

pub(crate) fn build_connect_options(
    options: HelperConnectOptions,
) -> Result<ConnectOptions, HelperRuntimeError> {
    let HelperConnectOptions {
        endpoint,
        ticket,
        transport_security,
        sasl,
        subscriptions,
        request_migration_tickets,
        max_clipboard_bytes,
        tls_ciphers,
    } = options;
    if request_migration_tickets && !matches!(&endpoint, HelperEndpoint::HttpConnect { .. }) {
        return Err(HelperRuntimeError::Configuration(
            "migration tickets require an HTTP CONNECT endpoint".into(),
        ));
    }
    if subscriptions.smartcard && !cfg!(feature = "smartcard") {
        return Err(HelperRuntimeError::Configuration(
            "Smartcard support is not compiled".to_owned(),
        ));
    }
    use oxide_spice_client::ConnectionEndpoint;
    let enable_gl = matches!(&endpoint, HelperEndpoint::UnixScanout { .. });
    let mut proxy_https = false;
    let mut proxy_credentials = None;
    let endpoint = match endpoint {
        #[cfg(target_os = "linux")]
        HelperEndpoint::UnixScanout { path, .. } => ConnectionEndpoint::Unix { path },
        #[cfg(not(target_os = "linux"))]
        HelperEndpoint::UnixScanout { .. } => {
            return Err(HelperRuntimeError::Configuration(
                "DMA-BUF scanout requires a Linux Unix-domain SPICE endpoint".into(),
            ));
        }
        HelperEndpoint::ChannelPorts {
            host,
            port,
            tls_port,
            secure_channels,
        } => ConnectionEndpoint::ChannelPorts {
            host,
            port,
            tls_port,
            secure_channels: secure_channels.into_iter().map(Into::into).collect(),
        },
        HelperEndpoint::HttpConnect {
            proxy_host,
            proxy_port,
            target,
            tls_port,
            https,
            username,
            password,
        } => {
            proxy_https = https;
            if let Some(user) = username {
                let pass = password.map(|s| s.into_inner()).unwrap_or_default();
                proxy_credentials = Some(oxide_spice_client::ProxyCredentials::new(user, pass));
            }
            ConnectionEndpoint::HttpConnect {
                proxy_host,
                proxy_port,
                target: TicketSecret::new(target.into_inner()),
                tls_port,
            }
        }
        HelperEndpoint::Tcp { host, port } => ConnectionEndpoint::Tcp { host, port },
        #[cfg(unix)]
        HelperEndpoint::Unix { path } => ConnectionEndpoint::Unix { path },
        #[cfg(not(unix))]
        HelperEndpoint::Unix { .. } => {
            return Err(HelperRuntimeError::Configuration(
                "Unix endpoints are unavailable on this helper target".into(),
            ));
        }
    };
    let mut connect_options =
        ConnectOptions::for_endpoint(endpoint, TicketSecret::new(ticket.into_inner()));
    connect_options.proxy_credentials = proxy_credentials;
    if let Some(limit) = max_clipboard_bytes {
        connect_options.max_clipboard_bytes = limit;
    }
    if proxy_https {
        #[cfg(feature = "tls-ring")]
        {
            let native = rustls_native_certs::load_native_certs();
            let mut roots = RootCertStore::empty();
            roots.add_parsable_certificates(native.certs);
            if roots.is_empty() {
                return Err(HelperRuntimeError::Configuration(
                    "no system CA certificates are available for HTTPS proxy".into(),
                ));
            }
            connect_options.proxy_tls_config = Some(Arc::new(
                ClientConfig::builder()
                    .with_root_certificates(roots)
                    .with_no_client_auth(),
            ));
        }
        #[cfg(not(feature = "tls-ring"))]
        {
            return Err(HelperRuntimeError::Configuration(
                "HTTPS proxy requires TLS support in this helper build".into(),
            ));
        }
    }
    connect_options.disabled_channels =
        Vec::<oxide_spice_helper_protocol::HelperSecureChannel>::from(subscriptions.disabled)
            .into_iter()
            .map(Into::into)
            .collect();
    connect_options.enable_gl_scanout = enable_gl;
    connect_options.subscriptions = ChannelSubscriptions {
        playback: subscriptions.playback,
        record: subscriptions.record,
        usbredir: subscriptions.usbredir,
        smartcard: subscriptions.smartcard,
    };
    connect_options.transport_security = match transport_security {
        HelperTransportSecurity::Plain => {
            if tls_ciphers.is_some() {
                return Err(HelperRuntimeError::Configuration(
                    "tls-ciphers requires a TLS transport".into(),
                ));
            }
            TransportSecurity::Plain
        }
        #[cfg(feature = "tls-ring")]
        HelperTransportSecurity::SystemTls {
            server_name,
            host_subject,
        } => {
            let provider = resolve_tls_provider(tls_ciphers.as_deref())?;
            let native = rustls_native_certs::load_native_certs();
            let mut roots = RootCertStore::empty();
            roots.add_parsable_certificates(native.certs);
            if roots.is_empty() {
                return Err(HelperRuntimeError::Configuration(
                    "no system CA certificates are available".into(),
                ));
            }
            if let Some(subject) = host_subject {
                TransportSecurity::tls_with_subject_and_provider(roots, &subject, provider)
                    .map_err(|e| HelperRuntimeError::Configuration(e.to_string()))?
            } else {
                let config = Arc::new(
                    ClientConfig::builder_with_provider(provider)
                        .with_safe_default_protocol_versions()
                        .map_err(|e| HelperRuntimeError::Configuration(e.to_string()))?
                        .with_root_certificates(roots)
                        .with_no_client_auth(),
                );
                connect_options.migration_tls_policy = Some(Arc::new(HostnameMigrationTlsPolicy {
                    client_config: config.clone(),
                }));
                TransportSecurity::Tls {
                    server_name,
                    client_config: config,
                }
            }
        }
        #[cfg(feature = "tls-ring")]
        HelperTransportSecurity::TlsSubject {
            host_subject,
            root_certificates_der,
        } => {
            let provider = resolve_tls_provider(tls_ciphers.as_deref())?;
            TransportSecurity::tls_with_subject_and_provider(
                tls_roots(root_certificates_der)?,
                &host_subject,
                provider,
            )
            .map_err(|error| HelperRuntimeError::Configuration(error.to_string()))?
        }
        #[cfg(feature = "tls-ring")]
        HelperTransportSecurity::Tls {
            server_name,
            root_certificates_der,
        } => {
            let provider = resolve_tls_provider(tls_ciphers.as_deref())?;
            let config = Arc::new(
                ClientConfig::builder_with_provider(provider)
                    .with_safe_default_protocol_versions()
                    .map_err(|e| HelperRuntimeError::Configuration(e.to_string()))?
                    .with_root_certificates(tls_roots(root_certificates_der)?)
                    .with_no_client_auth(),
            );
            connect_options.migration_tls_policy = Some(Arc::new(HostnameMigrationTlsPolicy {
                client_config: config.clone(),
            }));
            TransportSecurity::Tls {
                server_name,
                client_config: config,
            }
        }
        #[cfg(not(feature = "tls-ring"))]
        _ => {
            let _ = tls_ciphers;
            return Err(HelperRuntimeError::Configuration(
                "TLS is disabled in this helper build".into(),
            ));
        }
    };
    connect_options.sasl = sasl.map(build_sasl_options);
    Ok(connect_options)
}

#[cfg(feature = "tls-ring")]
fn resolve_tls_provider(
    tls_ciphers: Option<&str>,
) -> Result<Arc<oxide_spice_client::tls::crypto::CryptoProvider>, HelperRuntimeError> {
    use oxide_spice_client::tls::SupportedCipherSuite;
    use oxide_spice_client::tls::crypto::ring::{self, cipher_suite};

    let mut provider = ring::default_provider();
    let Some(spec) = tls_ciphers else {
        return Ok(Arc::new(provider));
    };
    let mut selected_tls12 = Vec::new();
    for raw in spec.split(':') {
        let token = raw.trim();
        if token.is_empty() {
            continue;
        }
        match token {
            // OpenSSL `SSL_CTX_set_cipher_list` does not configure TLS 1.3 suites:
            // TLS 1.3 names are skipped here and fail below if no TLS 1.2 suite matched.
            "TLS_AES_256_GCM_SHA384"
            | "TLS13_AES_256_GCM_SHA384"
            | "TLS_AES_128_GCM_SHA256"
            | "TLS13_AES_128_GCM_SHA256"
            | "TLS_CHACHA20_POLY1305_SHA256"
            | "TLS13_CHACHA20_POLY1305_SHA256" => {}
            "ECDHE-ECDSA-AES256-GCM-SHA384" | "TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384" => {
                if !selected_tls12.contains(&cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384)
                {
                    selected_tls12.push(cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_256_GCM_SHA384);
                }
            }
            "ECDHE-ECDSA-AES128-GCM-SHA256" | "TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256" => {
                if !selected_tls12.contains(&cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256)
                {
                    selected_tls12.push(cipher_suite::TLS_ECDHE_ECDSA_WITH_AES_128_GCM_SHA256);
                }
            }
            "ECDHE-ECDSA-CHACHA20-POLY1305" | "TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256" => {
                if !selected_tls12
                    .contains(&cipher_suite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256)
                {
                    selected_tls12
                        .push(cipher_suite::TLS_ECDHE_ECDSA_WITH_CHACHA20_POLY1305_SHA256);
                }
            }
            "ECDHE-RSA-AES256-GCM-SHA384" | "TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384" => {
                if !selected_tls12.contains(&cipher_suite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384) {
                    selected_tls12.push(cipher_suite::TLS_ECDHE_RSA_WITH_AES_256_GCM_SHA384);
                }
            }
            "ECDHE-RSA-AES128-GCM-SHA256" | "TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256" => {
                if !selected_tls12.contains(&cipher_suite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256) {
                    selected_tls12.push(cipher_suite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256);
                }
            }
            "ECDHE-RSA-CHACHA20-POLY1305" | "TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256" => {
                if !selected_tls12
                    .contains(&cipher_suite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256)
                {
                    selected_tls12.push(cipher_suite::TLS_ECDHE_RSA_WITH_CHACHA20_POLY1305_SHA256);
                }
            }
            unsupported => {
                return Err(HelperRuntimeError::Configuration(format!(
                    "unsupported tls-ciphers entry: {unsupported}"
                )));
            }
        }
    }
    if selected_tls12.is_empty() {
        return Err(HelperRuntimeError::Configuration(
            "tls-ciphers did not match any supported TLS 1.2 cipher suite".into(),
        ));
    }
    // Always preserve the provider's original TLS 1.3 suites and order, and
    // replace only the TLS 1.2 portion to match `SSL_CTX_set_cipher_list`.
    let mut final_suites: Vec<SupportedCipherSuite> = provider
        .cipher_suites
        .into_iter()
        .filter(|suite| matches!(suite, SupportedCipherSuite::Tls13(_)))
        .collect();
    final_suites.extend(selected_tls12);
    provider.cipher_suites = final_suites;
    Ok(Arc::new(provider))
}

#[cfg(feature = "tls-ring")]
fn tls_roots(certificates: Vec<Vec<u8>>) -> Result<RootCertStore, HelperRuntimeError> {
    if certificates.is_empty() || certificates.len() > MAX_TLS_ROOT_CERTIFICATES {
        return Err(HelperRuntimeError::Configuration(
            "TLS requires a bounded non-empty root certificate list".into(),
        ));
    }
    let mut roots = RootCertStore::empty();
    for certificate in certificates {
        if certificate.is_empty() || certificate.len() > MAX_TLS_ROOT_CERTIFICATE_BYTES {
            return Err(HelperRuntimeError::Configuration(
                "TLS root certificate exceeds its size bound".into(),
            ));
        }
        roots.add(CertificateDer::from(certificate)).map_err(|_| {
            HelperRuntimeError::Configuration("invalid TLS root certificate".into())
        })?;
    }
    Ok(roots)
}

fn build_sasl_options(sasl: HelperSasl) -> SaslOptions {
    match sasl {
        HelperSasl::Gssapi { hostname, service } => {
            let mut options = SaslOptions::gssapi(hostname);
            options.service = service;
            options
        }
        HelperSasl::Password {
            hostname,
            service,
            authentication_id,
            authorization_id,
            password,
            allow_gssapi,
        } => {
            let mut credentials = SaslCredentials::new(authentication_id, password.into_inner());
            if let Some(authorization_id) = authorization_id {
                credentials = credentials.with_authorization_id(authorization_id);
            }
            let mut options = SaslOptions::with_credentials(hostname, credentials);
            options.service = service;
            options.allow_gssapi = allow_gssapi;
            options
        }
    }
}

fn take_session_resources(mut session: Session) -> SessionResources {
    let inputs = session.inputs();
    let input_mouse_events = inputs.clone();
    let input_modifier_events = inputs.clone();
    let agent = session.agent();
    let agent_state_events = agent.clone();
    let agent_offer_events = agent.clone();
    let agent_audio_events = agent.clone();
    let agent_graphics_events = agent.clone();
    let agent_events = session.take_agent_events();
    let cursor_events = session.cursor_events();
    let topology_events = session.display_topology_events();
    let playback_packets = session.take_playback_packets();
    let record_channels: HashMap<_, _> = session
        .take_record_channels()
        .into_iter()
        .map(|channel| (channel.channel_id(), channel))
        .collect();
    let usbredir_channels = session.take_usbredir_channels();
    let usbredir_channel_ids = usbredir_channels
        .iter()
        .map(|channel| channel.channel_id())
        .collect();
    let smartcard_channels = session.take_smartcard_channels();
    let smartcard_channel_ids = smartcard_channels
        .iter()
        .map(|channel| channel.channel_id())
        .collect();
    let port_channels = session.take_port_channels();
    let webdav_channel_ids = port_channels
        .iter()
        .filter(|channel| channel.channel_type() == ChannelType::WebDav)
        .map(|channel| channel.channel_id())
        .collect();
    let port_channel_ids = port_channels
        .iter()
        .filter(|channel| channel.channel_type() == ChannelType::Port)
        .map(|channel| channel.channel_id())
        .collect();
    SessionResources {
        usbredir_channel_ids,
        smartcard_channel_ids,
        webdav_channel_ids,
        port_channel_ids,
        #[cfg(feature = "usbredir")]
        usb_slots: HashMap::new(),
        virtual_cdrom_senders: HashMap::new(),
        _usbredir_channels: usbredir_channels,
        _smartcard_channels: smartcard_channels,
        _port_channels: port_channels,
        integration_tasks: JoinSet::new(),
        file_transfer_senders: HashMap::new(),
        file_transfer_tasks: JoinSet::new(),
        port_senders: HashMap::new(),
        port_tasks: JoinSet::new(),
        background_tasks: JoinSet::new(),
        inventory: Default::default(),
        #[cfg(unix)]
        gl_acks: None,
        session,
        inputs,
        input_mouse_events,
        input_modifier_events,
        agent,
        agent_state_events,
        agent_offer_events,
        agent_audio_events,
        agent_graphics_events,
        agent_events,
        cursor_events,
        topology_events,
        playback_packets,
        record_channels,
        pending_clipboard_requests: HashMap::new(),
        last_cursor_shape: CursorShapeCache::default(),
    }
}

#[cfg(feature = "webdav")]
fn start_webdav_integration(
    resources: &mut SessionResources,
    channel_id: u8,
    root: std::path::PathBuf,
    read_only: bool,
) -> Result<(), String> {
    ensure_integration_task_capacity(resources)?;
    let position = resources._port_channels.iter().position(|channel| {
        channel.channel_type() == ChannelType::WebDav && channel.channel_id() == channel_id
    });
    let Some(position) = position else {
        return Err("unknown or already active WebDAV channel id".to_owned());
    };
    let channel = resources._port_channels.swap_remove(position);
    resources.integration_tasks.spawn(async move {
        let result = run_webdav(channel, WebDavConfig { root, read_only })
            .await
            .map_err(|error| error.to_string());
        IntegrationCompletion {
            context: format!("WebDAV channel {channel_id}"),
            result,
        }
    });
    Ok(())
}

#[cfg(not(feature = "webdav"))]
fn start_webdav_integration(
    _resources: &mut SessionResources,
    _channel_id: u8,
    _root: std::path::PathBuf,
    _read_only: bool,
) -> Result<(), String> {
    Err("WebDAV support is disabled in this helper build".to_owned())
}

fn start_generic_port_bridges(resources: &mut SessionResources, events: EventSender) {
    while let Some(position) = resources
        ._port_channels
        .iter()
        .position(|channel| channel.channel_type() == ChannelType::Port)
    {
        let channel = resources._port_channels.swap_remove(position);
        let channel_id = channel.channel_id();
        let (commands, command_receiver) = mpsc::channel(PORT_COMMAND_QUEUE_CAPACITY);
        resources.port_senders.insert(channel_id, commands);
        let task_events = events.clone();
        resources.port_tasks.spawn(async move {
            run_port_bridge(channel, command_receiver, task_events).await;
            channel_id
        });
    }
}

async fn run_port_bridge(
    mut channel: PortChannel,
    mut commands: mpsc::Receiver<HelperPortCommand>,
    events: EventSender,
) {
    let channel_id = channel.channel_id();
    let mut state_events = channel.state_events();
    if publish_port_state(state_events.state(), &events).is_err() {
        return;
    }
    let mut state_open = true;
    loop {
        tokio::select! {
            state = state_events.changed(), if state_open => match state {
                Ok(state) => {
                    if publish_port_state(state, &events).is_err() {
                        return;
                    }
                }
                Err(_) => {
                    state_open = false;
                }
            },
            inbound = channel.next() => match inbound {
                Ok(PortInbound::Data { bytes, discontinuity }) => {
                    if events.send_control(HelperEvent::PortData {
                        channel_id,
                        discontinuity,
                        data: bytes.to_vec(),
                    }).is_err() {
                        return;
                    }
                }
                Ok(PortInbound::Break) => {
                    if events.send_control(HelperEvent::PortBreak { channel_id }).is_err() {
                        return;
                    }
                }
                Err(error) => {
                    let _ = events.send_control(HelperEvent::Error {
                        category: HelperErrorCategory::Protocol,
                        message: format!("Port channel {channel_id} failed: {error}"),
                    });
                    return;
                }
            },
            command = commands.recv() => match command {
                Some(HelperPortCommand::Write(data)) => {
                    if let Err(error) = channel.write(&data).await {
                        let _ = events.send_control(HelperEvent::Error {
                            category: HelperErrorCategory::Protocol,
                            message: format!("Port channel {channel_id} rejected data: {error}"),
                        });
                    }
                }
                Some(HelperPortCommand::Break) => {
                    if let Err(error) = channel.send_break().await {
                        let _ = events.send_control(HelperEvent::Error {
                            category: HelperErrorCategory::Protocol,
                            message: format!("Port channel {channel_id} rejected break: {error}"),
                        });
                    }
                }
                None => return,
            }
        }
    }
}

fn publish_port_state(state: PortState, events: &EventSender) -> Result<(), HelperIpcError> {
    let (connection_generation, channel_id, state, name, opened) = match state {
        PortState::AwaitingInit {
            connection_generation,
            channel_id,
            ..
        } => (
            connection_generation,
            channel_id,
            HelperPortStateKind::AwaitingInit,
            None,
            false,
        ),
        PortState::Ready {
            connection_generation,
            channel_id,
            name,
            opened,
            ..
        } => (
            connection_generation,
            channel_id,
            HelperPortStateKind::Ready,
            Some(name.to_string()),
            opened,
        ),
        PortState::Closed {
            connection_generation,
            channel_id,
            name,
            ..
        } => (
            connection_generation,
            channel_id,
            HelperPortStateKind::Closed,
            name.map(|name| name.to_string()),
            false,
        ),
    };
    events.send_control(HelperEvent::PortState {
        connection_generation,
        channel_id,
        state,
        name,
        opened,
    })
}

fn send_port_command(
    resources: &SessionResources,
    channel_id: u8,
    command: HelperPortCommand,
) -> Result<(), String> {
    let sender = resources
        .port_senders
        .get(&channel_id)
        .ok_or_else(|| "unknown or closed Port channel id".to_owned())?;
    sender.try_send(command).map_err(|error| match error {
        mpsc::error::TrySendError::Full(_) => "Port command queue is full".to_owned(),
        mpsc::error::TrySendError::Closed(_) => "Port task is closed".to_owned(),
    })
}

#[cfg(feature = "usbredir")]
fn start_filtered_usb(
    resources: &mut SessionResources,
    channel_id: u8,
    device: HelperUsbDeviceIdentity,
    filter: Option<oxide_spice_helper_protocol::UsbFilter>,
    events: &EventSender,
) -> Result<(), String> {
    let device = UsbDeviceIdentity {
        bus_number: device.bus_number,
        device_address: device.device_address,
        vendor_id: device.vendor_id,
        product_id: device.product_id,
    };
    if resources
        .usb_slots
        .values()
        .any(|s| s.device() == Some(device))
    {
        return Err("USB device already selected".into());
    }
    if let Some(slot) = resources.usb_slots.get(&channel_id) {
        return if slot.attach(device, filter) {
            Ok(())
        } else {
            Err("USB redirection channel already active".into())
        };
    }
    ensure_integration_task_capacity(resources)?;
    let position = resources
        ._usbredir_channels
        .iter()
        .position(|channel| channel.channel_id() == channel_id);
    let Some(position) = position else {
        return Err("unknown or already active USB redirection channel id".to_owned());
    };
    let channel = resources._usbredir_channels.swap_remove(position);
    let slot = crate::usbredir::Slot::new(device, filter, Some(events.clone()));
    resources.usb_slots.insert(channel_id, slot.clone());
    resources.integration_tasks.spawn(async move {
        let result = crate::usbredir::run_slot(channel, slot)
            .await
            .map_err(|error| error.to_string());
        IntegrationCompletion {
            context: format!("USB redirection channel {channel_id}"),
            result,
        }
    });
    Ok(())
}

#[cfg(feature = "smartcard")]
fn start_smartcard_integration(
    resources: &mut SessionResources,
    channel_id: u8,
    display_name: String,
) -> Result<(), String> {
    ensure_integration_task_capacity(resources)?;
    let position = resources
        ._smartcard_channels
        .iter()
        .position(|channel| channel.channel_id() == channel_id);
    let Some(position) = position else {
        return Err("unknown or already active Smartcard channel id".to_owned());
    };
    let channel = resources._smartcard_channels.swap_remove(position);
    resources.integration_tasks.spawn(async move {
        let result = async {
            let readers = tokio::task::spawn_blocking(list_pcsc_readers)
                .await
                .map_err(|_| "PC/SC reader discovery panicked".to_owned())?
                .map_err(|error| error.to_string())?;
            let reader = readers
                .into_iter()
                .find(|reader| reader.display_name() == display_name)
                .ok_or_else(|| format!("PC/SC reader {display_name:?} is not available"))?;
            run_smartcard_redirection(channel, reader)
                .await
                .map_err(|error| error.to_string())
        }
        .await;
        IntegrationCompletion {
            context: format!("Smartcard channel {channel_id}"),
            result,
        }
    });
    Ok(())
}

#[cfg(not(feature = "smartcard"))]
fn start_smartcard_integration(
    _resources: &mut SessionResources,
    _channel_id: u8,
    _display_name: String,
) -> Result<(), String> {
    Err("Smartcard redirection support is disabled in this helper build".to_owned())
}

fn ensure_integration_task_capacity(resources: &SessionResources) -> Result<(), String> {
    if resources.integration_tasks.len() >= MAX_NATIVE_INTEGRATION_TASKS {
        Err("native integration task limit reached".to_owned())
    } else {
        Ok(())
    }
}

fn session_capabilities(resources: &SessionResources) -> HelperChannelCapabilities {
    HelperChannelCapabilities {
        inputs: resources.inputs.is_some(),
        raw_scancodes: resources
            .inputs
            .as_ref()
            .is_some_and(InputsHandle::raw_scancodes_supported),
        cursor: resources.cursor_events.is_some(),
        agent: true,
        playback_channel_ids: resources
            .session
            .playback_channels()
            .iter()
            .map(|channel| channel.channel_id())
            .collect(),
        record_channel_ids: resources.record_channels.keys().copied().collect(),
        port_channel_ids: resources.port_channel_ids.clone(),
        usbredir_channel_ids: resources.usbredir_channel_ids.clone(),
        smartcard_channel_ids: resources.smartcard_channel_ids.clone(),
        webdav_channel_ids: resources.webdav_channel_ids.clone(),
    }
}

fn publish_integration_completion(
    completion: Result<IntegrationCompletion, tokio::task::JoinError>,
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    match completion {
        Ok(IntegrationCompletion { result: Ok(()), .. }) => Ok(()),
        Ok(IntegrationCompletion {
            context,
            result: Err(message),
        }) => events.send_control(HelperEvent::Error {
            category: HelperErrorCategory::Internal,
            message: format!("{context} failed: {message}"),
        }),
        Err(error) => events.send_control(HelperEvent::Error {
            category: HelperErrorCategory::Internal,
            message: format!("native integration task failed: {error}"),
        }),
    }
}

async fn handle_request(
    request: HelperRequest,
    resources: &mut SessionResources,
    events: &EventSender,
) -> Result<bool, HelperRuntimeError> {
    let result = match request {
        HelperRequest::Hello { .. } => {
            Err("Hello is only valid as the first IPC request".to_owned())
        }
        HelperRequest::Connect { .. } => Err("the helper already owns a SPICE session".to_owned()),
        HelperRequest::MigrationTicket { .. } => Err("no pending proxy migration request".into()),
        HelperRequest::Close => return Ok(true),
        HelperRequest::PointerPosition {
            x,
            y,
            buttons,
            display_id,
        } => with_inputs(resources, |inputs| {
            inputs
                .set_pointer_position(PointerPosition {
                    x,
                    y,
                    buttons: mouse_buttons(buttons)?,
                    display_id,
                })
                .map_err(input_error)
        }),
        HelperRequest::PointerMotion { dx, dy, buttons } => {
            let Some(inputs) = resources.inputs.as_ref() else {
                return send_action_error(events, "server has no Inputs channel");
            };
            match mouse_buttons(buttons) {
                Ok(buttons) => inputs
                    .move_pointer(dx, dy, buttons)
                    .await
                    .map_err(input_error),
                Err(message) => Err(message.to_owned()),
            }
        }
        HelperRequest::MouseButton {
            button,
            state,
            buttons,
        } => {
            let Some(inputs) = resources.inputs.as_ref() else {
                return send_action_error(events, "server has no Inputs channel");
            };
            match mouse_buttons(buttons) {
                Ok(buttons) => match state {
                    HelperButtonState::Pressed => {
                        inputs.button_press(mouse_button(button), buttons).await
                    }
                    HelperButtonState::Released => {
                        inputs.button_release(mouse_button(button), buttons).await
                    }
                }
                .map_err(input_error),
                Err(message) => Err(message.to_owned()),
            }
        }
        HelperRequest::KeyCode { code, state } => {
            let Some(inputs) = resources.inputs.as_ref() else {
                return send_action_error(events, "server has no Inputs channel");
            };
            match state {
                HelperKeyState::Pressed => inputs.key_down(code).await,
                HelperKeyState::Released => inputs.key_up(code).await,
            }
            .map_err(input_error)
        }
        HelperRequest::Scancodes { bytes } => {
            let Some(inputs) = resources.inputs.as_ref() else {
                return send_action_error(events, "server has no Inputs channel");
            };
            inputs.scancodes(&bytes).await.map_err(input_error)
        }
        HelperRequest::Modifiers { bits } => {
            let Some(inputs) = resources.inputs.as_ref() else {
                return send_action_error(events, "server has no Inputs channel");
            };
            match KeyboardModifiers::from_bits(bits) {
                Ok(modifiers) => inputs.modifiers(modifiers).await.map_err(input_error),
                Err(_) => Err("invalid keyboard modifier bits".to_owned()),
            }
        }
        HelperRequest::ClipboardOffer { selection, formats } => resources
            .agent
            .offer_clipboard(
                clipboard_selection(selection),
                formats
                    .into_iter()
                    .map(clipboard_type)
                    .collect::<Vec<_>>()
                    .into(),
            )
            .await
            .map_err(agent_error),
        HelperRequest::ClipboardRelease { selection } => resources
            .agent
            .release_clipboard(clipboard_selection(selection))
            .await
            .map_err(agent_error),
        HelperRequest::ClipboardRequest { selection, format } => {
            let agent = resources.agent.clone();
            let events = events.clone();
            resources.background_tasks.spawn(async move {
                match agent
                    .request_clipboard(clipboard_selection(selection), clipboard_type(format))
                    .await
                {
                    Ok(data) => {
                        let _ = events.send_control(HelperEvent::ClipboardData {
                            selection,
                            format,
                            data: data.to_vec(),
                        });
                    }
                    Err(error) => {
                        let _ = events.send_control(HelperEvent::Error {
                            category: HelperErrorCategory::Protocol,
                            message: error.to_string(),
                        });
                    }
                }
            });
            Ok(())
        }
        HelperRequest::ClipboardProvide { request_id, data } => {
            if !resources
                .pending_clipboard_requests
                .contains_key(&request_id)
            {
                Err("unknown clipboard request id".to_owned())
            } else {
                let result = resources
                    .agent
                    .provide_clipboard(request_id, data.into())
                    .await
                    .map_err(agent_error);
                resources.pending_clipboard_requests.remove(&request_id);
                result
            }
        }
        HelperRequest::FileTransferStart {
            transfer_id,
            file_name,
            size,
        } => start_file_transfer(resources, events.clone(), transfer_id, file_name, size),
        HelperRequest::FileTransferData { transfer_id, data } => send_file_transfer_command(
            resources,
            events,
            transfer_id,
            FileTransferCommand::Data(data),
        ),
        HelperRequest::FileTransferFinish { transfer_id } => {
            send_file_transfer_command(resources, events, transfer_id, FileTransferCommand::Finish)
        }
        HelperRequest::FileTransferCancel { transfer_id } => {
            send_file_transfer_command(resources, events, transfer_id, FileTransferCommand::Cancel)
        }
        HelperRequest::PortWrite { channel_id, data } => {
            send_port_command(resources, channel_id, HelperPortCommand::Write(data))
        }
        HelperRequest::PortBreak { channel_id } => {
            send_port_command(resources, channel_id, HelperPortCommand::Break)
        }
        HelperRequest::MonitorLayout { monitors } => resources
            .agent
            .set_monitor_layout(GuestMonitorLayout {
                monitors: monitors
                    .into_iter()
                    .map(guest_monitor)
                    .collect::<Vec<_>>()
                    .into(),
            })
            .map_err(agent_error),
        HelperRequest::SyncAgentAudioVolume {
            is_playback,
            muted,
            volumes,
        } => resources
            .agent
            .sync_audio_volume(is_playback, muted, volumes)
            .await
            .map_err(agent_error),
        HelperRequest::RecordBegin { channel_id } => {
            let Some(channel) = resources.record_channels.get(&channel_id) else {
                return send_action_error(events, "unknown Record channel id");
            };
            channel
                .begin()
                .await
                .map(|_| ())
                .map_err(|error| error.to_string())
        }
        HelperRequest::RecordData {
            channel_id,
            timestamp_ms,
            pcm_s16le,
        } => {
            let Some(channel) = resources.record_channels.get(&channel_id) else {
                return send_action_error(events, "unknown Record channel id");
            };
            channel
                .try_queue_pcm_at(timestamp_ms, pcm_s16le)
                .map_err(|error| error.to_string())
        }
        HelperRequest::WatchNativeDevices {
            auto_redirect_filter,
        } => resources.inventory.configure(
            auto_redirect_filter,
            !resources.usbredir_channel_ids.is_empty(),
            !resources.smartcard_channel_ids.is_empty(),
        ),
        HelperRequest::GlDrawDone { frame_id } => {
            #[cfg(unix)]
            {
                resources
                    .gl_acks
                    .as_ref()
                    .ok_or("scanout not active".to_owned())
                    .and_then(|acks| acks.finish(frame_id))
            }
            #[cfg(not(unix))]
            {
                let _ = frame_id;
                Err("scanout not active".into())
            }
        }
        HelperRequest::ListNativeDevices => {
            start_native_device_discovery(resources, events.clone())
        }
        HelperRequest::StartWebDav {
            channel_id,
            root,
            read_only,
        } => start_webdav_integration(resources, channel_id, root, read_only),
        HelperRequest::StartUsbRedirection { channel_id, device } => {
            #[cfg(feature = "usbredir")]
            {
                start_filtered_usb(resources, channel_id, device, None, events)
            }
            #[cfg(not(feature = "usbredir"))]
            {
                let _ = (channel_id, device);
                Err("USB redirection support is disabled".into())
            }
        }
        HelperRequest::StopUsbRedirection { channel_id } => {
            #[cfg(feature = "usbredir")]
            {
                resources
                    .usb_slots
                    .get(&channel_id)
                    .and_then(|slot| slot.device().map(|id| slot.remove(id)))
                    .ok_or_else(|| "USB channel has no selected device".into())
            }
            #[cfg(not(feature = "usbredir"))]
            {
                let _ = channel_id;
                Err("USB redirection support is disabled".into())
            }
        }
        HelperRequest::StartVirtualCdrom { channel_id, path } => {
            if let Some(sender) = resources.virtual_cdrom_senders.get(&channel_id) {
                sender
                    .try_send(crate::usb_cdrom::VirtualCdromCommand::Mount(path))
                    .map_err(|_| "virtual CD-ROM channel is busy or closed".to_owned())
            } else {
                ensure_integration_task_capacity(resources).and_then(|()| {
                    let position = resources
                        ._usbredir_channels
                        .iter()
                        .position(|channel| channel.channel_id() == channel_id)
                        .ok_or_else(|| {
                            "unknown or already active USB redirection channel id".to_owned()
                        })?;
                    let channel = resources._usbredir_channels.swap_remove(position);
                    let (cmd_tx, cmd_rx) = mpsc::channel(8);
                    let events_tx = events.clone();
                    resources.virtual_cdrom_senders.insert(channel_id, cmd_tx);
                    resources.integration_tasks.spawn(async move {
                        let events_state = events_tx.clone();
                        let result = crate::usb_cdrom::run_virtual_cdrom_channel(
                            channel,
                            path,
                            cmd_rx,
                            move |mounted_name| {
                                let _ = events_state.send_control(HelperEvent::VirtualCdromState {
                                    channel_id,
                                    mounted_name,
                                });
                            },
                        )
                        .await
                        .map_err(|error| error.to_string());
                        if result.is_err() {
                            let _ = events_tx.send_control(HelperEvent::VirtualCdromState {
                                channel_id,
                                mounted_name: None,
                            });
                        }
                        IntegrationCompletion {
                            context: format!("virtual CD-ROM channel {channel_id}"),
                            result,
                        }
                    });
                    Ok(())
                })
            }
        }
        HelperRequest::StopVirtualCdrom { channel_id } => {
            if let Some(sender) = resources.virtual_cdrom_senders.get(&channel_id) {
                sender
                    .try_send(crate::usb_cdrom::VirtualCdromCommand::Eject)
                    .map_err(|_| "virtual CD-ROM channel is busy or closed".to_owned())
            } else {
                Err("USB channel has no active virtual CD-ROM".into())
            }
        }
        HelperRequest::SetDisplayConfig { config } => {
            let agent_config = oxide_spice_client::AgentDisplayConfig {
                disable_wallpaper: config.disable_wallpaper,
                disable_font_smooth: config.disable_font_smooth,
                disable_animation: config.disable_animation,
                color_depth: config.color_depth,
            };
            resources
                .agent
                .set_display_config(agent_config)
                .await
                .map_err(|error| error.to_string())
        }
        HelperRequest::SetDisplayQuality {
            image_compression,
            video_codecs,
        } => {
            let mut prefs = oxide_spice_client::DisplayQualityPreferences::default();
            if let Some(compression) = image_compression {
                prefs.image_compression = compression.into();
            }
            if let Some(codecs) = video_codecs {
                prefs.video_codecs = codecs.into_iter().map(Into::into).collect();
            }
            resources.session.set_display_preferences(prefs);
            Ok(())
        }
        HelperRequest::SetMaxClipboardBytes { bytes } => resources
            .agent
            .set_max_clipboard_bytes(bytes)
            .await
            .map_err(|error| error.to_string()),
        HelperRequest::StartSoftwareSmartcard {
            channel_id,
            database,
            certificates,
        } => {
            #[cfg(feature = "smartcard")]
            {
                ensure_integration_task_capacity(resources).and_then(|()| {
                    let pos = resources
                        ._smartcard_channels
                        .iter()
                        .position(|c| c.channel_id() == channel_id)
                        .ok_or("unknown or already active smartcard channel")?;
                    let worker = crate::smartcard::SoftwareCard::spawn(&database, &certificates)
                        .map_err(|e| e.to_string())?;
                    let ch = resources._smartcard_channels.swap_remove(pos);
                    resources.integration_tasks.spawn(async move {
                        IntegrationCompletion {
                            context: format!("software smartcard channel {channel_id}"),
                            result: worker.run(ch).await.map_err(|e| e.to_string()),
                        }
                    });
                    Ok(())
                })
            }
            #[cfg(not(feature = "smartcard"))]
            {
                let _ = (channel_id, database, certificates);
                Err("smartcard support is disabled".into())
            }
        }
        HelperRequest::StartSmartcardRedirection {
            channel_id,
            display_name,
        } => start_smartcard_integration(resources, channel_id, display_name),
    };
    if let Err(message) = result {
        events.send_control(HelperEvent::Error {
            category: HelperErrorCategory::Protocol,
            message,
        })?;
    }
    Ok(false)
}

fn start_file_transfer(
    resources: &mut SessionResources,
    events: EventSender,
    transfer_id: u64,
    file_name: String,
    size: u64,
) -> Result<(), String> {
    if resources.file_transfer_senders.len() >= MAX_HELPER_FILE_TRANSFERS {
        return Err("helper file-transfer limit reached".to_owned());
    }
    if resources.file_transfer_senders.contains_key(&transfer_id) {
        return Err("helper file-transfer id is already active".to_owned());
    }
    let (commands, command_receiver) = mpsc::channel(FILE_TRANSFER_COMMAND_QUEUE_CAPACITY);
    resources
        .file_transfer_senders
        .insert(transfer_id, commands);
    let agent = resources.agent.clone();
    resources.file_transfer_tasks.spawn(async move {
        run_file_transfer(
            agent,
            events,
            transfer_id,
            FileTransferMetadata { file_name, size },
            command_receiver,
        )
        .await;
        transfer_id
    });
    Ok(())
}

fn send_file_transfer_command(
    resources: &SessionResources,
    events: &EventSender,
    transfer_id: u64,
    command: FileTransferCommand,
) -> Result<(), String> {
    if let Some(sender) = resources.file_transfer_senders.get(&transfer_id) {
        match sender.try_send(command) {
            Ok(()) => return Ok(()),
            Err(mpsc::error::TrySendError::Full(_)) => {
                return Err("file-transfer command queue is full".to_owned());
            }
            Err(mpsc::error::TrySendError::Closed(_)) => {}
        }
    }
    // Late commands can race a terminal guest response. They belong to this
    // transfer, not the SPICE connection or the next batch.
    report_failed_transfer(events, transfer_id, 0);
    Ok(())
}

async fn run_file_transfer(
    agent: AgentHandle,
    events: EventSender,
    transfer_id: u64,
    metadata: FileTransferMetadata,
    mut commands: mpsc::Receiver<FileTransferCommand>,
) {
    let mut transfer = match agent.start_file_transfer(metadata).await {
        Ok(transfer) => transfer,
        Err(_) => {
            report_failed_transfer(&events, transfer_id, 0);
            return;
        }
    };
    let mut accepted_bytes = 0;
    let _ = publish_file_transfer_state(transfer_id, transfer.state(), accepted_bytes, &events);
    loop {
        tokio::select! {
            state = transfer.changed() => {
                let state = match state {
                    Ok(state) => state,
                    Err(_) => {
                        report_failed_transfer(&events, transfer_id, accepted_bytes);
                        return;
                    }
                };
                accepted_bytes = file_transfer_accepted_bytes(state, accepted_bytes);
                let terminal = is_terminal_file_transfer_state(state);
                let _ = publish_file_transfer_state(transfer_id, state, accepted_bytes, &events);
                if terminal {
                    return;
                }
            }
            command = commands.recv() => match command {
                Some(FileTransferCommand::Data(data)) => {
                    if transfer.send_chunk(&data).await.is_err() {
                        report_failed_transfer(&events, transfer_id, accepted_bytes);
                        return;
                    }
                }
                Some(FileTransferCommand::Finish) => {
                    match transfer.finish_with_state().await {
                        Ok(state) => {
                            accepted_bytes = file_transfer_accepted_bytes(state, accepted_bytes);
                            let _ = publish_file_transfer_state(
                                transfer_id,
                                state,
                                accepted_bytes,
                                &events,
                            );
                        }
                        Err(_) => report_failed_transfer(&events, transfer_id, accepted_bytes),
                    }
                    return;
                }
                Some(FileTransferCommand::Cancel) | None => {
                    if transfer.cancel().await.is_err() {
                        report_failed_transfer(&events, transfer_id, accepted_bytes);
                    } else {
                        let _ = events.send_control(HelperEvent::FileTransferState {
                            transfer_id,
                            state: HelperFileTransferState::Cancelled,
                            accepted_bytes,
                            failure: None,
                        });
                    }
                    return;
                }
            }
        }
    }
}

fn report_failed_transfer(events: &EventSender, transfer_id: u64, accepted_bytes: u64) {
    let _ = events.send_control(HelperEvent::FileTransferState {
        transfer_id,
        state: HelperFileTransferState::Failed,
        accepted_bytes,
        failure: None,
    });
}

fn file_transfer_accepted_bytes(state: FileTransferState, previous: u64) -> u64 {
    match state {
        FileTransferState::Sending { accepted_bytes }
        | FileTransferState::AwaitingCompletion { accepted_bytes } => accepted_bytes,
        _ => previous,
    }
}

fn is_terminal_file_transfer_state(state: FileTransferState) -> bool {
    matches!(
        state,
        FileTransferState::Completed
            | FileTransferState::Cancelled
            | FileTransferState::Failed { .. }
            | FileTransferState::AgentDisconnected
    )
}

fn publish_file_transfer_state(
    transfer_id: u64,
    state: FileTransferState,
    accepted_bytes: u64,
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    let (state, failure) = match state {
        FileTransferState::WaitingForGuest => (HelperFileTransferState::WaitingForGuest, None),
        FileTransferState::Sending { .. } => (HelperFileTransferState::Sending, None),
        FileTransferState::AwaitingCompletion { .. } => {
            (HelperFileTransferState::AwaitingCompletion, None)
        }
        FileTransferState::Completed => (HelperFileTransferState::Completed, None),
        FileTransferState::Cancelled => (HelperFileTransferState::Cancelled, None),
        FileTransferState::Failed { failure } => (
            HelperFileTransferState::Failed,
            Some(helper_file_transfer_failure(failure)),
        ),
        FileTransferState::AgentDisconnected => (HelperFileTransferState::AgentDisconnected, None),
    };
    events.send_control(HelperEvent::FileTransferState {
        transfer_id,
        state,
        accepted_bytes,
        failure,
    })
}

fn helper_file_transfer_failure(
    failure: oxide_spice_protocol::AgentFileTransferFailure,
) -> HelperFileTransferFailure {
    match failure {
        oxide_spice_protocol::AgentFileTransferFailure::RemoteError {
            error_domain,
            error_code,
        } => HelperFileTransferFailure::RemoteError {
            error_domain,
            error_code,
        },
        oxide_spice_protocol::AgentFileTransferFailure::NotEnoughSpace { available_bytes } => {
            HelperFileTransferFailure::NotEnoughSpace { available_bytes }
        }
        oxide_spice_protocol::AgentFileTransferFailure::SessionLocked => {
            HelperFileTransferFailure::SessionLocked
        }
        oxide_spice_protocol::AgentFileTransferFailure::AgentNotConnected => {
            HelperFileTransferFailure::AgentNotConnected
        }
        oxide_spice_protocol::AgentFileTransferFailure::Disabled => {
            HelperFileTransferFailure::Disabled
        }
    }
}

fn start_native_device_discovery(
    resources: &mut SessionResources,
    events: EventSender,
) -> Result<(), String> {
    ensure_integration_task_capacity(resources)?;
    resources.integration_tasks.spawn(async move {
        let result = async {
            let (usb_result, smartcard_result) =
                tokio::join!(discover_usb_devices(), discover_smartcard_readers());
            let (usb_devices, usb_status) = native_inventory(usb_result);
            let (smartcard_readers, smartcard_status) = native_inventory(smartcard_result);
            events
                .send_control(HelperEvent::NativeDevices {
                    usb_devices,
                    usb_status,
                    smartcard_readers,
                    smartcard_status,
                })
                .map_err(|error| error.to_string())
        }
        .await;
        IntegrationCompletion {
            context: "native device discovery".to_owned(),
            result,
        }
    });
    Ok(())
}

fn native_inventory<T>(result: Result<Vec<T>, String>) -> (Vec<T>, HelperNativeBackendStatus) {
    match result {
        Ok(devices) => (devices, HelperNativeBackendStatus::Available),
        Err(reason) => (
            Vec::new(),
            HelperNativeBackendStatus::Unavailable { reason },
        ),
    }
}

#[cfg(feature = "usbredir")]
async fn discover_usb_devices() -> Result<Vec<HelperUsbDeviceIdentity>, String> {
    tokio::task::spawn_blocking(list_usb_devices)
        .await
        .map_err(|_| "USB device discovery panicked".to_owned())?
        .map_err(|error| error.to_string())
        .map(|devices| {
            devices
                .into_iter()
                .map(|device| HelperUsbDeviceIdentity {
                    bus_number: device.bus_number,
                    device_address: device.device_address,
                    vendor_id: device.vendor_id,
                    product_id: device.product_id,
                })
                .collect()
        })
}

#[cfg(not(feature = "usbredir"))]
async fn discover_usb_devices() -> Result<Vec<HelperUsbDeviceIdentity>, String> {
    Ok(Vec::new())
}

#[cfg(feature = "smartcard")]
async fn discover_smartcard_readers() -> Result<Vec<String>, String> {
    tokio::task::spawn_blocking(list_pcsc_readers)
        .await
        .map_err(|_| "PC/SC reader discovery panicked".to_owned())?
        .map_err(|error| error.to_string())
        .map(|readers| {
            readers
                .into_iter()
                .map(|reader| reader.display_name())
                .collect()
        })
}

#[cfg(not(feature = "smartcard"))]
async fn discover_smartcard_readers() -> Result<Vec<String>, String> {
    Ok(Vec::new())
}

fn with_inputs(
    resources: &SessionResources,
    operation: impl FnOnce(&InputsHandle) -> Result<(), String>,
) -> Result<(), String> {
    resources
        .inputs
        .as_ref()
        .ok_or_else(|| "server has no Inputs channel".to_owned())
        .and_then(operation)
}

fn union_helper_rects(a: HelperRect, b: HelperRect) -> Option<HelperRect> {
    let x = a.x.min(b.x);
    let y = a.y.min(b.y);
    let right = a.x.checked_add(a.width)?.max(b.x.checked_add(b.width)?);
    let bottom = a.y.checked_add(a.height)?.max(b.y.checked_add(b.height)?);
    Some(HelperRect {
        x,
        y,
        width: right.checked_sub(x)?,
        height: bottom.checked_sub(y)?,
    })
}

fn spice_rect_from_helper(
    rect: HelperRect,
) -> Result<oxide_spice_protocol::Rect, HelperRuntimeError> {
    let left = i32::try_from(rect.x)
        .map_err(|_| HelperRuntimeError::HostApi("dirty rect x exceeds i32".to_owned()))?;
    let top = i32::try_from(rect.y)
        .map_err(|_| HelperRuntimeError::HostApi("dirty rect y exceeds i32".to_owned()))?;
    let right = rect
        .x
        .checked_add(rect.width)
        .and_then(|v| i32::try_from(v).ok())
        .ok_or_else(|| HelperRuntimeError::HostApi("dirty rect right exceeds i32".to_owned()))?;
    let bottom = rect
        .y
        .checked_add(rect.height)
        .and_then(|v| i32::try_from(v).ok())
        .ok_or_else(|| HelperRuntimeError::HostApi("dirty rect bottom exceeds i32".to_owned()))?;
    Ok(oxide_spice_protocol::Rect {
        top,
        left,
        bottom,
        right,
    })
}

async fn publish_frame(
    frame: oxide_spice_client::FrameEvent,
    events: &EventSender,
) -> Result<(), HelperRuntimeError> {
    if !frame.surface.is_primary() {
        return Ok(());
    }
    let surface_width = frame.surface.width();
    let surface_height = frame.surface.height();
    if events.in_process()
        && let Some(image) = frame.surface.external_video().await
    {
        return Ok(events.send_frame(HelperEvent::NativeFrame {
            image,
            metadata: Box::new(HelperEvent::Frame {
                multimedia_time: frame.multimedia_time,
                connection_generation: frame.connection_generation,
                graphics_epoch: frame.graphics_epoch,
                display_channel_id: frame.display_channel_id,
                surface_id: frame.surface_id,
                surface_width,
                surface_height,
                rect: HelperRect {
                    x: 0,
                    y: 0,
                    width: surface_width,
                    height: surface_height,
                },
                full_refresh: true,
                format: HelperPixelFormat::Rgba8,
                pixels: Vec::new(),
            }),
        })?);
    }
    let pending = events.pending_surface_frame(
        frame.connection_generation,
        frame.graphics_epoch,
        frame.display_channel_id,
        frame.surface_id,
    )?;
    let (full_refresh, target_rect) =
        if frame.full_refresh_required || matches!(pending, Some((_, true))) {
            (
                true,
                HelperRect {
                    x: 0,
                    y: 0,
                    width: surface_width,
                    height: surface_height,
                },
            )
        } else {
            let dirty = helper_rect(frame.dirty)?;
            match pending {
                Some((pending_rect, false)) => {
                    // Coalesce into the bounding dirty region under backpressure,
                    // escalating to a full-surface snapshot only when the union
                    // already covers most of the framebuffer (>= 60%).
                    let surface_area = u64::from(surface_width) * u64::from(surface_height);
                    match union_helper_rects(pending_rect, dirty) {
                        Some(merged)
                            if surface_area > 0
                                && u64::from(merged.width) * u64::from(merged.height) * 5
                                    < surface_area * 3 =>
                        {
                            (false, merged)
                        }
                        _ => (
                            true,
                            HelperRect {
                                x: 0,
                                y: 0,
                                width: surface_width,
                                height: surface_height,
                            },
                        ),
                    }
                }
                _ => (false, dirty),
            }
        };
    let snapshot = if full_refresh {
        frame.surface.snapshot().await?
    } else {
        let region = spice_rect_from_helper(target_rect)?;
        frame.surface.snapshot_region(region).await?
    };
    events.send_frame(HelperEvent::Frame {
        multimedia_time: frame.multimedia_time,
        connection_generation: frame.connection_generation,
        graphics_epoch: frame.graphics_epoch,
        display_channel_id: frame.display_channel_id,
        surface_id: frame.surface_id,
        surface_width,
        surface_height,
        rect: target_rect,
        full_refresh,
        format: HelperPixelFormat::Rgba8,
        pixels: snapshot.pixels,
    })?;
    Ok(())
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct CursorShapeIdentity {
    connection: u64,
    channel: u8,
    epoch: u64,
    shape: u64,
}

#[derive(Default)]
struct CursorShapeCache {
    last: Option<(CursorShapeIdentity, std::sync::Arc<[u8]>)>,
}

impl CursorShapeCache {
    fn encode(&mut self, identity: CursorShapeIdentity, pixels: &std::sync::Arc<[u8]>) -> Vec<u8> {
        if self.last.as_ref().is_some_and(|(previous, data)| {
            *previous == identity && std::sync::Arc::ptr_eq(data, pixels)
        }) {
            return Vec::new();
        }
        // Retain only the last delivered shape. Pointer identity also distinguishes
        // uncached shapes whose server-supplied id may be reused (including zero).
        self.last = Some((identity, pixels.clone()));
        pixels.to_vec()
    }
}

fn publish_cursor(
    cursor: oxide_spice_client::CursorState,
    last_shape: &mut CursorShapeCache,
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    let (width, height, hot_spot_x, hot_spot_y, shape_id, rgba) = match cursor.shape {
        Some(shape) => (
            shape.width,
            shape.height,
            shape.hot_spot_x,
            shape.hot_spot_y,
            Some(shape.unique_id),
            last_shape.encode(
                CursorShapeIdentity {
                    connection: cursor.connection_generation,
                    channel: cursor.channel_id,
                    epoch: cursor.cursor_epoch,
                    shape: shape.unique_id,
                },
                &shape.rgba,
            ),
        ),
        None => {
            last_shape.last = None;
            (0, 0, 0, 0, None, Vec::new())
        }
    };
    events.send_control(HelperEvent::Cursor {
        connection_generation: cursor.connection_generation,
        cursor_epoch: cursor.cursor_epoch,
        channel_id: cursor.channel_id,
        x: i32::from(cursor.position.x),
        y: i32::from(cursor.position.y),
        visible: cursor.visible,
        width,
        height,
        hot_spot_x,
        hot_spot_y,
        shape_id,
        rgba,
    })
}

fn publish_topology(
    topology: oxide_spice_client::DisplayTopology,
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    events.send_control(HelperEvent::Topology {
        connection_generation: topology.connection_generation,
        graphics_epoch: topology.graphics_epoch,
        display_channel_id: topology.display_channel_id,
        maximum_allowed: topology.maximum_allowed,
        monitors: topology
            .monitors
            .iter()
            .map(|monitor| HelperTopologyMonitor {
                id: monitor.monitor_id,
                surface_id: monitor.surface_id,
                width: monitor.width,
                height: monitor.height,
                x: monitor.x,
                y: monitor.y,
                flags: monitor.flags,
            })
            .collect(),
    })
}

fn publish_agent_event(
    event: AgentEvent,
    pending: &mut HashMap<u64, oxide_spice_client::ClipboardRequest>,
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    match event {
        AgentEvent::ClipboardRequested(request) => {
            let event = HelperEvent::ClipboardRequest {
                request_id: request.request_id,
                selection: helper_clipboard_selection(request.selection),
                format: helper_clipboard_format(request.clipboard_type),
            };
            if pending.insert(request.request_id, request).is_some() {
                return Err(HelperIpcError::Io(std::io::Error::other(
                    "duplicate clipboard request id",
                )));
            }
            events.send_control(event)
        }
    }
}

fn publish_agent_state(state: AgentState, events: &EventSender) -> Result<(), HelperIpcError> {
    let (connection_generation, agent_generation, state, reason, features) = match state {
        AgentState::Disconnected {
            connection_generation,
            agent_generation,
            reason,
        } => (
            connection_generation,
            agent_generation,
            HelperAgentStateKind::Disconnected,
            reason,
            None,
        ),
        AgentState::Negotiating {
            connection_generation,
            agent_generation,
        } => (
            connection_generation,
            agent_generation,
            HelperAgentStateKind::Negotiating,
            None,
            None,
        ),
        AgentState::Ready {
            connection_generation,
            agent_generation,
            features,
        } => (
            connection_generation,
            agent_generation,
            HelperAgentStateKind::Ready,
            None,
            Some(helper_agent_features(features)),
        ),
    };
    events.send_control(HelperEvent::AgentState {
        connection_generation,
        agent_generation,
        state,
        reason,
        features,
    })
}

fn helper_agent_features(features: AgentFeatures) -> HelperAgentFeatures {
    HelperAgentFeatures {
        clipboard_by_demand: features.clipboard_by_demand,
        clipboard_selection: features.clipboard_selection,
        clipboard_grab_serial: features.clipboard_grab_serial,
        monitor_config: features.monitor_config,
        sparse_monitors: features.sparse_monitors,
        monitor_positions: features.monitor_positions,
        monitor_physical_size: features.monitor_physical_size,
        file_transfer_disabled: features.file_transfer_disabled,
        file_transfer_detailed_errors: features.file_transfer_detailed_errors,
        audio_volume_sync: features.audio_volume_sync,
        graphics_device_info: features.graphics_device_info,
    }
}

fn publish_agent_audio_volume(
    volume: Option<oxide_spice_client::AgentAudioVolumeState>,
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    match volume {
        Some(volume) => events.send_control(HelperEvent::AgentAudioVolume {
            connection_generation: volume.connection_generation,
            agent_generation: volume.agent_generation,
            is_playback: volume.is_playback,
            muted: volume.muted,
            volumes: volume.volumes.to_vec(),
        }),
        None => events.send_control(HelperEvent::AgentAudioVolumeReset),
    }
}

fn publish_agent_graphics_devices(
    devices: Option<oxide_spice_client::AgentGraphicsDeviceState>,
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    match devices {
        Some(devices) => events.send_control(HelperEvent::AgentGraphicsDevices {
            connection_generation: devices.connection_generation,
            agent_generation: devices.agent_generation,
            displays: devices
                .displays
                .iter()
                .map(|display| HelperGraphicsDevice {
                    channel_id: display.channel_id,
                    monitor_id: display.monitor_id,
                    device_display_id: display.device_display_id,
                    device_address: display.device_address.clone(),
                })
                .collect(),
        }),
        None => events.send_control(HelperEvent::AgentGraphicsDevicesReset),
    }
}

fn publish_clipboard_offers(
    offers: [Option<oxide_spice_client::ClipboardOffer>; 3],
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    for (index, offer) in offers.into_iter().enumerate() {
        let selection = match index {
            0 => HelperClipboardSelection::Clipboard,
            1 => HelperClipboardSelection::Primary,
            2 => HelperClipboardSelection::Secondary,
            _ => unreachable!("clipboard selection array has three entries"),
        };
        let (revision, formats) = offer.map_or((0, Vec::new()), |offer| {
            (
                offer.revision,
                offer
                    .types
                    .iter()
                    .filter_map(|value| AgentClipboardType::try_from(*value).ok())
                    .filter(|value| *value != AgentClipboardType::None)
                    .map(helper_clipboard_format)
                    .collect(),
            )
        });
        events.send_control(HelperEvent::ClipboardOffer {
            selection,
            revision,
            formats,
        })?;
    }
    Ok(())
}

fn start_audio_state_watchers(resources: &mut SessionResources, events: EventSender) {
    for channel in resources.session.playback_channels() {
        let watcher = channel.clone();
        let events = events.clone();
        resources
            .background_tasks
            .spawn(watch_playback_channel(watcher, events));
    }
    for channel in resources.record_channels.values() {
        let watcher = channel.state_events();
        let events = events.clone();
        resources
            .background_tasks
            .spawn(watch_record_channel(watcher, events));
    }
}

async fn watch_playback_channel(
    mut state_channel: oxide_spice_client::PlaybackChannel,
    events: EventSender,
) {
    let mut settings_channel = state_channel.clone();
    let channel_id = state_channel.channel_id();
    let mut last_state = state_channel.state();
    if publish_playback_state(channel_id, last_state, &events).is_err() {
        return;
    }
    let mut last_settings = settings_channel.audio_settings();
    if publish_playback_settings(channel_id, &last_settings, &events).is_err() {
        return;
    }
    let mut state_open = true;
    let mut settings_open = true;
    while state_open || settings_open {
        tokio::select! {
            state = state_channel.changed(), if state_open => match state {
                Ok(current) => {
                    if current != last_state {
                        last_state = current;
                        if publish_playback_state(channel_id, current, &events).is_err() {
                            return;
                        }
                    }
                }
                Err(_) => state_open = false,
            },
            settings = settings_channel.audio_settings_changed(), if settings_open => match settings {
                Ok(current) => {
                    if current != last_settings {
                        last_settings = current;
                        if publish_playback_settings(channel_id, &last_settings, &events).is_err() {
                            return;
                        }
                    }
                }
                Err(_) => settings_open = false,
            },
        }
    }
}

async fn watch_record_channel(
    mut state_channel: oxide_spice_client::RecordStateEvents,
    events: EventSender,
) {
    let mut settings_channel = state_channel.clone();
    let channel_id = state_channel.channel_id();
    let mut last_state = state_channel.state();
    if publish_record_state(channel_id, last_state, &events).is_err() {
        return;
    }
    let mut last_settings = settings_channel.audio_settings();
    if publish_record_settings(channel_id, &last_settings, &events).is_err() {
        return;
    }
    let mut state_open = true;
    let mut settings_open = true;
    while state_open || settings_open {
        tokio::select! {
            state = state_channel.changed(), if state_open => match state {
                Ok(current) => {
                    if current != last_state {
                        last_state = current;
                        if publish_record_state(channel_id, current, &events).is_err() {
                            return;
                        }
                    }
                }
                Err(_) => state_open = false,
            },
            settings = settings_channel.audio_settings_changed(), if settings_open => match settings {
                Ok(current) => {
                    if current != last_settings {
                        last_settings = current;
                        if publish_record_settings(channel_id, &last_settings, &events).is_err() {
                            return;
                        }
                    }
                }
                Err(_) => settings_open = false,
            },
        }
    }
}

fn publish_playback_state(
    channel_id: u8,
    current: PlaybackState,
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    let (
        connection_generation,
        stream_generation,
        state,
        mode_timestamp_ms,
        start_timestamp_ms,
        format,
    ) = match current {
        PlaybackState::AwaitingMode {
            connection_generation,
            ..
        } => (
            connection_generation,
            None,
            HelperPlaybackStateKind::AwaitingMode,
            None,
            None,
            None,
        ),
        PlaybackState::Stopped {
            connection_generation,
            stream_generation,
            mode_timestamp_ms,
            ..
        } => (
            connection_generation,
            Some(stream_generation),
            HelperPlaybackStateKind::Stopped,
            Some(mode_timestamp_ms),
            None,
            None,
        ),
        PlaybackState::Started {
            connection_generation,
            stream_generation,
            mode_timestamp_ms,
            start_timestamp_ms,
            format,
            ..
        } => (
            connection_generation,
            Some(stream_generation),
            HelperPlaybackStateKind::Started,
            Some(mode_timestamp_ms),
            Some(start_timestamp_ms),
            Some(format),
        ),
        PlaybackState::Closed {
            connection_generation,
            stream_generation,
            ..
        } => (
            connection_generation,
            Some(stream_generation),
            HelperPlaybackStateKind::Closed,
            None,
            None,
            None,
        ),
    };
    events.send_control(HelperEvent::PlaybackState {
        connection_generation,
        channel_id,
        stream_generation,
        state,
        mode_timestamp_ms,
        start_timestamp_ms,
        channels: format.map(|format| format.channels),
        sample_rate_hz: format.map(|format| format.sample_rate_hz),
    })
}

fn publish_playback_settings(
    channel_id: u8,
    settings: &PlaybackAudioSettings,
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    events.send_control(HelperEvent::PlaybackSettings {
        channel_id,
        volumes: settings.volume.to_vec(),
        muted: settings.muted,
        latency_ms: settings.latency_ms,
    })
}

fn publish_record_state(
    channel_id: u8,
    current: RecordState,
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    let (connection_generation, stream_generation, state, start_timestamp_ms, mode, format) =
        match current {
            RecordState::Stopped {
                connection_generation,
                stream_generation,
                ..
            } => (
                connection_generation,
                stream_generation,
                HelperRecordStateKind::Stopped,
                None,
                None,
                None,
            ),
            RecordState::StartRequested {
                connection_generation,
                stream_generation,
                mode,
                format,
                ..
            } => (
                connection_generation,
                stream_generation,
                HelperRecordStateKind::StartRequested,
                None,
                Some(helper_audio_data_mode(mode)),
                Some(format),
            ),
            RecordState::Recording {
                connection_generation,
                stream_generation,
                start_timestamp_ms,
                mode,
                format,
                ..
            } => (
                connection_generation,
                stream_generation,
                HelperRecordStateKind::Recording,
                Some(start_timestamp_ms),
                Some(helper_audio_data_mode(mode)),
                Some(format),
            ),
            RecordState::Closed {
                connection_generation,
                stream_generation,
                ..
            } => (
                connection_generation,
                stream_generation,
                HelperRecordStateKind::Closed,
                None,
                None,
                None,
            ),
        };
    events.send_control(HelperEvent::RecordState {
        connection_generation,
        channel_id,
        stream_generation,
        state,
        start_timestamp_ms,
        mode,
        channels: format.map(|format| format.channels),
        sample_rate_hz: format.map(|format| format.sample_rate_hz),
    })
}

fn publish_record_settings(
    channel_id: u8,
    settings: &RecordAudioSettings,
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    events.send_control(HelperEvent::RecordSettings {
        channel_id,
        volumes: settings.volume.to_vec(),
        muted: settings.muted,
    })
}

fn helper_audio_data_mode(mode: oxide_spice_protocol::AudioDataMode) -> HelperAudioDataMode {
    match mode {
        oxide_spice_protocol::AudioDataMode::Raw => HelperAudioDataMode::Raw,
        oxide_spice_protocol::AudioDataMode::Celt051 => HelperAudioDataMode::Celt051,
        oxide_spice_protocol::AudioDataMode::Opus => HelperAudioDataMode::Opus,
    }
}

async fn next_cursor(
    cursor: &mut Option<CursorEvents>,
) -> Option<Result<oxide_spice_client::CursorState, ClientError>> {
    match cursor {
        Some(cursor) => Some(cursor.next().await),
        None => std::future::pending().await,
    }
}

async fn next_mouse_mode(
    inputs: &mut Option<InputsHandle>,
) -> Option<Result<oxide_spice_client::MouseMode, InputSendError>> {
    match inputs {
        Some(inputs) => Some(inputs.mouse_mode_changed().await),
        None => std::future::pending().await,
    }
}

async fn next_keyboard_modifiers(
    inputs: &mut Option<InputsHandle>,
) -> Option<Result<KeyboardModifiers, InputSendError>> {
    match inputs {
        Some(inputs) => Some(inputs.modifiers_state_changed().await),
        None => std::future::pending().await,
    }
}

fn publish_mouse_mode(
    mode: oxide_spice_client::MouseMode,
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    let mode = match mode {
        oxide_spice_client::MouseMode::Server => HelperMouseMode::Server,
        oxide_spice_client::MouseMode::Client => HelperMouseMode::Client,
    };
    events.send_control(HelperEvent::MouseMode { mode })
}

fn publish_keyboard_modifiers(
    modifiers: KeyboardModifiers,
    events: &EventSender,
) -> Result<(), HelperIpcError> {
    events.send_control(HelperEvent::KeyboardModifiers {
        bits: modifiers.bits(),
    })
}

async fn next_agent_event(
    events: &mut Option<AgentEvents>,
) -> Option<Result<AgentEvent, AgentSendError>> {
    match events {
        Some(events) => Some(events.next().await),
        None => std::future::pending().await,
    }
}

async fn next_playback(
    playback: &mut Option<PlaybackPackets>,
) -> Option<Result<oxide_spice_client::PlaybackPcmPacket<Vec<u8>>, ClientError>> {
    match playback {
        Some(playback) => Some(playback.next_owned().await),
        None => std::future::pending().await,
    }
}

fn helper_rect(rect: Rect) -> Result<HelperRect, HelperRuntimeError> {
    let x = u32::try_from(rect.left)
        .map_err(|_| HelperRuntimeError::Configuration("negative frame rectangle".to_owned()))?;
    let y = u32::try_from(rect.top)
        .map_err(|_| HelperRuntimeError::Configuration("negative frame rectangle".to_owned()))?;
    let width = u32::try_from(rect.right - rect.left)
        .map_err(|_| HelperRuntimeError::Configuration("invalid frame rectangle".to_owned()))?;
    let height = u32::try_from(rect.bottom - rect.top)
        .map_err(|_| HelperRuntimeError::Configuration("invalid frame rectangle".to_owned()))?;
    Ok(HelperRect {
        x,
        y,
        width,
        height,
    })
}

fn mouse_buttons(bits: u16) -> Result<MouseButtons, &'static str> {
    MouseButtons::from_bits(bits).ok_or("invalid mouse button bits")
}

fn mouse_button(button: HelperMouseButton) -> MouseButton {
    match button {
        HelperMouseButton::Left => MouseButton::Left,
        HelperMouseButton::Middle => MouseButton::Middle,
        HelperMouseButton::Right => MouseButton::Right,
        HelperMouseButton::WheelUp => MouseButton::WheelUp,
        HelperMouseButton::WheelDown => MouseButton::WheelDown,
        HelperMouseButton::Side => MouseButton::Side,
        HelperMouseButton::Extra => MouseButton::Extra,
    }
}

fn clipboard_selection(selection: HelperClipboardSelection) -> AgentClipboardSelection {
    match selection {
        HelperClipboardSelection::Clipboard => AgentClipboardSelection::Clipboard,
        HelperClipboardSelection::Primary => AgentClipboardSelection::Primary,
        HelperClipboardSelection::Secondary => AgentClipboardSelection::Secondary,
    }
}

fn helper_clipboard_selection(selection: AgentClipboardSelection) -> HelperClipboardSelection {
    match selection {
        AgentClipboardSelection::Clipboard => HelperClipboardSelection::Clipboard,
        AgentClipboardSelection::Primary => HelperClipboardSelection::Primary,
        AgentClipboardSelection::Secondary => HelperClipboardSelection::Secondary,
    }
}

fn clipboard_type(format: HelperClipboardFormat) -> AgentClipboardType {
    match format {
        HelperClipboardFormat::Utf8Text => AgentClipboardType::Utf8Text,
        HelperClipboardFormat::ImagePng => AgentClipboardType::ImagePng,
        HelperClipboardFormat::ImageBmp => AgentClipboardType::ImageBmp,
        HelperClipboardFormat::ImageTiff => AgentClipboardType::ImageTiff,
        HelperClipboardFormat::ImageJpeg => AgentClipboardType::ImageJpeg,
        HelperClipboardFormat::FileList => AgentClipboardType::FileList,
    }
}

fn helper_clipboard_format(format: AgentClipboardType) -> HelperClipboardFormat {
    match format {
        AgentClipboardType::Utf8Text => HelperClipboardFormat::Utf8Text,
        AgentClipboardType::ImagePng => HelperClipboardFormat::ImagePng,
        AgentClipboardType::ImageBmp => HelperClipboardFormat::ImageBmp,
        AgentClipboardType::ImageTiff => HelperClipboardFormat::ImageTiff,
        AgentClipboardType::ImageJpeg => HelperClipboardFormat::ImageJpeg,
        AgentClipboardType::FileList => HelperClipboardFormat::FileList,
        AgentClipboardType::None => unreachable!("None is not a transferable clipboard format"),
    }
}

fn guest_monitor(monitor: HelperMonitor) -> GuestMonitor {
    GuestMonitor {
        width: monitor.width,
        height: monitor.height,
        depth: monitor.depth,
        x: monitor.x,
        y: monitor.y,
        width_mm: monitor.width_mm,
        height_mm: monitor.height_mm,
    }
}

fn send_client_error(events: &EventSender, error: &ClientError) -> Result<(), HelperIpcError> {
    events.send_control(HelperEvent::Error {
        category: helper_error_category(error.category()),
        message: error.to_string(),
    })
}

fn send_runtime_error(
    events: &EventSender,
    error: &HelperRuntimeError,
) -> Result<(), HelperIpcError> {
    let category = match error {
        HelperRuntimeError::Client(error) => helper_error_category(error.category()),
        HelperRuntimeError::Configuration(_) => HelperErrorCategory::Configuration,
        HelperRuntimeError::Ipc(_) | HelperRuntimeError::HostApi(_) => {
            HelperErrorCategory::Internal
        }
    };
    events.send_control(HelperEvent::Error {
        category,
        message: error.to_string(),
    })
}

fn send_action_error(events: &EventSender, message: &str) -> Result<bool, HelperRuntimeError> {
    events.send_control(HelperEvent::Error {
        category: HelperErrorCategory::Protocol,
        message: message.to_owned(),
    })?;
    Ok(false)
}

fn helper_error_category(category: ErrorCategory) -> HelperErrorCategory {
    match category {
        ErrorCategory::Configuration => HelperErrorCategory::Configuration,
        ErrorCategory::Network => HelperErrorCategory::Network,
        ErrorCategory::Tls => HelperErrorCategory::Tls,
        ErrorCategory::Authentication => HelperErrorCategory::Authentication,
        ErrorCategory::Negotiation => HelperErrorCategory::Negotiation,
        ErrorCategory::Protocol => HelperErrorCategory::Protocol,
        ErrorCategory::Unsupported => HelperErrorCategory::Unsupported,
        ErrorCategory::ResourceLimit => HelperErrorCategory::ResourceLimit,
        ErrorCategory::RemoteDisconnect => HelperErrorCategory::RemoteDisconnect,
        ErrorCategory::Cancelled => HelperErrorCategory::Cancelled,
        ErrorCategory::Internal => HelperErrorCategory::Internal,
    }
}

fn input_error(error: InputSendError) -> String {
    error.to_string()
}

fn agent_error(error: AgentSendError) -> String {
    error.to_string()
}

#[cfg(test)]
mod subscription_tests {
    use super::*;
    use oxide_spice_helper_protocol::read_request;

    #[test]
    fn connect_links_only_requested_channel_families() {
        for (fields, expected) in [
            ("", [false; 4]),
            (r#","subscriptions":{}"#, [false; 4]),
            (
                r#","subscriptions":{"playback":true}"#,
                [true, false, false, false],
            ),
            (
                r#","subscriptions":{"record":true}"#,
                [false, true, false, false],
            ),
            (
                r#","subscriptions":{"usbredir":true}"#,
                [false, false, true, false],
            ),
            (
                r#","subscriptions":{"smartcard":true}"#,
                [false, false, false, true],
            ),
            (
                r#","subscriptions":{"playback":false,"record":true,"usbredir":true,"smartcard":false}"#,
                [false, true, true, false],
            ),
        ] {
            let request = format!(
                r#"{{"type":"connect","options":{{"endpoint":{{"type":"tcp","host":"localhost","port":5900}},"ticket":""{fields}}}}}"#
            );
            let Some(HelperRequest::Connect { options }) =
                read_request(&mut std::io::Cursor::new(format!("{request}\n"))).unwrap()
            else {
                panic!("expected Connect")
            };
            let result = build_connect_options(options);
            if expected[3] && !cfg!(feature = "smartcard") {
                assert!(
                    matches!(result, Err(HelperRuntimeError::Configuration(_))),
                    "{fields}"
                );
            } else {
                let actual = result.unwrap().subscriptions;
                assert_eq!(
                    [
                        actual.playback,
                        actual.record,
                        actual.usbredir,
                        actual.smartcard
                    ],
                    expected,
                    "{fields}"
                );
            }
        }
    }
}

#[cfg(test)]
mod native_inventory_tests {
    use super::*;

    #[test]
    fn session_failure_preserves_protocol_cause_over_closed_agent_receiver() {
        let result = session_result(
            Err(HelperRuntimeError::HostApi(
                "Agent channel is closed".to_owned(),
            )),
            Err(HelperRuntimeError::Client(
                ClientError::UnsupportedMessage {
                    channel: "main",
                    message_type: 999,
                },
            )),
        );
        assert_eq!(
            result.unwrap_err().to_string(),
            "SPICE client failed: unsupported stateful SPICE message 999 on main"
        );
        let result = session_result(
            Err(HelperRuntimeError::Configuration(
                "invalid action".to_owned(),
            )),
            Ok(()),
        );
        assert_eq!(
            result.unwrap_err().to_string(),
            "helper configuration is invalid: invalid action"
        );
    }

    #[test]
    fn cursor_payload_is_reused_only_within_the_same_identity() {
        let mut cache = CursorShapeCache::default();
        let red: std::sync::Arc<[u8]> = [255, 0, 0, 255].into();
        let blue: std::sync::Arc<[u8]> = [0, 0, 255, 255].into();
        let first = CursorShapeIdentity {
            connection: 1,
            channel: 0,
            epoch: 1,
            shape: 0,
        };
        for identity in [
            first,
            CursorShapeIdentity {
                channel: 1,
                ..first
            },
            CursorShapeIdentity {
                connection: 2,
                channel: 1,
                ..first
            },
            CursorShapeIdentity {
                connection: 2,
                channel: 1,
                epoch: 2,
                ..first
            },
            first,
        ] {
            assert_eq!(cache.encode(identity, &red), [255, 0, 0, 255]);
            assert_eq!(cache.encode(identity, &red), Vec::<u8>::new());
        }
        assert_eq!(cache.encode(first, &blue), [0, 0, 255, 255]);
    }

    #[test]
    fn unavailable_service_keeps_a_typed_reason() {
        let (devices, status) = native_inventory::<u8>(Err("service unavailable".to_owned()));
        assert!(devices.is_empty());
        assert_eq!(
            status,
            HelperNativeBackendStatus::Unavailable {
                reason: "service unavailable".to_owned(),
            }
        );
    }

    #[cfg(feature = "tls-ring")]
    #[test]
    fn tls_ciphers_enforces_exact_suites_and_rejects_unsupported_policies() {
        use oxide_spice_client::tls::SupportedCipherSuite;
        use oxide_spice_client::tls::crypto::ring::{self, cipher_suite};

        let default_tls13: Vec<_> = ring::default_provider()
            .cipher_suites
            .into_iter()
            .filter(|suite| matches!(suite, SupportedCipherSuite::Tls13(_)))
            .collect();
        let mut expected = default_tls13.clone();
        expected.push(cipher_suite::TLS_ECDHE_RSA_WITH_AES_128_GCM_SHA256);

        for spec in [
            "ECDHE-RSA-AES128-GCM-SHA256",
            "ECDHE-RSA-AES128-GCM-SHA256:TLS_AES_128_GCM_SHA256",
        ] {
            let provider = resolve_tls_provider(Some(spec))
                .expect("TLS 1.2 cipher list should preserve provider's default TLS 1.3 suites");
            assert_eq!(provider.cipher_suites, expected, "{spec}");
        }

        for unsupported in [
            "TLS_AES_128_GCM_SHA256",
            "DEFAULT",
            "HIGH:!aNULL",
            "DES-CBC3-SHA",
            "",
        ] {
            assert!(
                matches!(
                    resolve_tls_provider(Some(unsupported)),
                    Err(HelperRuntimeError::Configuration(_))
                ),
                "unsupported or non-TLS1.2 policy `{unsupported}` must fail loudly"
            );
        }
    }
}
