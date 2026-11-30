//! Native usbredirhost and libusb backend for one raw SPICE USB redirection stream.

use std::collections::VecDeque;
use std::io;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, mpsc as std_mpsc};
use std::time::Duration;

use crate::event_writer::EventSender;
use oxide_spice_client::{UsbRedirChannel, UsbRedirSendError};
use oxide_spice_helper_protocol::{HelperErrorCategory, HelperEvent, UsbFilter};
use tokio::sync::{Notify, mpsc, watch};
use usbredirhost::rusb::{Context, Hotplug, HotplugBuilder, UsbContext};
use usbredirhost::{Device, DeviceHandler, LogLevel};

#[derive(Clone)]
pub(crate) struct Slot {
    state: watch::Sender<Option<(UsbDeviceIdentity, Option<UsbFilter>)>>,
    events: Option<EventSender>,
}
impl Slot {
    pub fn new(
        device: UsbDeviceIdentity,
        filter: Option<UsbFilter>,
        events: Option<EventSender>,
    ) -> Self {
        Self {
            state: watch::Sender::new(Some((device, filter))),
            events,
        }
    }
    pub fn device(&self) -> Option<UsbDeviceIdentity> {
        self.state.borrow().as_ref().map(|(d, _)| *d)
    }
    pub fn attach(&self, d: UsbDeviceIdentity, f: Option<UsbFilter>) -> bool {
        self.state.send_if_modified(|s| {
            if s.is_some() {
                false
            } else {
                *s = Some((d, f));
                true
            }
        })
    }
    pub fn remove(&self, d: UsbDeviceIdentity) {
        self.state.send_if_modified(|s| {
            if s.as_ref().is_some_and(|(selected, _)| *selected == d) {
                *s = None;
                true
            } else {
                false
            }
        });
    }
    fn failed(
        &self,
        id: UsbDeviceIdentity,
        e: UsbRedirectionError,
    ) -> Result<(), UsbRedirectionError> {
        self.remove(id);
        let Some(tx) = &self.events else {
            return Err(e);
        };
        tx.send_control(HelperEvent::Error {
            category: HelperErrorCategory::Internal,
            message: format!("USB device {}:{}: {e}", id.bus_number, id.device_address),
        })
        .map_err(|_| UsbRedirectionError::WorkerTerminated)
    }
}

#[cfg(target_os = "linux")]
mod acl;
const NATIVE_QUEUE_CAPACITY: usize = 16;
const LIBUSB_ACTIVE_EVENT_TIMEOUT: Duration = Duration::from_millis(20);
const HOTPLUG_POLL_TIMEOUT: Duration = Duration::from_millis(250);

struct HotplugSignal {
    notify: Arc<Notify>,
}

impl<T: UsbContext> Hotplug<T> for HotplugSignal {
    fn device_arrived(&mut self, _device: usbredirhost::rusb::Device<T>) {
        self.notify.notify_one();
    }

    fn device_left(&mut self, _device: usbredirhost::rusb::Device<T>) {
        self.notify.notify_one();
    }
}

/// Event-driven USB hotplug watcher backed by libusb hotplug callbacks.
///
/// Dropping this handle signals the dedicated libusb event thread to exit
/// without blocking the Tokio runtime.
pub(crate) struct UsbHotplugWatcher {
    stop: Arc<AtomicBool>,
}

impl UsbHotplugWatcher {
    pub(crate) fn start(notify: Arc<Notify>) -> Option<Self> {
        if !usbredirhost::rusb::has_hotplug() {
            return None;
        }
        let context = usb_context().ok()?;
        let registration: usbredirhost::rusb::Registration<Context> = HotplugBuilder::new()
            .register(context.clone(), Box::new(HotplugSignal { notify }))
            .ok()?;
        let stop = Arc::new(AtomicBool::new(false));
        let worker_stop = stop.clone();
        std::thread::Builder::new()
            .name("oxide-spice-usb-hotplug".to_owned())
            .spawn(move || {
                let _registration = registration;
                while !worker_stop.load(Ordering::Acquire) {
                    if context.handle_events(Some(HOTPLUG_POLL_TIMEOUT)).is_err() {
                        break;
                    }
                }
            })
            .ok()?;
        Some(Self { stop })
    }
}

impl Drop for UsbHotplugWatcher {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Release);
    }
}

/// Stable physical identity for selecting one libusb device.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct UsbDeviceIdentity {
    pub bus_number: u8,
    pub device_address: u8,
    pub vendor_id: u16,
    pub product_id: u16,
}

/// Failures from device discovery, native usbredir processing, or SPICE transport ownership.
#[derive(Debug, thiserror::Error)]
pub enum UsbRedirectionError {
    #[error("libusb failed: {0}")]
    LibUsb(#[from] usbredirhost::rusb::Error),
    #[cfg(target_os = "linux")]
    #[error("USB device authorization failed: {0}")]
    Authorization(#[from] std::io::Error),
    #[error("selected USB device is no longer present")]
    DeviceNotFound,
    #[error("usbredirhost failed: {0}")]
    UsbRedirHost(#[from] usbredirhost::Error),
    #[error("SPICE usbredir transport failed: {0}")]
    Transport(#[from] UsbRedirSendError),
    #[error("native USB worker terminated unexpectedly")]
    WorkerTerminated,
    #[error("native USB worker panicked")]
    WorkerPanicked,
}

/// Lists currently visible USB devices without opening or claiming them.
pub fn list_usb_devices() -> Result<Vec<UsbDeviceIdentity>, UsbRedirectionError> {
    Ok(inventory(None)?.into_iter().map(|(d, _)| d).collect())
}

pub(crate) fn inventory(
    filter: Option<&oxide_spice_helper_protocol::UsbFilter>,
) -> Result<Vec<(UsbDeviceIdentity, bool)>, UsbRedirectionError> {
    let context = usb_context()?;
    let devices = context.devices()?;
    let mut identities = Vec::with_capacity(devices.len());
    for device in devices.iter() {
        let descriptor = device.device_descriptor()?;
        let eligible = filter.is_some_and(|f| allowed(&device, &descriptor, f));
        identities.push((
            UsbDeviceIdentity {
                bus_number: device.bus_number(),
                device_address: device.address(),
                vendor_id: descriptor.vendor_id(),
                product_id: descriptor.product_id(),
            },
            eligible,
        ));
    }
    Ok(identities)
}

fn usb_context() -> Result<Context, UsbRedirectionError> {
    #[cfg(windows)]
    if std::env::var_os("OXIDE_SPICE_USB_BACKEND").as_deref() == Some(std::ffi::OsStr::new("usbdk"))
    {
        return Ok(Context::with_options(&[
            usbredirhost::rusb::UsbOption::use_usbdk(),
        ])?);
    }
    Ok(Context::new()?)
}

/// Runs one physical USB device until the SPICE channel closes or native processing fails.
pub async fn run_usb_redirection(
    channel: UsbRedirChannel,
    identity: UsbDeviceIdentity,
) -> Result<(), UsbRedirectionError> {
    run_slot(channel, Slot::new(identity, None, None)).await
}

fn allowed(
    device: &usbredirhost::rusb::Device<Context>,
    d: &usbredirhost::rusb::DeviceDescriptor,
    filter: &oxide_spice_helper_protocol::UsbFilter,
) -> bool {
    let usbredirhost::rusb::Version(major, minor, sub) = d.device_version();
    let version = (u16::from(major / 10) << 12)
        | (u16::from(major % 10) << 8)
        | (u16::from(minor) << 4)
        | u16::from(sub);
    let matches = |class| filter.allows(class, d.vendor_id(), d.product_id(), version);
    if d.class_code() != 0 && !matches(d.class_code()) {
        return false;
    }
    let mut seen = false;
    for i in 0..d.num_configurations() {
        let Ok(c) = device.config_descriptor(i) else {
            return false;
        };
        for intf in c.interfaces() {
            for alt in intf.descriptors() {
                seen = true;
                if !matches(alt.class_code()) {
                    return false;
                }
            }
        }
    }
    seen
}

pub(crate) async fn run_slot(
    mut channel: UsbRedirChannel,
    slot: Slot,
) -> Result<(), UsbRedirectionError> {
    let (native_output, mut outgoing_bytes) = mpsc::channel(NATIVE_QUEUE_CAPACITY);
    let mut transport_generation = 0_u64;
    let mut slot_state = slot.state.subscribe();
    let (mut worker_commands, mut worker) =
        spawn_native_worker(slot.clone(), transport_generation, native_output.clone());

    let result = loop {
        tokio::select! {
            worker_result = &mut worker => {
                break match worker_result {
                    Ok(result) => result,
                    Err(_) => Err(UsbRedirectionError::WorkerPanicked),
                };
            }
            changed = slot_state.changed() => {
                if changed.is_err() {
                    break Ok(());
                }
                let _ = slot_state.borrow_and_update();
                if worker_commands.send(WorkerCommand::StateChanged).is_err() {
                    break Err(UsbRedirectionError::WorkerTerminated);
                }
            }
            incoming = channel.next() => {
                match incoming {
                    Ok(inbound) => {
                        if inbound.transport_generation != transport_generation {
                            stop_native_worker(&worker_commands, &mut worker).await?;
                            transport_generation = inbound.transport_generation;
                            (worker_commands, worker) = spawn_native_worker(
                                slot.clone(),
                                transport_generation,
                                native_output.clone(),
                            );
                        }
                        if worker_commands
                            .send(WorkerCommand::PeerBytes(inbound.bytes))
                            .is_err()
                        {
                            break Err(UsbRedirectionError::WorkerTerminated);
                        }
                    }
                    Err(UsbRedirSendError::Closed) => break Ok(()),
                    Err(error) => break Err(error.into()),
                }
            }
            outgoing = outgoing_bytes.recv() => {
                let Some((output_generation, bytes)) = outgoing else {
                    break Err(UsbRedirectionError::WorkerTerminated);
                };
                if output_generation != transport_generation {
                    continue;
                }
                if let Err(error) = channel.write(&bytes).await {
                    break Err(error.into());
                }
            }
        }
    };

    let _ = worker_commands.send(WorkerCommand::Stop);
    if !worker.is_finished() {
        match worker.await {
            Ok(Ok(())) => {}
            Ok(Err(error)) if result.is_ok() => return Err(error),
            Err(_) if result.is_ok() => return Err(UsbRedirectionError::WorkerPanicked),
            _ => {}
        }
    }
    result
}

fn spawn_native_worker(
    slot: Slot,
    transport_generation: u64,
    native_output: mpsc::Sender<(u64, Vec<u8>)>,
) -> (
    std_mpsc::Sender<WorkerCommand>,
    tokio::task::JoinHandle<Result<(), UsbRedirectionError>>,
) {
    let (worker_commands, commands) = std_mpsc::channel();
    let worker = tokio::task::spawn_blocking(move || {
        run_native_worker(slot, transport_generation, commands, native_output)
    });
    (worker_commands, worker)
}

async fn stop_native_worker(
    worker_commands: &std_mpsc::Sender<WorkerCommand>,
    worker: &mut tokio::task::JoinHandle<Result<(), UsbRedirectionError>>,
) -> Result<(), UsbRedirectionError> {
    let _ = worker_commands.send(WorkerCommand::Stop);
    match worker.await {
        Ok(result) => result,
        Err(_) => Err(UsbRedirectionError::WorkerPanicked),
    }
}

enum WorkerCommand {
    PeerBytes(Arc<[u8]>),
    StateChanged,
    Stop,
}

#[derive(Debug)]
struct NativeHandler {
    peer_bytes: Mutex<VecDeque<u8>>,
    transport_generation: u64,
    outgoing: mpsc::Sender<(u64, Vec<u8>)>,
}

impl NativeHandler {
    fn new(transport_generation: u64, outgoing: mpsc::Sender<(u64, Vec<u8>)>) -> Self {
        Self {
            peer_bytes: Mutex::new(VecDeque::new()),
            transport_generation,
            outgoing,
        }
    }

    fn append_peer_bytes(&self, bytes: &[u8]) {
        self.peer_bytes
            .lock()
            .expect("usbredir peer byte lock")
            .extend(bytes);
    }
}

impl DeviceHandler for NativeHandler {
    fn log(&mut self, _level: LogLevel, _message: &str) {}

    fn read(&mut self, buffer: &mut [u8]) -> io::Result<usize> {
        let mut peer_bytes = self.peer_bytes.lock().expect("usbredir peer byte lock");
        if peer_bytes.is_empty() {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        let read_bytes = buffer.len().min(peer_bytes.len());
        for destination in &mut buffer[..read_bytes] {
            *destination = peer_bytes
                .pop_front()
                .expect("usbredir peer byte count checked");
        }
        Ok(read_bytes)
    }

    fn write(&mut self, buffer: &[u8]) -> io::Result<usize> {
        self.outgoing
            .blocking_send((self.transport_generation, buffer.to_vec()))
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?;
        Ok(buffer.len())
    }

    fn flush_writes(&mut self) {}
}

fn open_selected(
    context: &Context,
    identity: UsbDeviceIdentity,
    filter: Option<&UsbFilter>,
) -> Result<usbredirhost::rusb::DeviceHandle<Context>, UsbRedirectionError> {
    let devices = context.devices()?;
    let device = devices
        .iter()
        .find(|device| {
            device.bus_number() == identity.bus_number
                && device.address() == identity.device_address
                && device.device_descriptor().is_ok_and(|descriptor| {
                    descriptor.vendor_id() == identity.vendor_id
                        && descriptor.product_id() == identity.product_id
                        && filter.is_none_or(|f| allowed(device, &descriptor, f))
                })
        })
        .ok_or(UsbRedirectionError::DeviceNotFound)?;
    #[cfg(target_os = "linux")]
    let handle = match device.open() {
        Err(usbredirhost::rusb::Error::Access) if filter.is_none() => {
            let lease = tokio::runtime::Handle::current().block_on(acl::authorize(identity))?;
            let handle = device.open()?;
            drop(lease);
            handle
        }
        result => result?,
    };
    #[cfg(not(target_os = "linux"))]
    let handle = device.open()?;
    Ok(handle)
}
fn run_native_worker(
    slot: Slot,
    transport_generation: u64,
    commands: std_mpsc::Receiver<WorkerCommand>,
    native_output: mpsc::Sender<(u64, Vec<u8>)>,
) -> Result<(), UsbRedirectionError> {
    let context = usb_context()?;
    let mut state = slot.state.subscribe();
    state.mark_changed();
    let mut attached = None;
    let handler = NativeHandler::new(transport_generation, native_output);
    let native_device = Device::new(&context, None, handler, 0)?;

    loop {
        if state.has_changed().unwrap_or(false) {
            let desired = state.borrow_and_update().clone();
            if attached.take().is_some() {
                native_device.set_device(None)?;
            }
            if let Some((d, f)) = desired {
                match open_selected(&context, d, f.as_ref()) {
                    Ok(h) if slot.device() == Some(d) => match native_device.set_device(Some(h)) {
                        Ok(()) => attached = Some(d),
                        Err(e) => slot.failed(d, e.into())?,
                    },
                    Ok(_) => (),
                    Err(e) => slot.failed(d, e)?,
                }
            }
        }
        // Flush any queued peer writes before blocking for the next event.
        while native_device.has_data_to_write() != 0 {
            native_device.write_peer()?;
        }
        // When no physical USB device is attached, block until a command or
        // slot state transition arrives instead of spinning a 5ms poll loop.
        let next_command = if attached.is_none() {
            match commands.recv() {
                Ok(cmd) => Some(cmd),
                Err(_) => return Ok(()),
            }
        } else {
            match commands.try_recv() {
                Ok(cmd) => Some(cmd),
                Err(std_mpsc::TryRecvError::Empty) => None,
                Err(std_mpsc::TryRecvError::Disconnected) => return Ok(()),
            }
        };
        if let Some(cmd) = next_command {
            let mut current = Some(cmd);
            while let Some(command) = current.take() {
                match command {
                    WorkerCommand::PeerBytes(bytes) => {
                        native_device.handler().append_peer_bytes(&bytes);
                        match native_device.read_peer() {
                            Err(
                                e @ (usbredirhost::Error::DeviceLost
                                | usbredirhost::Error::DeviceRejected),
                            ) => {
                                if let Some(d) = attached.take() {
                                    slot.failed(d, e.into())?;
                                }
                            }
                            result => result?,
                        }
                    }
                    WorkerCommand::StateChanged => {}
                    WorkerCommand::Stop => return Ok(()),
                }
                if let Ok(more) = commands.try_recv() {
                    current = Some(more);
                }
            }
            if attached.is_some() {
                context.handle_events(Some(Duration::ZERO))?;
            }
        } else if attached.is_some() {
            context.handle_events(Some(LIBUSB_ACTIVE_EVENT_TIMEOUT))?;
        }
        while native_device.has_data_to_write() != 0 {
            native_device.write_peer()?;
        }
    }
}
