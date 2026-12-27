//! Single-owner stdout delivery with coalescible frame backpressure.

use std::collections::VecDeque;
use std::io::{self, BufWriter};
use std::sync::{Arc, Condvar, Mutex, mpsc};
use std::thread::JoinHandle;

use oxide_spice_helper_protocol::{HelperEvent, HelperIpcError, HelperRect, write_event};

const EVENT_QUEUE_CAPACITY: usize = 64;
const STDOUT_BUFFER_BYTES: usize = 64 * 1024;

#[derive(Clone)]
pub(crate) struct EventSender {
    shared: Arc<(Mutex<EventQueue>, Condvar)>,
    async_wake: Option<Arc<tokio::sync::Notify>>,
}

pub(crate) struct EventWriter {
    sender: EventSender,
    thread: Option<JoinHandle<Result<(), HelperIpcError>>>,
}

struct EventQueue {
    events: VecDeque<QueuedEvent>,
    closed: bool,
}

struct QueuedEvent {
    event: HelperEvent,
    written: Option<mpsc::SyncSender<()>>,
}

impl EventWriter {
    pub(crate) fn stdio() -> Result<Self, std::io::Error> {
        let shared = Arc::new((
            Mutex::new(EventQueue {
                events: VecDeque::new(),
                closed: false,
            }),
            Condvar::new(),
        ));
        let thread_shared = shared.clone();
        let thread = std::thread::Builder::new()
            .name("oxide-spice-event-writer".to_owned())
            .spawn(move || write_stdout_events(thread_shared))?;
        Ok(Self {
            sender: EventSender {
                shared,
                async_wake: None,
            },
            thread: Some(thread),
        })
    }

    /// Delivers coalesced helper events directly into an in-process channel
    /// without JSON header encoding or OS pipe copies.
    pub(crate) fn channel(
        tx: tokio::sync::mpsc::Sender<HelperEvent>,
    ) -> (
        EventSender,
        impl Future<Output = Result<(), HelperIpcError>>,
    ) {
        let shared = Arc::new((
            Mutex::new(EventQueue {
                events: VecDeque::new(),
                closed: false,
            }),
            Condvar::new(),
        ));
        let wake = Arc::new(tokio::sync::Notify::new());
        (
            EventSender {
                shared: shared.clone(),
                async_wake: Some(wake.clone()),
            },
            forward_channel_events(shared, wake, tx),
        )
    }

    pub(crate) fn sender(&self) -> EventSender {
        self.sender.clone()
    }

    pub(crate) fn finish(mut self) -> Result<(), HelperIpcError> {
        self.sender.close()?;
        match self
            .thread
            .take()
            .expect("event writer thread exists")
            .join()
        {
            Ok(result) => result,
            Err(_) => Err(HelperIpcError::Io(std::io::Error::other(
                "helper event writer panicked",
            ))),
        }
    }
}

impl EventSender {
    pub(crate) fn in_process(&self) -> bool {
        self.async_wake.is_some()
    }
    pub(crate) fn send_control(&self, event: HelperEvent) -> Result<(), HelperIpcError> {
        let (queue, wake) = &*self.shared;
        let mut queue = queue.lock().map_err(|_| poisoned_queue_error())?;
        if queue.closed {
            return Err(closed_queue_error());
        }
        if queue.events.len() >= EVENT_QUEUE_CAPACITY {
            return Err(HelperIpcError::Io(std::io::Error::other(
                "helper control event queue is full",
            )));
        }
        queue.events.push_back(QueuedEvent {
            event,
            written: None,
        });
        if let Some(w) = &self.async_wake {
            w.notify_one();
        } else {
            wake.notify_one();
        }
        Ok(())
    }

    /// Writes one control event completely before allowing the caller to read more input.
    pub(crate) fn send_barrier(&self, event: HelperEvent) -> Result<(), HelperIpcError> {
        let (written, receipt) = mpsc::sync_channel(0);
        let (queue, wake) = &*self.shared;
        let mut queue = queue.lock().map_err(|_| poisoned_queue_error())?;
        if queue.closed {
            return Err(closed_queue_error());
        }
        if queue.events.len() >= EVENT_QUEUE_CAPACITY {
            return Err(HelperIpcError::Io(std::io::Error::other(
                "helper control event queue is full",
            )));
        }
        queue.events.push_back(QueuedEvent {
            event,
            written: Some(written),
        });
        if let Some(w) = &self.async_wake {
            w.notify_one();
        } else {
            wake.notify_one();
        }
        drop(queue);
        receipt.recv().map_err(|_| {
            HelperIpcError::Io(std::io::Error::new(
                std::io::ErrorKind::BrokenPipe,
                "helper event writer closed before the handshake was flushed",
            ))
        })
    }

    /// Returns the dirty region and full-refresh flag of the newest coalescible
    /// pending frame for the given surface (stopping at any control barrier).
    pub(crate) fn pending_surface_frame(
        &self,
        connection_generation: u64,
        graphics_epoch: u64,
        display_channel_id: u8,
        surface_id: u32,
    ) -> Result<Option<(HelperRect, bool)>, HelperIpcError> {
        let (queue, _) = &*self.shared;
        let queue = queue.lock().map_err(|_| poisoned_queue_error())?;
        let found = queue
            .events
            .iter()
            .rev()
            .take_while(|queued| queued.written.is_none() && is_frame(&queued.event))
            .find_map(|queued| match metadata(&queued.event) {
                HelperEvent::Frame {
                    connection_generation: old_generation,
                    graphics_epoch: old_epoch,
                    display_channel_id: old_channel,
                    surface_id: old_surface,
                    rect,
                    full_refresh,
                    ..
                } if (*old_generation, *old_epoch, *old_channel, *old_surface)
                    == (
                        connection_generation,
                        graphics_epoch,
                        display_channel_id,
                        surface_id,
                    ) =>
                {
                    Some((*rect, *full_refresh))
                }
                _ => None,
            });
        Ok(found)
    }

    pub(crate) fn send_frame(&self, event: HelperEvent) -> Result<(), HelperIpcError> {
        debug_assert!(is_frame(&event));
        let (queue, wake) = &*self.shared;
        let mut queue = queue.lock().map_err(|_| poisoned_queue_error())?;
        if queue.closed {
            return Err(closed_queue_error());
        }
        // Only a full snapshot of the same surface may supersede an earlier frame.
        // Control events form ordering barriers, including topology and reset events.
        if let Some(queued) = queue
            .events
            .iter_mut()
            .rev()
            .take_while(|queued| queued.written.is_none() && is_frame(&queued.event))
            .find(|queued| replaces_frame(&queued.event, &event))
        {
            queued.event = event;
        } else {
            if queue.events.len() >= EVENT_QUEUE_CAPACITY {
                return Err(HelperIpcError::Io(std::io::Error::other(
                    "helper event queue is full",
                )));
            }
            queue.events.push_back(QueuedEvent {
                event,
                written: None,
            });
        }
        if let Some(w) = &self.async_wake {
            w.notify_one();
        } else {
            wake.notify_one();
        }
        Ok(())
    }

    pub(crate) fn close(&self) -> Result<(), HelperIpcError> {
        let (queue, wake) = &*self.shared;
        let mut queue = queue.lock().map_err(|_| poisoned_queue_error())?;
        queue.closed = true;
        if let Some(w) = &self.async_wake {
            w.notify_one();
        } else {
            wake.notify_all();
        }
        Ok(())
    }
}

fn write_stdout_events(shared: Arc<(Mutex<EventQueue>, Condvar)>) -> Result<(), HelperIpcError> {
    let stdout = io::stdout();
    let mut stdout = BufWriter::with_capacity(STDOUT_BUFFER_BYTES, stdout.lock());
    loop {
        let queued = {
            let (queue, wake) = &*shared;
            let mut queue = queue.lock().map_err(|_| poisoned_queue_error())?;
            while queue.events.is_empty() && !queue.closed {
                queue = wake.wait(queue).map_err(|_| poisoned_queue_error())?;
            }
            match queue.events.pop_front() {
                Some(event) => event,
                None if queue.closed => return Ok(()),
                None => continue,
            }
        };
        write_event(&mut stdout, &queued.event)?;
        if let Some(written) = queued.written {
            let _ = written.send(());
        }
    }
}

async fn forward_channel_events(
    shared: Arc<(Mutex<EventQueue>, Condvar)>,
    wake: Arc<tokio::sync::Notify>,
    tx: tokio::sync::mpsc::Sender<HelperEvent>,
) -> Result<(), HelperIpcError> {
    loop {
        let queued = {
            let mut q = shared.0.lock().map_err(|_| poisoned_queue_error())?;
            if q.closed && q.events.is_empty() {
                return Ok(());
            }
            q.events.pop_front()
        };
        if let Some(queued) = queued {
            tx.send(queued.event)
                .await
                .map_err(|_| closed_queue_error())?;
        } else {
            tokio::select! { _=wake.notified()=>(),_=tx.closed()=>return Err(closed_queue_error()) }
        }
    }
}

fn metadata(event: &HelperEvent) -> &HelperEvent {
    match event {
        HelperEvent::NativeFrame { metadata, .. } => metadata,
        _ => event,
    }
}
fn is_frame(event: &HelperEvent) -> bool {
    matches!(metadata(event), HelperEvent::Frame { .. })
}

fn rect_contains(outer: HelperRect, inner: HelperRect) -> bool {
    let Some(outer_right) = outer.x.checked_add(outer.width) else {
        return false;
    };
    let Some(outer_bottom) = outer.y.checked_add(outer.height) else {
        return false;
    };
    let Some(inner_right) = inner.x.checked_add(inner.width) else {
        return false;
    };
    let Some(inner_bottom) = inner.y.checked_add(inner.height) else {
        return false;
    };
    outer.x <= inner.x
        && outer.y <= inner.y
        && outer_right >= inner_right
        && outer_bottom >= inner_bottom
}

fn replaces_frame(previous: &HelperEvent, incoming: &HelperEvent) -> bool {
    match (metadata(previous), metadata(incoming)) {
        (
            HelperEvent::Frame {
                connection_generation: old_generation,
                graphics_epoch: old_epoch,
                display_channel_id: old_channel,
                surface_id: old_surface,
                rect: old_rect,
                full_refresh: old_full,
                ..
            },
            HelperEvent::Frame {
                connection_generation,
                graphics_epoch,
                display_channel_id,
                surface_id,
                rect,
                full_refresh,
                ..
            },
        ) => {
            (old_generation, old_epoch, old_channel, old_surface)
                == (
                    connection_generation,
                    graphics_epoch,
                    display_channel_id,
                    surface_id,
                )
                && (*full_refresh || (!*old_full && rect_contains(*rect, *old_rect)))
        }
        _ => false,
    }
}

fn poisoned_queue_error() -> HelperIpcError {
    HelperIpcError::Io(std::io::Error::other("helper event queue lock is poisoned"))
}

fn closed_queue_error() -> HelperIpcError {
    HelperIpcError::Io(std::io::Error::new(
        std::io::ErrorKind::BrokenPipe,
        "helper event queue is closed",
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use oxide_spice_helper_protocol::{HelperPixelFormat, HelperRect};

    #[cfg(feature = "tls-ring")]
    #[test]
    fn migration_ipc_matches_only_the_pending_request_and_rejects_plain_targets() {
        use oxide_spice_client::{MigrationDestination, ProxyMigrationTickets};
        use oxide_spice_helper_protocol::{HelperRequest, read_request};
        use tokio::sync::oneshot;
        let shared = Arc::new((
            Mutex::new(EventQueue {
                events: VecDeque::new(),
                closed: false,
            }),
            Condvar::new(),
        ));
        let broker = crate::migration::TicketBroker::new(EventSender {
            async_wake: None,
            shared: shared.clone(),
        });
        let d = MigrationDestination {
            host: "node2".into(),
            port: 0,
            secure_port: 61002,
            certificate_subject: Some("CN=node2".into()),
        };
        let (send, mut rx) = oneshot::channel();
        broker.request(7, &d, send).unwrap();
        let queued = shared.0.lock().unwrap().events.pop_front().unwrap().event;
        assert!(
            matches!(queued,HelperEvent::MigrationTicketRequired{request_id:7,host,tls_port:61002,host_subject:Some(subject),..} if host=="node2" && subject=="CN=node2")
        );
        assert!(broker.complete(6, None).is_err());
        assert_eq!(
            rx.try_recv().err(),
            Some(oneshot::error::TryRecvError::Empty)
        );
        let json=br#"{"type":"migrationTicket","requestId":7,"target":{"endpoint":{"type":"httpConnect","proxyHost":"proxy","proxyPort":3128,"target":"route","tlsPort":61002},"transportSecurity":{"type":"plain"},"ticket":"test"}}
"#;
        let Some(HelperRequest::MigrationTicket { request_id, target }) =
            read_request(&mut json.as_slice()).unwrap()
        else {
            panic!("ticket reply expected")
        };
        assert!(broker.complete(request_id, target).is_err());
        assert_eq!(
            rx.try_recv().err(),
            Some(oneshot::error::TryRecvError::Closed)
        );
        let (send, mut rx) = oneshot::channel();
        broker.request(8, &d, send).unwrap();
        broker.close_input();
        assert_eq!(
            rx.try_recv().err(),
            Some(oneshot::error::TryRecvError::Closed)
        );
        assert!(broker.complete(8, None).is_err());
    }

    #[test]
    fn coalesces_only_the_same_surface_before_a_control_barrier() {
        let shared = Arc::new((
            Mutex::new(EventQueue {
                events: VecDeque::new(),
                closed: false,
            }),
            Condvar::new(),
        ));
        let sender = EventSender {
            async_wake: None,
            shared: shared.clone(),
        };
        let frame = |channel, pixel| HelperEvent::Frame {
            multimedia_time: None,
            connection_generation: 1,
            graphics_epoch: 1,
            display_channel_id: channel,
            surface_id: 0,
            surface_width: 1,
            surface_height: 1,
            rect: HelperRect {
                x: 0,
                y: 0,
                width: 1,
                height: 1,
            },
            full_refresh: true,
            format: HelperPixelFormat::Rgba8,
            pixels: vec![pixel, 0, 0, 255],
        };
        sender.send_frame(frame(0, 10)).unwrap();
        sender.send_frame(frame(1, 20)).unwrap();
        let retained = Arc::new(23_u8);
        sender
            .send_frame(HelperEvent::NativeFrame {
                metadata: Box::new(frame(0, 23)),
                image: retained.clone(),
            })
            .unwrap();
        assert_eq!(
            sender.pending_surface_frame(1, 1, 0, 0).unwrap(),
            Some((
                HelperRect {
                    x: 0,
                    y: 0,
                    width: 1,
                    height: 1
                },
                true
            ))
        );
        sender.send_frame(frame(0, 30)).unwrap();
        assert_eq!(
            Arc::strong_count(&retained),
            1,
            "superseded decoder sample still retained"
        );
        sender
            .send_control(HelperEvent::KeyboardModifiers { bits: 0 })
            .unwrap();
        sender.send_frame(frame(0, 40)).unwrap();
        let actual = shared
            .0
            .lock()
            .unwrap()
            .events
            .iter()
            .map(|queued| match &queued.event {
                HelperEvent::Frame {
                    display_channel_id,
                    pixels,
                    ..
                } => Some((*display_channel_id, pixels[0])),
                HelperEvent::KeyboardModifiers { .. } => None,
                _ => panic!("unexpected event"),
            })
            .collect::<Vec<_>>();
        assert_eq!(
            actual,
            vec![Some((0, 30)), Some((1, 20)), None, Some((0, 40))]
        );
    }

    #[test]
    fn coalesces_partial_frame_only_when_incoming_rect_covers_pending_rect() {
        let shared = Arc::new((
            Mutex::new(EventQueue {
                events: VecDeque::new(),
                closed: false,
            }),
            Condvar::new(),
        ));
        let sender = EventSender {
            async_wake: None,
            shared: shared.clone(),
        };
        let partial = |rect: HelperRect, tag: u8| HelperEvent::Frame {
            multimedia_time: None,
            connection_generation: 1,
            graphics_epoch: 1,
            display_channel_id: 0,
            surface_id: 0,
            surface_width: 100,
            surface_height: 100,
            rect,
            full_refresh: false,
            format: HelperPixelFormat::Rgba8,
            pixels: vec![tag; (rect.width * rect.height * 4) as usize],
        };
        let small = HelperRect {
            x: 10,
            y: 10,
            width: 4,
            height: 4,
        };
        let superset = HelperRect {
            x: 8,
            y: 8,
            width: 12,
            height: 12,
        };
        let disjoint = HelperRect {
            x: 50,
            y: 50,
            width: 4,
            height: 4,
        };
        sender.send_frame(partial(small, 1)).unwrap();
        assert_eq!(
            sender.pending_surface_frame(1, 1, 0, 0).unwrap(),
            Some((small, false))
        );
        // Superset dirty rect coalesces in place instead of forcing full-screen snapshot.
        sender.send_frame(partial(superset, 2)).unwrap();
        assert_eq!(shared.0.lock().unwrap().events.len(), 1);
        // Disjoint partial frame must not discard the earlier pending dirty region.
        sender.send_frame(partial(disjoint, 3)).unwrap();
        assert_eq!(shared.0.lock().unwrap().events.len(), 2);
    }
}
