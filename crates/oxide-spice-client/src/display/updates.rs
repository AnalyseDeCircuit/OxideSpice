//! Coalesced display notifications retain one value per independent surface.

use std::collections::{BTreeMap, VecDeque};
use std::ops::Bound::{Excluded, Unbounded};
use std::sync::Arc;

use oxide_spice_protocol::Rect;
use tokio::sync::watch;

use super::FrameEvent;
use crate::ClientError;

type SurfaceKey = (u8, u32);
const MAX_FRAME_DIRTY_HISTORY: usize = 64;

struct Snapshot<T> {
    values: BTreeMap<SurfaceKey, Arc<T>>,
    latest: Option<SurfaceKey>,
}

#[derive(Clone)]
pub(crate) struct DisplaySender<T> {
    sender: watch::Sender<Snapshot<T>>,
}

#[derive(Clone)]
pub(crate) struct DisplayReceiver<T> {
    receiver: watch::Receiver<Snapshot<T>>,
    seen: BTreeMap<SurfaceKey, Arc<T>>,
    previous: Option<SurfaceKey>,
}

pub(crate) fn display_updates<T>() -> (DisplaySender<T>, DisplayReceiver<T>) {
    let (sender, receiver) = watch::channel(Snapshot {
        values: BTreeMap::new(),
        latest: None,
    });
    (
        DisplaySender { sender },
        DisplayReceiver {
            receiver,
            seen: BTreeMap::new(),
            previous: None,
        },
    )
}

impl<T> DisplaySender<T> {
    pub(crate) fn publish(&self, key: SurfaceKey, value: T) {
        self.sender.send_modify(|snapshot| {
            snapshot.values.insert(key, Arc::new(value));
            snapshot.latest = Some(key);
        });
    }

    #[cfg(test)]
    pub(crate) fn clear_channel(&self, channel_id: u8) {
        self.sender.send_modify(|snapshot| {
            snapshot
                .values
                .retain(|(channel, _), _| *channel != channel_id);
            if snapshot
                .latest
                .is_some_and(|(channel, _)| channel == channel_id)
            {
                snapshot.latest = None;
            }
        });
    }
}

impl<T: Clone> DisplayReceiver<T> {
    pub(crate) fn latest(&self) -> Option<T> {
        let snapshot = self.receiver.borrow();
        snapshot
            .latest
            .and_then(|key| snapshot.values.get(&key))
            .map(|value| (**value).clone())
    }

    pub(crate) async fn next(&mut self) -> Result<T, ClientError> {
        loop {
            let next = {
                let snapshot = self.receiver.borrow_and_update();
                self.seen.retain(|key, _| snapshot.values.contains_key(key));
                let boundary = self.previous.map_or(Unbounded, Excluded);
                // A continuously updating primary display must not starve a quieter display.
                snapshot
                    .values
                    .range((boundary, Unbounded))
                    .chain(snapshot.values.iter())
                    .find(|(key, value)| {
                        self.seen
                            .get(key)
                            .is_none_or(|seen| !Arc::ptr_eq(seen, value))
                    })
                    .map(|(key, value)| (*key, value.clone()))
            };
            if let Some((key, value)) = next {
                self.previous = Some(key);
                self.seen.insert(key, value.clone());
                return Ok((*value).clone());
            }
            self.receiver
                .changed()
                .await
                .map_err(|_| ClientError::TaskTerminated)?;
        }
    }
}

struct FrameSlot {
    latest: Arc<FrameEvent>,
    sequence: u64,
    history: VecDeque<(u64, Rect, bool)>,
}

struct FrameSnapshot {
    slots: BTreeMap<SurfaceKey, FrameSlot>,
}

#[derive(Clone)]
pub(crate) struct FrameSender {
    sender: watch::Sender<FrameSnapshot>,
}

#[derive(Clone, Copy, Eq, PartialEq)]
struct SeenFrameSurface {
    sequence: u64,
    connection_generation: u64,
    graphics_epoch: u64,
    width: u32,
    height: u32,
}

#[derive(Clone)]
pub(crate) struct FrameReceiver {
    receiver: watch::Receiver<FrameSnapshot>,
    seen: BTreeMap<SurfaceKey, SeenFrameSurface>,
    previous: Option<SurfaceKey>,
}

pub(crate) fn frame_updates() -> (FrameSender, FrameReceiver) {
    let (sender, receiver) = watch::channel(FrameSnapshot {
        slots: BTreeMap::new(),
    });
    (
        FrameSender { sender },
        FrameReceiver {
            receiver,
            seen: BTreeMap::new(),
            previous: None,
        },
    )
}

impl FrameSender {
    pub(crate) fn publish(&self, key: SurfaceKey, value: FrameEvent) {
        self.sender.send_modify(|snapshot| {
            let width = value.surface.width();
            let height = value.surface.height();
            let dirty = value.dirty;
            let forced_full = value.full_refresh_required;
            let conn_gen = value.connection_generation;
            let epoch = value.graphics_epoch;
            if let Some(slot) = snapshot.slots.get_mut(&key)
                && slot.latest.connection_generation == conn_gen
                && slot.latest.graphics_epoch == epoch
                && slot.latest.surface.width() == width
                && slot.latest.surface.height() == height
            {
                let next_seq = slot.sequence.saturating_add(1);
                slot.sequence = next_seq;
                slot.history.push_back((next_seq, dirty, forced_full));
                while slot.history.len() > MAX_FRAME_DIRTY_HISTORY {
                    slot.history.pop_front();
                }
                slot.latest = Arc::new(value);
            } else {
                let mut history = VecDeque::with_capacity(8);
                history.push_back((1, dirty, true));
                snapshot.slots.insert(
                    key,
                    FrameSlot {
                        latest: Arc::new(value),
                        sequence: 1,
                        history,
                    },
                );
            }
        });
    }

    pub(crate) fn remove(&self, key: SurfaceKey) {
        self.sender.send_modify(|snapshot| {
            snapshot.slots.remove(&key);
        });
    }

    pub(crate) fn clear_channel(&self, channel_id: u8) {
        self.sender.send_modify(|snapshot| {
            snapshot
                .slots
                .retain(|(channel, _), _| *channel != channel_id);
        });
    }
}

impl FrameReceiver {
    pub(crate) async fn next(&mut self) -> Result<FrameEvent, ClientError> {
        loop {
            let next = {
                let snapshot = self.receiver.borrow_and_update();
                self.seen.retain(|key, _| snapshot.slots.contains_key(key));
                let boundary = self.previous.map_or(Unbounded, Excluded);
                // A continuously updating primary display must not starve a quieter display.
                snapshot
                    .slots
                    .range((boundary, Unbounded))
                    .chain(snapshot.slots.iter())
                    .find_map(|(key, slot)| {
                        let width = slot.latest.surface.width();
                        let height = slot.latest.surface.height();
                        let current = SeenFrameSurface {
                            sequence: slot.sequence,
                            connection_generation: slot.latest.connection_generation,
                            graphics_epoch: slot.latest.graphics_epoch,
                            width,
                            height,
                        };
                        let prev = self.seen.get(key).copied();
                        if prev == Some(current) {
                            return None;
                        }
                        let event = build_coalesced_frame_event(slot, prev, width, height);
                        Some((*key, current, event))
                    })
            };
            if let Some((key, current, event)) = next {
                self.previous = Some(key);
                self.seen.insert(key, current);
                return Ok(event);
            }
            self.receiver
                .changed()
                .await
                .map_err(|_| ClientError::TaskTerminated)?;
        }
    }
}

fn build_coalesced_frame_event(
    slot: &FrameSlot,
    prev: Option<SeenFrameSurface>,
    width: u32,
    height: u32,
) -> FrameEvent {
    let mut event = (*slot.latest).clone();
    let full_rect = Rect {
        top: 0,
        left: 0,
        bottom: i32::try_from(height).unwrap_or(i32::MAX),
        right: i32::try_from(width).unwrap_or(i32::MAX),
    };
    let same_lineage = prev.is_some_and(|p| {
        p.connection_generation == event.connection_generation
            && p.graphics_epoch == event.graphics_epoch
            && p.width == width
            && p.height == height
            && p.sequence < slot.sequence
    });
    if !same_lineage {
        event.dirty = full_rect;
        event.full_refresh_required = true;
        return event;
    }
    let prev_seq = prev.expect("checked same_lineage").sequence;
    let history_complete = slot
        .history
        .front()
        .is_some_and(|(oldest, _, _)| *oldest <= prev_seq.saturating_add(1));
    if !history_complete {
        event.dirty = full_rect;
        event.full_refresh_required = true;
        return event;
    }
    let mut merged: Option<Rect> = None;
    for &(seq, rect, forced_full) in &slot.history {
        if seq <= prev_seq {
            continue;
        }
        if forced_full {
            event.dirty = full_rect;
            event.full_refresh_required = true;
            return event;
        }
        let clamped = clamp_rect(rect, width, height);
        if clamped.right <= clamped.left || clamped.bottom <= clamped.top {
            continue;
        }
        merged = Some(match merged {
            Some(acc) => Rect {
                top: acc.top.min(clamped.top),
                left: acc.left.min(clamped.left),
                bottom: acc.bottom.max(clamped.bottom),
                right: acc.right.max(clamped.right),
            },
            None => clamped,
        });
    }
    let Some(merged) = merged else {
        event.dirty = full_rect;
        event.full_refresh_required = true;
        return event;
    };
    let merged_w = u64::try_from(merged.right.saturating_sub(merged.left)).unwrap_or(0);
    let merged_h = u64::try_from(merged.bottom.saturating_sub(merged.top)).unwrap_or(0);
    let surface_area = u64::from(width).saturating_mul(u64::from(height));
    // Escalate to a full refresh once the merged bounding box reaches 75% of the surface.
    if surface_area == 0
        || merged_w.saturating_mul(merged_h).saturating_mul(4) >= surface_area.saturating_mul(3)
    {
        event.dirty = full_rect;
        event.full_refresh_required = true;
    } else {
        event.dirty = merged;
        event.full_refresh_required = false;
    }
    event
}

fn clamp_rect(rect: Rect, width: u32, height: u32) -> Rect {
    let max_x = i32::try_from(width).unwrap_or(i32::MAX);
    let max_y = i32::try_from(height).unwrap_or(i32::MAX);
    Rect {
        top: rect.top.clamp(0, max_y),
        left: rect.left.clamp(0, max_x),
        bottom: rect.bottom.clamp(0, max_y),
        right: rect.right.clamp(0, max_x),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn coalesces_each_surface_without_starving_other_channels() {
        let (sender, mut first) = display_updates();
        let mut second = first.clone();
        sender.publish((0, 0), "old left");
        sender.publish((1, 0), "right");
        sender.publish((0, 0), "new left");
        assert_eq!(first.next().await.unwrap(), "new left");
        sender.publish((0, 0), "busy left");
        assert_eq!(first.next().await.unwrap(), "right");
        assert_eq!(first.next().await.unwrap(), "busy left");
        assert_eq!(second.next().await.unwrap(), "busy left");
        assert_eq!(second.next().await.unwrap(), "right");
        sender.publish((0, 1), "offscreen surface");
        sender.clear_channel(0);
        sender.publish((1, 0), "resized right");
        assert_eq!(first.next().await.unwrap(), "resized right");
        drop(sender);
        assert!(matches!(
            first.next().await,
            Err(ClientError::TaskTerminated)
        ));
    }

    #[tokio::test]
    async fn frame_updates_coalesce_dirty_rects_and_escalate_when_history_overflows() {
        let surface = super::super::SurfaceHandle::new_for_test(0, 0, 100, 100);
        let make = |left, top, right, bottom| FrameEvent {
            multimedia_time: None,
            connection_generation: 1,
            graphics_epoch: 1,
            display_channel_id: 0,
            surface_id: 0,
            dirty: Rect {
                top,
                left,
                bottom,
                right,
            },
            full_refresh_required: false,
            surface: surface.clone(),
        };

        let (sender, mut receiver) = frame_updates();
        // First delivery for a surface always requests a full base frame.
        sender.publish((0, 0), make(10, 10, 20, 20));
        let first = receiver.next().await.unwrap();
        assert!(first.full_refresh_required);
        assert_eq!(
            first.dirty,
            Rect {
                top: 0,
                left: 0,
                bottom: 100,
                right: 100
            }
        );

        // Two unconsumed small dirty updates coalesce into their bounding rect without full refresh.
        sender.publish((0, 0), make(5, 5, 15, 15));
        sender.publish((0, 0), make(20, 10, 30, 25));
        let merged = receiver.next().await.unwrap();
        assert!(!merged.full_refresh_required);
        assert_eq!(
            merged.dirty,
            Rect {
                top: 5,
                left: 5,
                bottom: 25,
                right: 30
            }
        );

        // More than MAX_FRAME_DIRTY_HISTORY unconsumed updates escalate safely to a full refresh.
        for i in 0..=(MAX_FRAME_DIRTY_HISTORY as i32) {
            sender.publish((0, 0), make(i % 10, 0, (i % 10) + 2, 2));
        }
        let overflowed = receiver.next().await.unwrap();
        assert!(overflowed.full_refresh_required);
    }
}
