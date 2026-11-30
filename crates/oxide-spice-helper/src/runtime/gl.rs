use oxide_spice_client::GlFrameEvents;
use oxide_spice_helper_protocol::{
    HelperRect,
    scanout::{Draw, Plane, Sender},
};
use std::sync::{Arc, Mutex};
use tokio::sync::oneshot;
#[derive(Clone, Default)]
pub(super) struct Acks(Arc<Mutex<Option<(u64, oneshot::Sender<()>)>>>);
impl Acks {
    fn begin(&self, id: u64) -> oneshot::Receiver<()> {
        let (tx, rx) = oneshot::channel();
        *self.0.lock().unwrap() = Some((id, tx));
        rx
    }
    pub(super) fn finish(&self, id: u64) -> Result<(), String> {
        let mut slot = self.0.lock().unwrap();
        if !slot.as_ref().is_some_and(|(active, _)| *active == id) {
            return Err("unexpected scanout acknowledgement".into());
        }
        slot.take()
            .unwrap()
            .1
            .send(())
            .map_err(|_| "scanout no longer active".into())
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_the_outstanding_draw_can_be_acknowledged() {
        let a = Acks::default();
        assert!(a.finish(1).is_err());
        let rx = a.begin(1);
        assert!(a.finish(2).is_err());
        a.finish(1).unwrap();
        rx.blocking_recv().unwrap();
        assert!(a.finish(1).is_err());
    }
}
pub(super) async fn forward(
    mut frames: GlFrameEvents,
    socket: Sender,
    acks: Acks,
) -> Result<(), String> {
    let mut id = 0u64;
    loop {
        let mut f = frames.next().await.map_err(|e| e.to_string())?;
        id = id.checked_add(1).ok_or("scanout serial exhausted")?;
        let done = f.defer_completion();
        let ack = acks.begin(id);
        let s = &f.scanout;
        socket
            .send(
                &Draw {
                    frame_id: id,
                    connection_generation: f.connection_generation,
                    channel: f.display_channel_id,
                    width: s.width,
                    height: s.height,
                    fourcc: s.fourcc,
                    modifier: s.modifier,
                    top_down: s.top_down,
                    dirty: HelperRect {
                        x: f.dirty.x,
                        y: f.dirty.y,
                        width: f.dirty.width,
                        height: f.dirty.height,
                    },
                    planes: s
                        .planes
                        .iter()
                        .map(|p| Plane {
                            offset: p.offset,
                            stride: p.stride,
                        })
                        .collect(),
                },
                &s.planes
                    .iter()
                    .map(|p| p.file_descriptor())
                    .collect::<Vec<_>>(),
            )
            .map_err(|e| e.to_string())?;
        tokio::time::timeout(std::time::Duration::from_secs(30), ack)
            .await
            .map_err(|_| "scanout consumer timed out")?
            .map_err(|_| "scanout consumer closed")?;
        done();
    }
}
