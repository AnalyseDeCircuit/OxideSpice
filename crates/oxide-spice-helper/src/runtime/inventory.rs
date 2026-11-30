use super::*;
use oxide_spice_helper_protocol::UsbFilter;

#[derive(PartialEq)]
pub(super) struct Snapshot {
    usb: Vec<HelperUsbDeviceIdentity>,
    usb_status: HelperNativeBackendStatus,
    cards: Vec<String>,
    card_status: HelperNativeBackendStatus,
    eligible: Vec<HelperUsbDeviceIdentity>,
}
impl Snapshot {
    fn new_devices(&self, previous: Option<&Self>) -> Vec<HelperUsbDeviceIdentity> {
        let Some(old) =
            previous.filter(|old| old.usb_status == HelperNativeBackendStatus::Available)
        else {
            return Vec::new();
        };
        self.eligible
            .iter()
            .copied()
            .filter(|id| !old.usb.contains(id))
            .collect()
    }
    #[cfg(feature = "usbredir")]
    pub(super) fn removed(&self, d: crate::usbredir::UsbDeviceIdentity) -> bool {
        self.usb_status == HelperNativeBackendStatus::Available
            && !self.usb.iter().any(|u| {
                (u.bus_number, u.device_address, u.vendor_id, u.product_id)
                    == (d.bus_number, d.device_address, d.vendor_id, d.product_id)
            })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn changes_during_enumeration_schedule_one_followup() {
        let mut watcher = Watcher::default();
        watcher.schedule(false, false);
        watcher.schedule(false, false);
        watcher.schedule(false, false);
        assert!(watcher.next_snapshot(false, false).await.unwrap().is_ok());
        assert!(
            watcher
                .next_snapshot(false, false)
                .await
                .expect("missed hotplug rescan")
                .is_ok()
        );
        assert!(watcher.next_snapshot(false, false).await.is_none());
    }
    #[test]
    fn auto_attach_skips_the_initial_inventory_and_uses_only_new_rule_matches() {
        let device = |address| HelperUsbDeviceIdentity {
            bus_number: 1,
            device_address: address,
            vendor_id: 123,
            product_id: 1,
        };
        let snapshot = |usb, eligible| Snapshot {
            usb,
            eligible,
            usb_status: HelperNativeBackendStatus::Available,
            cards: vec![],
            card_status: HelperNativeBackendStatus::Available,
        };
        let first = snapshot(vec![device(1)], vec![device(1)]);
        let plugged = snapshot(
            vec![device(1), device(2), device(3)],
            vec![device(1), device(3)],
        );
        assert_eq!(first.new_devices(None), []);
        assert_eq!(plugged.new_devices(Some(&first)), [device(3)]);
        assert_eq!(plugged.new_devices(Some(&plugged)), []);
        assert!(first.new_devices(Some(&plugged)).is_empty());
    }
}
use std::sync::Arc;
use tokio::sync::Notify;

pub(super) struct Watcher {
    pub(super) enabled: bool,
    pub(super) filter: Option<UsbFilter>,
    last: Option<Snapshot>,
    pub(super) tasks: JoinSet<Snapshot>,
    notify: Arc<Notify>,
    rescan_requested: bool,
    #[cfg(feature = "usbredir")]
    hotplug: Option<crate::usbredir::UsbHotplugWatcher>,
}

impl Default for Watcher {
    fn default() -> Self {
        Self {
            enabled: false,
            rescan_requested: false,
            filter: None,
            last: None,
            tasks: JoinSet::new(),
            notify: Arc::new(Notify::new()),
            #[cfg(feature = "usbredir")]
            hotplug: None,
        }
    }
}

impl Watcher {
    pub(super) fn configure(
        &mut self,
        filter: Option<String>,
        usb: bool,
        card: bool,
    ) -> Result<(), String> {
        if !usb && !card {
            return Err("no subscribed device channels".into());
        }
        let filter = filter.map(|s| s.parse::<UsbFilter>()).transpose()?;
        self.tasks = JoinSet::new();
        self.rescan_requested = false;
        self.enabled = true;
        self.filter = filter;
        self.last = None;
        #[cfg(feature = "usbredir")]
        {
            self.hotplug = if usb {
                crate::usbredir::UsbHotplugWatcher::start(self.notify.clone())
            } else {
                None
            };
        }
        // Trigger the initial inventory snapshot immediately instead of waiting for a timer.
        self.schedule(usb, card);
        Ok(())
    }

    pub(super) fn usb_notify(&self) -> Arc<Notify> {
        self.notify.clone()
    }

    /// Periodic polling is only needed when smartcard readers are watched or
    /// when libusb hotplug callbacks are unavailable on the host platform.
    pub(super) fn needs_poll_timer(&self, usb: bool, card: bool) -> bool {
        if !self.enabled {
            return false;
        }
        if card {
            return true;
        }
        #[cfg(feature = "usbredir")]
        {
            usb && self.hotplug.is_none()
        }
        #[cfg(not(feature = "usbredir"))]
        {
            let _ = usb;
            false
        }
    }
    pub(super) async fn next_snapshot(
        &mut self,
        usb: bool,
        card: bool,
    ) -> Option<Result<Snapshot, tokio::task::JoinError>> {
        let result = self.tasks.join_next().await;
        if std::mem::take(&mut self.rescan_requested) {
            self.schedule(usb, card);
        }
        result
    }
    pub(super) fn schedule(&mut self, usb: bool, card: bool) {
        if !self.tasks.is_empty() {
            self.rescan_requested = true;
            return;
        }
        #[cfg(feature = "usbredir")]
        let filter = self.filter.clone();
        self.tasks.spawn(async move {
            #[cfg(feature = "usbredir")]
            let scan = if usb {
                tokio::task::spawn_blocking(move || crate::usbredir::inventory(filter.as_ref()))
                    .await
                    .map_err(|_| "USB discovery panicked".to_owned())
                    .and_then(|r| r.map_err(|e| e.to_string()))
            } else {
                Ok(vec![])
            };
            #[cfg(feature = "usbredir")]
            let (entries, usb_status) = native_inventory(scan);
            #[cfg(feature = "usbredir")]
            let mut devices = vec![];
            #[cfg(feature = "usbredir")]
            let mut eligible = vec![];
            #[cfg(feature = "usbredir")]
            for (d, allowed) in entries {
                let id = HelperUsbDeviceIdentity {
                    bus_number: d.bus_number,
                    device_address: d.device_address,
                    vendor_id: d.vendor_id,
                    product_id: d.product_id,
                };
                if allowed {
                    eligible.push(id.clone());
                }
                devices.push(id);
            }
            #[cfg(not(feature = "usbredir"))]
            let (mut devices, usb_status, mut eligible) = {
                let _ = usb;
                (vec![], HelperNativeBackendStatus::Available, vec![])
            };
            let key = |d: &HelperUsbDeviceIdentity| {
                (d.bus_number, d.device_address, d.vendor_id, d.product_id)
            };
            devices.sort_by_key(key);
            eligible.sort_by_key(key);
            let (mut cards, card_status) = if card {
                native_inventory(discover_smartcard_readers().await)
            } else {
                native_inventory(Ok(vec![]))
            };
            cards.sort();
            Snapshot {
                usb: devices,
                usb_status,
                cards,
                card_status,
                eligible,
            }
        });
    }
    pub(super) fn accept(
        &mut self,
        s: Snapshot,
        events: &EventSender,
    ) -> Result<Vec<HelperUsbDeviceIdentity>, HelperIpcError> {
        if self.last.as_ref() == Some(&s) {
            return Ok(vec![]);
        }
        events.send_control(HelperEvent::NativeDevices {
            usb_devices: s.usb.clone(),
            usb_status: s.usb_status.clone(),
            smartcard_readers: s.cards.clone(),
            smartcard_status: s.card_status.clone(),
        })?;
        let fresh = s.new_devices(self.last.as_ref());
        self.last = Some(s);
        Ok(fresh)
    }
}
