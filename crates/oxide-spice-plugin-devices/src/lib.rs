//! Per-connection device owner for a plugin consuming the OxideSpice helper protocol.
mod audio;
use audio::{Format, LocalStream};
use oxide_spice_helper_protocol::{
    HelperChannelCapabilities, HelperChannelSubscriptions, HelperEvent, HelperPlaybackStateKind,
    HelperRecordStateKind, HelperRequest, HelperStatus, HelperUsbDeviceIdentity,
};
use std::collections::HashMap;

#[derive(Debug, thiserror::Error)]
pub enum DeviceError {
    #[error("no default local audio device is available")]
    NoDevice,
    #[error("unsupported audio format")]
    Format,
    #[error("local audio: {0}")]
    Audio(String),
    #[error("device or channel is not available for this connection")]
    Unavailable,
}
pub type Result<T> = std::result::Result<T, DeviceError>;

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn redirection_requires_this_sessions_channel_and_selected_device() {
        let usb = HelperUsbDeviceIdentity {
            bus_number: 1,
            device_address: 2,
            vendor_id: 3,
            product_id: 4,
        };
        let mut devices = ConnectionDevices::new(HelperChannelSubscriptions {
            usbredir: true,
            smartcard: true,
            ..Default::default()
        });
        let capabilities = HelperChannelCapabilities {
            inputs: false,
            raw_scancodes: false,
            cursor: false,
            agent: false,
            playback_channel_ids: vec![],
            record_channel_ids: vec![],
            port_channel_ids: vec![],
            usbredir_channel_ids: vec![4],
            smartcard_channel_ids: vec![8],
            webdav_channel_ids: vec![],
        };
        assert!(matches!(
            devices
                .handle(&HelperEvent::Connected {
                    session_id: 1,
                    capabilities
                })
                .unwrap(),
            Some(HelperRequest::WatchNativeDevices {
                auto_redirect_filter: None
            })
        ));
        let inventory = HelperEvent::NativeDevices {
            usb_devices: vec![usb.clone()],
            smartcard_readers: vec!["reader".into()],
            usb_status: oxide_spice_helper_protocol::HelperNativeBackendStatus::Available,
            smartcard_status: oxide_spice_helper_protocol::HelperNativeBackendStatus::Available,
        };
        assert!(devices.handle(&inventory).unwrap().is_none());
        assert!(
            matches!(devices.redirect_usb(4,&usb),Ok(HelperRequest::StartUsbRedirection{channel_id:4,device}) if device==usb)
        );
        assert!(
            matches!(devices.redirect_smartcard(8,"reader"),Ok(HelperRequest::StartSmartcardRedirection{channel_id:8,display_name}) if display_name=="reader")
        );
        assert!(matches!(
            devices.release_usb(4),
            Ok(HelperRequest::StopUsbRedirection { channel_id: 4 })
        ));
        assert!(devices.release_usb(8).is_err());
        assert!(devices.redirect_usb(8, &usb).is_err());
        assert!(devices.redirect_smartcard(8, "other").is_err());
        devices
            .handle(&HelperEvent::Status {
                status: HelperStatus::Disconnected,
                message: None,
            })
            .unwrap();
        assert!(devices.redirect_usb(4, &usb).is_err());
        assert!(devices.redirect_smartcard(8, "reader").is_err());
    }
}

struct Capture {
    stream: LocalStream,
    start: Option<u32>,
    frames: u64,
}

/// Keep one instance beside its helper. Drop it on EOF, cancellation or tab close.
pub struct ConnectionDevices {
    subscriptions: HelperChannelSubscriptions,
    channels: Option<HelperChannelCapabilities>,
    usb: Vec<HelperUsbDeviceIdentity>,
    readers: Vec<String>,
    playback: HashMap<u8, LocalStream>,
    capture: HashMap<u8, Capture>,
    gains: HashMap<(bool, u8), (Vec<u16>, bool)>,
}
impl ConnectionDevices {
    pub fn new(subscriptions: HelperChannelSubscriptions) -> Self {
        Self {
            subscriptions,
            channels: None,
            usb: vec![],
            readers: vec![],
            playback: HashMap::new(),
            capture: HashMap::new(),
            gains: HashMap::new(),
        }
    }
    fn reset(&mut self) {
        self.playback.clear();
        self.capture.clear();
        self.usb.clear();
        self.readers.clear();
        self.gains.clear();
        self.channels = None;
    }
    pub fn usb_devices(&self) -> &[HelperUsbDeviceIdentity] {
        &self.usb
    }
    pub fn smartcard_readers(&self) -> &[String] {
        &self.readers
    }
    /// Only enable automatic attachment after the local user authorizes the filter.
    pub fn watch_usb(&self, rules: Option<&str>) -> Result<HelperRequest> {
        if !self.subscriptions.usbredir || self.channels.is_none() {
            return Err(DeviceError::Unavailable);
        }
        if let Some(r) = rules {
            r.parse::<oxide_spice_helper_protocol::UsbFilter>()
                .map_err(|_| DeviceError::Unavailable)?;
        }
        Ok(HelperRequest::WatchNativeDevices {
            auto_redirect_filter: rules.map(Into::into),
        })
    }
    pub fn refresh_devices(&self) -> Result<HelperRequest> {
        if self.channels.is_some() && (self.subscriptions.usbredir || self.subscriptions.smartcard)
        {
            Ok(HelperRequest::ListNativeDevices)
        } else {
            Err(DeviceError::Unavailable)
        }
    }
    /// The caller supplies both the selected physical device and the advertised channel.
    pub fn redirect_usb(
        &self,
        channel_id: u8,
        device: &HelperUsbDeviceIdentity,
    ) -> Result<HelperRequest> {
        if !self.subscriptions.usbredir
            || !self.usb.contains(device)
            || !self
                .channels
                .as_ref()
                .is_some_and(|c| c.usbredir_channel_ids.contains(&channel_id))
        {
            return Err(DeviceError::Unavailable);
        }
        Ok(HelperRequest::StartUsbRedirection {
            channel_id,
            device: device.clone(),
        })
    }
    pub fn release_usb(&self, channel_id: u8) -> Result<HelperRequest> {
        if !self.subscriptions.usbredir
            || !self
                .channels
                .as_ref()
                .is_some_and(|c| c.usbredir_channel_ids.contains(&channel_id))
        {
            return Err(DeviceError::Unavailable);
        }
        Ok(HelperRequest::StopUsbRedirection { channel_id })
    }
    pub fn software_smartcard(
        &self,
        channel_id: u8,
        database: std::path::PathBuf,
        certificates: [String; 3],
    ) -> Result<HelperRequest> {
        if !self.subscriptions.smartcard
            || !self
                .channels
                .as_ref()
                .is_some_and(|c| c.smartcard_channel_ids.contains(&channel_id))
        {
            return Err(DeviceError::Unavailable);
        }
        Ok(HelperRequest::StartSoftwareSmartcard {
            channel_id,
            database,
            certificates,
        })
    }
    pub fn redirect_smartcard(&self, channel_id: u8, reader: &str) -> Result<HelperRequest> {
        if !self.subscriptions.smartcard
            || !self.readers.iter().any(|r| r == reader)
            || !self
                .channels
                .as_ref()
                .is_some_and(|c| c.smartcard_channel_ids.contains(&channel_id))
        {
            return Err(DeviceError::Unavailable);
        }
        Ok(HelperRequest::StartSmartcardRedirection {
            channel_id,
            display_name: reader.to_owned(),
        })
    }

    /// Forward a returned request on this connection only. Device errors need not close the desktop.
    pub fn handle(&mut self, event: &HelperEvent) -> Result<Option<HelperRequest>> {
        use HelperEvent::*;
        match event {
            Status {
                status:
                    HelperStatus::Connecting
                    | HelperStatus::Closing
                    | HelperStatus::Disconnected
                    | HelperStatus::Failed,
                ..
            } => self.reset(),
            Connected { capabilities, .. } => {
                self.reset();
                self.channels = Some(capabilities.clone());
                if (self.subscriptions.usbredir && !capabilities.usbredir_channel_ids.is_empty())
                    || (self.subscriptions.smartcard
                        && !capabilities.smartcard_channel_ids.is_empty())
                {
                    return Ok(Some(HelperRequest::WatchNativeDevices {
                        auto_redirect_filter: None,
                    }));
                }
            }
            NativeDevices {
                usb_devices,
                smartcard_readers,
                ..
            } if self.channels.is_some() => {
                if self.subscriptions.usbredir {
                    self.usb.clone_from(usb_devices);
                }
                if self.subscriptions.smartcard {
                    self.readers.clone_from(smartcard_readers);
                }
            }
            PlaybackState {
                channel_id,
                connection_generation,
                stream_generation,
                state,
                channels,
                sample_rate_hz,
                ..
            } if self.subscriptions.playback
                && self
                    .channels
                    .as_ref()
                    .is_some_and(|c| c.playback_channel_ids.contains(channel_id)) =>
            {
                if *state == HelperPlaybackStateKind::Started {
                    let generation = (
                        *connection_generation,
                        stream_generation.ok_or(DeviceError::Format)?,
                    );
                    let format = Format::new(
                        channels.ok_or(DeviceError::Format)?,
                        sample_rate_hz.ok_or(DeviceError::Format)?,
                    )?;
                    if self
                        .playback
                        .get(channel_id)
                        .is_some_and(|s| s.generation == generation && s.format == format)
                    {
                        return Ok(None);
                    }
                    self.playback.remove(channel_id);
                    let stream = LocalStream::open(false, format, generation)?;
                    if let Some((gain, mute)) = self.gains.get(&(false, *channel_id)) {
                        stream.settings(gain, *mute);
                    }
                    stream.start()?;
                    self.playback.insert(*channel_id, stream);
                } else {
                    self.playback.remove(channel_id);
                }
            }
            PlaybackData {
                channel_id,
                stream_generation,
                pcm_s16le,
                timestamp_ms,
                discontinuity,
                channels,
                sample_rate_hz,
                ..
            } => {
                if let Some(s) = self.playback.get(channel_id)
                    && s.generation.1 == *stream_generation
                {
                    if s.format != Format::new(*channels, *sample_rate_hz)? {
                        return Err(DeviceError::Format);
                    }
                    s.playback(pcm_s16le, *timestamp_ms, *discontinuity)?;
                }
            }
            PlaybackSettings {
                channel_id,
                volumes,
                muted,
                ..
            } => {
                if self.subscriptions.playback {
                    self.gains
                        .insert((false, *channel_id), (volumes.clone(), *muted));
                }
                if let Some(s) = self.playback.get(channel_id) {
                    s.settings(volumes, *muted);
                }
            }
            RecordSettings {
                channel_id,
                volumes,
                muted,
            } => {
                if self.subscriptions.record {
                    self.gains
                        .insert((true, *channel_id), (volumes.clone(), *muted));
                }
                if let Some(s) = self.capture.get(channel_id) {
                    s.stream.settings(volumes, *muted);
                }
            }
            RecordState {
                connection_generation,
                stream_generation,
                channel_id,
                state,
                channels,
                sample_rate_hz,
                start_timestamp_ms,
                ..
            } if self.subscriptions.record
                && self
                    .channels
                    .as_ref()
                    .is_some_and(|c| c.record_channel_ids.contains(channel_id)) =>
            {
                let generation = (*connection_generation, *stream_generation);
                match state {
                    HelperRecordStateKind::StartRequested => {
                        if self
                            .capture
                            .get(channel_id)
                            .is_some_and(|s| s.stream.generation == generation)
                        {
                            return Ok(None);
                        }
                        self.capture.remove(channel_id);
                        let format = Format::new(
                            channels.ok_or(DeviceError::Format)?,
                            sample_rate_hz.ok_or(DeviceError::Format)?,
                        )?;
                        let stream = LocalStream::open(true, format, generation)?;
                        if let Some((gain, mute)) = self.gains.get(&(true, *channel_id)) {
                            stream.settings(gain, *mute);
                        }
                        self.capture.insert(
                            *channel_id,
                            Capture {
                                stream,
                                start: None,
                                frames: 0,
                            },
                        );
                        return Ok(Some(HelperRequest::RecordBegin {
                            channel_id: *channel_id,
                        }));
                    }
                    HelperRecordStateKind::Recording => {
                        if let Some(c) = self.capture.get_mut(channel_id)
                            && c.stream.generation == generation
                            && c.start.is_none()
                        {
                            let timestamp = start_timestamp_ms.ok_or(DeviceError::Format)?;
                            c.stream.start()?;
                            c.start = Some(timestamp);
                        }
                    }
                    _ => {
                        self.capture.remove(channel_id);
                    }
                }
            }
            _ => {}
        }
        Ok(None)
    }

    /// Schedule stream video against samples actually submitted to the speaker.
    /// Canvas updates, underruns and unrelated connection generations are immediately presentable.
    pub fn presentation_deadline(&self, event: &HelperEvent) -> std::time::Instant {
        let now = std::time::Instant::now();
        if let HelperEvent::Frame {
            connection_generation,
            multimedia_time: Some(pts),
            ..
        } = event
        {
            return self
                .playback
                .iter()
                .filter(|(_, s)| s.generation.0 == *connection_generation)
                .filter_map(|(id, s)| s.deadline(*pts, now).map(|d| (id, d)))
                .min_by_key(|(id, _)| *id)
                .map_or(now, |(_, d)| d);
        }
        now
    }

    /// Drain on the plugin's media tick (typically 10–20 ms), outside the audio callback.
    pub fn take_recording(&mut self) -> Result<Vec<HelperRequest>> {
        let mut requests = vec![];
        for (&channel_id, c) in &mut self.capture {
            let Some(base) = c.start else { continue };
            let bytes = c.stream.recorded()?;
            if !bytes.is_empty() {
                let f = c.stream.format;
                let timestamp_ms = base.wrapping_add((c.frames * 1000 / u64::from(f.rate)) as u32);
                c.frames += (bytes.len() / (2 * f.channels)) as u64;
                requests.push(HelperRequest::RecordData {
                    channel_id,
                    timestamp_ms,
                    pcm_s16le: bytes,
                });
            }
        }
        Ok(requests)
    }
}
