# Local devices for a SPICE plugin

Use one `ConnectionDevices` per helper process. The helper owns the SPICE channels, libusb and PC/SC. This crate owns local speaker/microphone streams and translates explicit device selections into helper requests. It does not start a process or depend on OxideTerm.

1. Set `options.subscriptions` from the user's connection settings, and pass the **same** four switches to `ConnectionDevices::new`. Send the usual Hello and Connect.
2. For each decoded helper event, call `devices.handle(&event)?`. When it returns a request, write it to the same helper. Keep delivering non-device events (including frames) to the viewer. Surface device errors without tearing down the desktop.
3. On a 10–20 ms media timer, drain `devices.take_recording()?` and send each request through the connection's existing IPC writer. Playback uses the default output, capture the default input; host format and sample rate are converted to/from interleaved guest PCM. On macOS, the embedding application needs its normal microphone usage description and permission.
4. The first Connected event requests device discovery only for subscribed, available USB/reader channels. Present `usb_devices()` and `smartcard_readers()` with the corresponding IDs in `Connected.capabilities`. On user selection send `redirect_usb(channel_id, device)?` or `redirect_smartcard(channel_id, reader)?`. The inventory updates on hotplug. Send `release_usb(channel_id)?` to free a slot, or `watch_usb(Some(rules))?` to apply a locally approved auto-attach filter to future devices. Subscription alone never claims a physical device.
5. On EOF, cancellation, or tab closure, stop the timer, drop the device owner, and close the helper. Audio buffers, device lists and captures are not shared across connections. For software CAC cards, `software_smartcard` selects an NSS database and three nicknames instead of a physical reader.

Schedule video frames at `devices.presentation_deadline(&event)` on the render loop; continue reading helper events while waiting.

Build on Linux with the ALSA development headers (`libasound2-dev` on Debian/Ubuntu). Building only the helper does not require ALSA.
