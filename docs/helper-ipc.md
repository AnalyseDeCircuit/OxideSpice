# OxideSpice helper IPC

[English](helper-ipc.md) · [简体中文](helper-ipc.zh-CN.md)

`oxide-spice-helper --stdio` owns one SPICE session. The parent writes requests to stdin and reads
events from stdout. Diagnostic text is written only to stderr. The contract contains SPICE domain
types and has no dependency on a UI framework or application-specific host types.

The first request must be `Hello`, which contains no credentials. The helper writes and flushes a
`HelloAck` before its input reader is allowed to read `Connect`. An incompatible IPC version,
duplicate requirement, or missing compiled capability terminates the process without reading a
Ticket or SASL credential. Direct `Connect` as the first request is invalid. EOF or `Close` begins
orderly shutdown. The helper then stops native integrations, shuts down every SPICE channel task,
emits `closing` and `disconnected` statuses, drains the event writer, and exits.

## Framing and limits

Ordinary messages are one UTF-8 JSON object followed by `\n`. Field and variant names use camel
case. A JSON line is limited to 1 MiB. Large frame, cursor, clipboard, and PCM values use a JSON
header followed immediately by exactly `payloadLen` raw bytes; there is no separator after the
payload. A binary payload is limited to 256 MiB. Readers must consume the declared byte count before
reading the next JSON line.

`FrameBinary` and `CursorBinary` carry tightly packed RGBA8 pixels. Their payload length must equal
`width * height * 4`. Playback and Record samples are interleaved signed 16-bit little-endian PCM.
The codec rejects arithmetic overflow, oversized values, truncated payloads, and metadata/payload
length mismatches.

Passwords and Tickets are redacted from Rust debug output and their owned allocations are cleared
when dropped. TLS validates caller-supplied DER trust anchors and either a DNS name or the complete certificate subject. SASL accepts
GSSAPI or password credentials. GSSAPI uses MIT/Heimdal on Linux, the system GSS framework on
macOS, and native SSPI Kerberos on Windows.

## Proxmox virt-viewer files

Pass the contents of a freshly downloaded `.vv` to `HelperConnectOptions::from_proxmox_vv`. Keep the file and input buffer private: both the routing ticket and the guest password are transient. The result is an ordinary Connect request after Hello. Each SPICE channel opens its own HTTP CONNECT to the proxy, using the opaque `host` ticket and `tls-port` as its destination. TLS authenticates the node using the supplied CA and full `host-subject`, before sending the guest password. A new proxy destination requires a fresh ticket; migration never falls back to a direct connection.

For other SPICE files, use `ViewerFile::parse`. It separates connection settings from title, fullscreen, hotkeys and device preferences. Parsing never grants USB or smartcard access. Without an embedded CA, TLS uses system roots. Channels listed in `disable-channels` are not linked, even if requested in subscriptions. Main and Display are required; disabling either or requesting an unsupported cipher policy is an error.

### Mixed plain/TLS servers

Use `endpoint: {"type":"channelPorts","host":"vm.example","port":5900,"tlsPort":5901,"secureChannels":["main","inputs"]}` and the usual verified `transportSecurity` (`tls` or `tlsSubject`). Listed channel families always use the TLS port; the others use the plain port. A TLS error fails that link without retrying it in clear. Channel names are `main`, `display`, `inputs`, `cursor`, `playback`, `record`, `tunnel`, `smartcard`, `usbredir`, `port`, and `webdav`. Keep the existing TCP/TLS or Proxmox endpoint for all-TLS sessions.

### Authorizing a proxy migration

Set `options.requestMigrationTickets = true` on the initial proxy connection. On `migrationTicketRequired`, use the request ID and destination hint to obtain fresh connection details for the **same VM** from your trusted management service. Reply within 30 seconds with `migrationTicket` carrying the same `requestId` and `target` (endpoint, transportSecurity, guest ticket). In Rust, `HelperMigrationTarget::from_proxmox_vv` constructs this payload from the newly issued file. Send `"target":null` to decline. Late or duplicate replies cannot authorize another attempt. Each destination channel uses the new proxy route, guest ticket and TLS verification; none retries the original ticket or a direct connection. A failed preconnect is reported to the source; if the source has already ordered a host switch, failure ends the session.

Rust library callers can instead implement `ProxyMigrationTickets::request` and set `ConnectOptions::proxy_migration_tickets`. Return promptly, then send the target on the supplied one-shot sender; dropping it declines. No management credentials are passed to the helper.

The default writer and Unix scanout sender use the v0.1.4 representation. To opt in, set `hello.compact_wire = true`, then pass `ack.wire_encoding(&hello)?` to `write_request_with_encoding`. An older peer omits the extension and continues with integer arrays and JSON scanout. Only an acknowledged offer uses compact hex/base64 and binary scanout.

## Connection sequence

A host that requires the complete helper starts with:

```json
{"type":"hello","hello":{"protocolVersion":1,"requiredCapabilities":["core-session","tls","sasl-password","sasl-gssapi","display-canvas","composite-pixman","audio-raw","audio-opus","video-mjpeg","video-vp8","video-vp9","video-h264","video-h265","clipboard","file-transfer","web-dav","usb-redir","smartcard","multi-display","playback","record","port"]}}
```

The first event is `helloAck`. Its `compatible` field must be true, and its protocol version and
capability list must be checked before the host sends the following `Connect` request. `helperVersion`
and `target` identify the launched binary. A rejected acknowledgement includes a typed reason.

A plain TCP `Connect` then uses:

```json
{"type":"connect","options":{"endpoint":{"type":"tcp","host":"127.0.0.1","port":5900},"ticket":"","transportSecurity":{"type":"plain"},"sasl":null}}
```

To subscribe to optional channels for this connection, add a `subscriptions` object inside `options`. For example, `"subscriptions":{"playback":true,"record":false,"usbredir":true,"smartcard":false}` requests playback and USB redirection only. Omitted flags default to false; omitting the object keeps all four off, as in v0.1.3. These flags are set at connect time. Use the channel IDs in `connected` for the channels the server actually offers. Subscribing does not start microphone capture or attach a USB device or reader. A helper built without a requested USB or smartcard backend rejects the connection as a configuration error.

The helper emits `connecting`, then either a categorized `error` and `failed`, or these successful
events in order:

1. `connected`, including the session id and discovered Inputs, Cursor, Agent, Playback, Record,
   Port, USBredir, Smartcard, and WebDAV channel capabilities. Inputs also reports whether raw
   scan codes were negotiated.
2. `serverIdentity`, containing the optional server name and UUID.
3. `status` with `connected`.

Display topology and framebuffer events can follow immediately. Mouse-mode and keyboard-modifier
events tell the host whether to send absolute or relative pointer input and synchronize lock keys.
A frame includes connection and
graphics generations so the host can discard stale work across reset or migration. Dirty regions
are normally delivered without copying the full surface. Under backpressure, the helper merges pending dirty regions on the same surface. A required full refresh or a large merged region uses a full snapshot.

Cursor shape bytes are sent only when the cursor epoch or shape id changes. Clipboard transfers use
selection and format values rather than assuming UTF-8 text. Guest clipboard requests carry a
request id which must be returned by `ClipboardProvideBinary`. Agent readiness and negotiated
features, guest audio-volume changes, and graphics-device mappings have structured events;
`SyncAgentAudioVolume` carries the reverse volume update. Playback packets include stream
generation, sequence, timestamp, format, and discontinuity state. Playback and Record state plus
volume, mute, and Playback latency use separate latest-state events. Record input is sent with
`RecordDataBinary` after `RecordBegin` and the corresponding `recordState` event.

Outgoing Agent file transfer is host-streamed and does not grant filesystem authority. The host
starts a transfer with its own unique `transferId`, sends at most 64 KiB per
`FileTransferDataBinary`, and may finish or cancel it. `fileTransferState` reports accepted bytes,
terminal state, and structured guest failure details. The helper owns the guest transfer id and a
four-command bounded queue; at most eight transfers are active. A non-empty transfer can complete
after its declared final chunk, while `FileTransferFinish` is required to send a zero-length file.

## Native authority

Native integrations are opt-in after `connected`, because their server-assigned channel ids do not
exist before channel discovery.

Ordinary SPICE Port channels do not grant local device or filesystem access, so the helper starts
a bounded byte bridge for each one automatically. `portState`, `PortDataBinary`, and `portBreak`
carry server-to-host state and data; `PortWriteBinary` and `PortBreak` carry the reverse direction.
The 256 KiB SPICE Port message bound is enforced before allocating a declared binary payload.

- `ListNativeDevices` returns `nativeDevices` with libusb identities and PC/SC display names. Its
  independent `usbStatus` and `smartcardStatus` fields report `available` or a structured
  `unavailable` reason, so a missing PC/SC service does not hide USB results.
- `StartWebDav` grants one advertised WebDAV channel access to one local directory and explicitly
  selects read-only or read-write methods.
- `StartUsbRedirection` pairs one advertised USBredir channel with one enumerated bus/address and
  vendor/product identity.
- `StartSmartcardRedirection` pairs one advertised Smartcard channel with one enumerated PC/SC
  reader name.

An unknown, duplicate, or already active channel id produces an error rather than selecting a
default device. Unconfigured channels retain transport ownership but receive no filesystem or
physical-device authority. Native work is bounded to 64 concurrent helper tasks and is cancelled
with the session.

Use `watchNativeDevices` for an initial inventory and subsequent changes. USB uses hotplug notifications when available; smartcard readers and USB backends without hotplug are polled once per second. Supply `autoRedirectFilter` after local approval: each ordered rule is `class,vendor,product,version,allow`, separated by `|`; unmatched devices are denied. Auto-attach applies to newly observed devices, not the initial list; composite devices must pass the interface checks. `stopUsbRedirection` releases a device without closing the session. On Windows set `OXIDE_SPICE_USB_BACKEND=usbdk` for an installed UsbDk driver. On Linux set `OXIDE_SPICE_USB_ACL_HELPER` to the absolute path of the distribution's spice-gtk PolicyKit helper if manual selections should prompt for access. Auto-attach never prompts.

For a software CAC card, build `native/softcard` with CMake and libcacard development files. Install `oxide-spice-softcard` beside the helper. Send `startSoftwareSmartcard` with the offered channel ID, absolute path to an NSS SQL database and three certificate nicknames. Each connection gets its own companion process. Only APDUs cross the SPICE connection; private keys stay local. Physical readers still use PC/SC.

## Local GPU and media

1. On Linux, call `scanout::Receiver::bind()` before connecting. Send `{"type":"unixScanout","path":"/path/to/spice.sock","receiver":"/path/from/receiver"}` as the endpoint.
2. Receive a draw and owned plane descriptors with `recv()`. On the rendering thread, import them with `oxide_scanout_import` (the optional `native/scanout` CMake library), then bind the EGL image to the viewer's texture. Respect the orientation and dirty rectangle.
3. After GPU work finishes, send `{"type":"glDrawDone","frameId":N}` on stdio. Release the image and descriptors when no longer in use. Only one draw is outstanding; an unexpected acknowledgement is rejected and a timeout stops the bridge.

Build the helper with `--features video-gstreamer` to try installed hardware decoders first. This requires GStreamer app/video development libraries and matching runtime plugins and drivers. Decoded video still uses RGBA canvas updates. When playing audio, use `ConnectionDevices::presentation_deadline(&event)` to schedule frames on the render loop without blocking IPC.
