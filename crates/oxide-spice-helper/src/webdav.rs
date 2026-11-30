//! Host-owned WebDAV filesystem service over the multiplexed SPICE WebDAV channel.
//!
//! Standard SPICE guests (`spice-webdavd` / `phodav`) multiplex independent HTTP/1
//! connections over `org.spice-space.webdav.0` using 10-byte little-endian frames:
//! `[client_id: i64 LE][size: u16 LE][payload: size bytes]`, where `size == 0`
//! signals EOF / close for `client_id`.

use std::collections::HashMap;
use std::convert::Infallible;
use std::path::PathBuf;

use dav_server::{DavHandler, DavMethodSet, fakels::FakeLs, localfs::LocalFs};
use hyper::{server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use oxide_spice_client::{PortChannel, PortInbound, PortSendError, PortState};
use oxide_spice_protocol::{ChannelType, MAX_PORT_DATA_BYTES};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::sync::mpsc;

/// Byte length of the SPICE WebDAV multiplexing header (`i64 LE` + `u16 LE`).
pub const WEBDAV_FRAME_HEADER_BYTES: usize = 10;
/// Maximum payload carried in one multiplexed WebDAV frame.
const MAX_WEBDAV_PAYLOAD_BYTES: usize = if MAX_PORT_DATA_BYTES > WEBDAV_FRAME_HEADER_BYTES {
    let port_limit = MAX_PORT_DATA_BYTES - WEBDAV_FRAME_HEADER_BYTES;
    if port_limit < u16::MAX as usize {
        port_limit
    } else {
        u16::MAX as usize
    }
} else {
    0
};
const MAX_WEBDAV_CLIENTS: usize = 64;
const CLIENT_INBOUND_QUEUE_CAPACITY: usize = 16;
const OUTBOUND_QUEUE_CAPACITY: usize = 64;
const CLIENT_DUPLEX_BUFFER_BYTES: usize = 64 * 1024;

/// Explicit host filesystem authority granted to one guest WebDAV channel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WebDavConfig {
    pub root: PathBuf,
    pub read_only: bool,
}

/// WebDAV service, filesystem, or SPICE transport failure.
#[derive(Debug, thiserror::Error)]
pub enum WebDavError {
    #[error("SPICE channel is not a WebDAV channel")]
    WrongChannelType,
    #[error("WebDAV root is not an accessible directory")]
    InvalidRoot,
    #[error("SPICE WebDAV transport failed: {0}")]
    Transport(#[from] PortSendError),
    #[error("WebDAV HTTP connection failed: {0}")]
    Http(String),
    #[error("WebDAV byte bridge failed: {0}")]
    Bridge(#[from] std::io::Error),
}

/// One complete multiplexed SPICE WebDAV frame.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct WebDavFrame {
    pub client_id: i64,
    pub payload: Vec<u8>,
}

/// Encodes one multiplexed SPICE WebDAV frame into wire bytes.
pub(crate) fn encode_webdav_frame(client_id: i64, payload: &[u8]) -> Vec<u8> {
    debug_assert!(payload.len() <= u16::MAX as usize);
    let len = u16::try_from(payload.len()).expect("WebDAV frame payload fits u16");
    let mut frame = Vec::with_capacity(WEBDAV_FRAME_HEADER_BYTES + payload.len());
    frame.extend_from_slice(&client_id.to_le_bytes());
    frame.extend_from_slice(&len.to_le_bytes());
    frame.extend_from_slice(payload);
    frame
}

/// Incremental decoder for multiplexed WebDAV frames split across arbitrary Port chunks.
#[derive(Debug, Default)]
pub(crate) struct WebDavDemuxDecoder {
    header: [u8; WEBDAV_FRAME_HEADER_BYTES],
    header_len: usize,
    active: Option<(i64, usize, Vec<u8>)>,
}

impl WebDavDemuxDecoder {
    pub(crate) fn reset(&mut self) {
        self.header_len = 0;
        self.active = None;
    }

    pub(crate) fn push_bytes(&mut self, mut input: &[u8], out: &mut Vec<WebDavFrame>) {
        while !input.is_empty() {
            if self.active.is_none() {
                let needed = WEBDAV_FRAME_HEADER_BYTES - self.header_len;
                let take = needed.min(input.len());
                self.header[self.header_len..self.header_len + take]
                    .copy_from_slice(&input[..take]);
                self.header_len += take;
                input = &input[take..];
                if self.header_len < WEBDAV_FRAME_HEADER_BYTES {
                    continue;
                }
                let client_id = i64::from_le_bytes(
                    self.header[..8]
                        .try_into()
                        .expect("8-byte WebDAV client_id"),
                );
                let size = usize::from(u16::from_le_bytes(
                    self.header[8..10]
                        .try_into()
                        .expect("2-byte WebDAV frame size"),
                ));
                self.header_len = 0;
                if size == 0 {
                    out.push(WebDavFrame {
                        client_id,
                        payload: Vec::new(),
                    });
                } else {
                    self.active = Some((client_id, size, Vec::with_capacity(size)));
                }
            } else if let Some((client_id, expected, mut payload)) = self.active.take() {
                let remaining = expected - payload.len();
                let take = remaining.min(input.len());
                payload.extend_from_slice(&input[..take]);
                input = &input[take..];
                if payload.len() == expected {
                    out.push(WebDavFrame { client_id, payload });
                } else {
                    self.active = Some((client_id, expected, payload));
                }
            }
        }
    }
}

enum OutboundFrame {
    Data {
        client_id: i64,
        instance_id: u64,
        bytes: Vec<u8>,
    },
    Close {
        client_id: i64,
        instance_id: u64,
    },
}

struct ActiveWebDavClient {
    instance_id: u64,
    inbound_tx: mpsc::Sender<Vec<u8>>,
}

/// Filters late outbound frames belonging to a retired connection instance when
/// the guest has already closed and reused the same `client_id`.
fn accept_outbound_frame(
    clients: &mut HashMap<i64, ActiveWebDavClient>,
    message: OutboundFrame,
) -> Option<(i64, Option<Vec<u8>>)> {
    match message {
        OutboundFrame::Data {
            client_id,
            instance_id,
            bytes,
        } => {
            if clients
                .get(&client_id)
                .is_some_and(|active| active.instance_id == instance_id)
            {
                Some((client_id, Some(bytes)))
            } else {
                None
            }
        }
        OutboundFrame::Close {
            client_id,
            instance_id,
        } => {
            if clients
                .get(&client_id)
                .is_some_and(|active| active.instance_id == instance_id)
            {
                clients.remove(&client_id);
                Some((client_id, None))
            } else {
                None
            }
        }
    }
}

/// Serves a caller-authorized directory over the multiplexed SPICE WebDAV channel.
pub async fn run_webdav(mut channel: PortChannel, config: WebDavConfig) -> Result<(), WebDavError> {
    if channel.channel_type() != ChannelType::WebDav {
        return Err(WebDavError::WrongChannelType);
    }
    let metadata = std::fs::metadata(&config.root).map_err(|_| WebDavError::InvalidRoot)?;
    if !metadata.is_dir() {
        return Err(WebDavError::InvalidRoot);
    }
    wait_until_open(&mut channel).await?;

    let handler = build_dav_handler(config);
    let (outbound_tx, mut outbound_rx) = mpsc::channel::<OutboundFrame>(OUTBOUND_QUEUE_CAPACITY);
    let mut clients: HashMap<i64, ActiveWebDavClient> = HashMap::new();
    let mut next_instance_id: u64 = 1;
    let mut decoder = WebDavDemuxDecoder::default();
    let mut frames = Vec::new();

    loop {
        tokio::select! {
            inbound = channel.next() => match inbound? {
                PortInbound::Data { bytes, discontinuity: false } => {
                    decoder.push_bytes(&bytes, &mut frames);
                    for frame in frames.drain(..) {
                        handle_inbound_frame(
                            frame,
                            &handler,
                            &outbound_tx,
                            &mut clients,
                            &mut next_instance_id,
                            &channel,
                        ).await?;
                    }
                }
                PortInbound::Data { discontinuity: true, .. } | PortInbound::Break => {
                    // Guest reset or closed the virtio-serial port: drop all
                    // active HTTP connections and reset demux framing state.
                    clients.clear();
                    decoder.reset();
                }
            },
            outbound = outbound_rx.recv() => {
                let Some(message) = outbound else {
                    break;
                };
                if let Some((client_id, payload)) = accept_outbound_frame(&mut clients, message) {
                    match payload {
                        Some(bytes) => {
                            for chunk in bytes.chunks(MAX_WEBDAV_PAYLOAD_BYTES) {
                                let encoded = encode_webdav_frame(client_id, chunk);
                                channel.write(&encoded).await?;
                            }
                        }
                        None => {
                            let encoded = encode_webdav_frame(client_id, &[]);
                            channel.write(&encoded).await?;
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

fn build_dav_handler(config: WebDavConfig) -> DavHandler {
    let methods = if config.read_only {
        DavMethodSet::WEBDAV_RO
    } else {
        DavMethodSet::WEBDAV_RW
    };
    DavHandler::builder()
        .filesystem(LocalFs::new(
            config.root,
            false,
            false,
            cfg!(target_os = "macos"),
        ))
        .locksystem(FakeLs::new())
        .methods(methods)
        .build_handler()
}

async fn handle_inbound_frame(
    frame: WebDavFrame,
    handler: &DavHandler,
    outbound_tx: &mpsc::Sender<OutboundFrame>,
    clients: &mut HashMap<i64, ActiveWebDavClient>,
    next_instance_id: &mut u64,
    channel: &PortChannel,
) -> Result<(), WebDavError> {
    if frame.payload.is_empty() {
        // Guest closed this multiplexed client connection.
        clients.remove(&frame.client_id);
        return Ok(());
    }

    if !clients.contains_key(&frame.client_id) {
        if clients.len() >= MAX_WEBDAV_CLIENTS {
            // Reject excess concurrent clients cleanly by signaling EOF.
            let close = encode_webdav_frame(frame.client_id, &[]);
            channel.write(&close).await?;
            return Ok(());
        }
        let instance_id = *next_instance_id;
        *next_instance_id = next_instance_id.wrapping_add(1).max(1);
        let inbound_tx = spawn_webdav_client(
            frame.client_id,
            instance_id,
            handler.clone(),
            outbound_tx.clone(),
        );
        clients.insert(
            frame.client_id,
            ActiveWebDavClient {
                instance_id,
                inbound_tx,
            },
        );
    }

    if let Some(active) = clients.get(&frame.client_id)
        && active.inbound_tx.send(frame.payload).await.is_err()
    {
        clients.remove(&frame.client_id);
    }
    Ok(())
}

fn spawn_webdav_client(
    client_id: i64,
    instance_id: u64,
    handler: DavHandler,
    outbound_tx: mpsc::Sender<OutboundFrame>,
) -> mpsc::Sender<Vec<u8>> {
    let (inbound_tx, mut inbound_rx) = mpsc::channel::<Vec<u8>>(CLIENT_INBOUND_QUEUE_CAPACITY);
    let (http_stream, bridge_stream) = tokio::io::duplex(CLIENT_DUPLEX_BUFFER_BYTES);
    let (mut bridge_read, mut bridge_write) = tokio::io::split(bridge_stream);

    tokio::spawn(async move {
        let http = http1::Builder::new().half_close(true).serve_connection(
            TokioIo::new(http_stream),
            service_fn(move |request| {
                let handler = handler.clone();
                async move { Ok::<_, Infallible>(handler.handle(request).await) }
            }),
        );
        let inbound_pump = async move {
            while let Some(bytes) = inbound_rx.recv().await {
                if bridge_write.write_all(&bytes).await.is_err() {
                    break;
                }
            }
            let _ = bridge_write.shutdown().await;
        };
        let outbound_pump = async {
            let mut buffer = vec![0u8; MAX_WEBDAV_PAYLOAD_BYTES];
            loop {
                match bridge_read.read(&mut buffer).await {
                    Ok(0) | Err(_) => break,
                    Ok(n) => {
                        if outbound_tx
                            .send(OutboundFrame::Data {
                                client_id,
                                instance_id,
                                bytes: buffer[..n].to_vec(),
                            })
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                }
            }
        };

        // Pump guest bytes independently so a server-initiated close (e.g.
        // `Connection: close`) finishes draining the HTTP response and emits
        // the zero-length close frame without waiting for the guest to close first.
        let inbound_task = tokio::spawn(inbound_pump);
        tokio::join!(
            async {
                let _ = http.await;
            },
            outbound_pump,
        );
        inbound_task.abort();
        let _ = outbound_tx
            .send(OutboundFrame::Close {
                client_id,
                instance_id,
            })
            .await;
    });

    inbound_tx
}

async fn wait_until_open(channel: &mut PortChannel) -> Result<(), WebDavError> {
    loop {
        match channel.state() {
            PortState::Ready { opened: true, .. } => return Ok(()),
            PortState::Closed { .. } => return Err(PortSendError::Closed.into()),
            PortState::AwaitingInit { .. } | PortState::Ready { opened: false, .. } => {
                channel.changed().await?;
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn demux_decoder_reassembles_split_headers_and_coalesced_frames() {
        let mut wire = Vec::new();
        wire.extend_from_slice(&encode_webdav_frame(42, b"GET / HTTP/1.1\r\n"));
        wire.extend_from_slice(&encode_webdav_frame(-7, b"abc"));
        wire.extend_from_slice(&encode_webdav_frame(42, &[]));

        let mut decoder = WebDavDemuxDecoder::default();
        let mut frames = Vec::new();
        // Feed 3 bytes at a time to exercise header and payload splits.
        for chunk in wire.chunks(3) {
            decoder.push_bytes(chunk, &mut frames);
        }

        assert_eq!(
            frames,
            vec![
                WebDavFrame {
                    client_id: 42,
                    payload: b"GET / HTTP/1.1\r\n".to_vec(),
                },
                WebDavFrame {
                    client_id: -7,
                    payload: b"abc".to_vec(),
                },
                WebDavFrame {
                    client_id: 42,
                    payload: Vec::new(),
                },
            ]
        );
    }

    #[tokio::test]
    async fn multiplexed_clients_serve_concurrent_http_requests_independently() {
        let dir =
            std::env::temp_dir().join(format!("oxide-spice-webdav-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        std::fs::write(dir.join("a.txt"), b"alpha").unwrap();
        std::fs::write(dir.join("b.txt"), b"bravo").unwrap();

        let handler = build_dav_handler(WebDavConfig {
            root: dir.clone(),
            read_only: true,
        });
        let (outbound_tx, mut outbound_rx) = mpsc::channel(OUTBOUND_QUEUE_CAPACITY);
        let client_a = spawn_webdav_client(101, 1, handler.clone(), outbound_tx.clone());
        let client_b = spawn_webdav_client(202, 2, handler, outbound_tx);

        client_a
            .send(b"GET /a.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".to_vec())
            .await
            .unwrap();
        client_b
            .send(b"GET /b.txt HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n".to_vec())
            .await
            .unwrap();

        // Keep both inbound senders open to verify the server proactively emits
        // zero-length close frames after `Connection: close` responses complete.
        let mut responses: HashMap<i64, Vec<u8>> = HashMap::new();
        let mut closed = 0;
        let finished = tokio::time::timeout(std::time::Duration::from_secs(5), async {
            while let Some(msg) = outbound_rx.recv().await {
                match msg {
                    OutboundFrame::Data {
                        client_id, bytes, ..
                    } => {
                        responses
                            .entry(client_id)
                            .or_default()
                            .extend_from_slice(&bytes);
                    }
                    OutboundFrame::Close { .. } => {
                        closed += 1;
                        if closed == 2 {
                            break;
                        }
                    }
                }
            }
        })
        .await;
        assert!(
            finished.is_ok(),
            "server did not emit close frames while inbound stayed open"
        );
        drop(client_a);
        drop(client_b);

        let resp_a = String::from_utf8(responses.remove(&101).unwrap()).unwrap();
        let resp_b = String::from_utf8(responses.remove(&202).unwrap()).unwrap();
        assert!(resp_a.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(resp_a.ends_with("alpha"));
        assert!(resp_b.starts_with("HTTP/1.1 200 OK\r\n"));
        assert!(resp_b.ends_with("bravo"));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn reused_client_id_ignores_late_data_and_close_from_retired_instance() {
        let mut clients: HashMap<i64, ActiveWebDavClient> = HashMap::new();
        let (tx_new, _rx_new) = mpsc::channel(1);
        // Simulate client_id=7 already closed and immediately reused by instance 2.
        clients.insert(
            7,
            ActiveWebDavClient {
                instance_id: 2,
                inbound_tx: tx_new,
            },
        );

        // Late Data and Close from retired instance 1 must be dropped without
        // removing or interfering with active instance 2.
        assert!(
            accept_outbound_frame(
                &mut clients,
                OutboundFrame::Data {
                    client_id: 7,
                    instance_id: 1,
                    bytes: b"stale".to_vec(),
                },
            )
            .is_none()
        );
        assert!(
            accept_outbound_frame(
                &mut clients,
                OutboundFrame::Close {
                    client_id: 7,
                    instance_id: 1,
                },
            )
            .is_none()
        );
        assert_eq!(clients.get(&7).map(|c| c.instance_id), Some(2));

        // Outbound Data and Close from active instance 2 succeed normally.
        assert_eq!(
            accept_outbound_frame(
                &mut clients,
                OutboundFrame::Data {
                    client_id: 7,
                    instance_id: 2,
                    bytes: b"fresh".to_vec(),
                },
            ),
            Some((7, Some(b"fresh".to_vec())))
        );
        assert_eq!(
            accept_outbound_frame(
                &mut clients,
                OutboundFrame::Close {
                    client_id: 7,
                    instance_id: 2,
                },
            ),
            Some((7, None))
        );
        assert!(!clients.contains_key(&7));
    }
}
