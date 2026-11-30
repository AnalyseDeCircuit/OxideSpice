//! Process boundary that owns stdin decoding and stdout event serialization.

use std::io::{self, BufReader};

use tokio::sync::mpsc;

use crate::build_info::helper_build_info;
use crate::event_writer::EventWriter;
use crate::runtime::{HelperRuntimeError, run_helper};
use oxide_spice_helper_protocol::{
    HelperErrorCategory, HelperEvent, HelperIpcError, HelperRequest, ServerHandshake, WireEncoding,
    read_initial_hello, read_request,
};

const REQUEST_QUEUE_CAPACITY: usize = 128;

#[derive(Debug, thiserror::Error)]
pub enum HelperProcessError {
    #[error("helper runtime failed: {0}")]
    Runtime(#[from] HelperRuntimeError),
    #[error("helper IPC failed: {0}")]
    Ipc(#[from] HelperIpcError),
    #[error("helper process I/O failed: {0}")]
    Io(#[from] std::io::Error),
}

/// Runs the full helper runtime in-process over typed Rust channels without
/// spawning a child process or encoding/decoding JSON stdio frames.
///
/// Rust host adapters (such as an OxideTerm plugin binary) can link
/// `oxide-spice-helper` as a library and call this directly instead of piping
/// through a second helper subprocess.
pub async fn run_in_process(
    mut incoming_requests: mpsc::Receiver<HelperRequest>,
    outgoing_events: mpsc::Sender<HelperEvent>,
) -> Result<(), HelperProcessError> {
    let Some(first) = incoming_requests.recv().await else {
        return Ok(());
    };
    let HelperRequest::Hello { hello } = first else {
        outgoing_events
            .send(HelperEvent::Error {
                category: HelperErrorCategory::Protocol,
                message: HelperIpcError::ExpectedHello.to_string(),
            })
            .await
            .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?;
        return Ok(());
    };
    let ack = ServerHandshake::new(helper_build_info()).negotiate(hello.clone());
    let encoding = ack.wire_encoding(&hello);
    outgoing_events
        .send(HelperEvent::HelloAck {
            acknowledgement: ack,
        })
        .await
        .map_err(|_| io::Error::from(io::ErrorKind::BrokenPipe))?;
    let Ok(encoding) = encoding else {
        return Ok(());
    };
    let (events, forward_events) = EventWriter::channel(outgoing_events);
    let (request_sender, request_receiver) = mpsc::channel(REQUEST_QUEUE_CAPACITY);
    #[cfg(feature = "tls-ring")]
    let migration = std::sync::Arc::new(crate::migration::TicketBroker::new(events.clone()));
    #[cfg(feature = "tls-ring")]
    let router_migration = migration.clone();
    let router_events = events.clone();

    let router = async move {
        while let Some(request) = incoming_requests.recv().await {
            #[cfg(feature = "tls-ring")]
            if let HelperRequest::MigrationTicket { request_id, target } = request {
                if let Err(message) = router_migration.complete(request_id, target) {
                    let _ = router_events.send_control(HelperEvent::Error {
                        category: HelperErrorCategory::Configuration,
                        message: message.into(),
                    });
                }
                continue;
            }
            let close = matches!(request, HelperRequest::Close);
            #[cfg(feature = "tls-ring")]
            if close {
                router_migration.close_input();
            }
            if request_sender.send(request).await.is_err() {
                break;
            }
            if close {
                break;
            }
        }
        #[cfg(feature = "tls-ring")]
        router_migration.close_input();
    };

    let session = async {
        let runtime = run_helper(
            request_receiver,
            events.clone(),
            encoding,
            #[cfg(feature = "tls-ring")]
            migration,
        );
        tokio::pin!(runtime);
        let result = tokio::select! {
            result=&mut runtime=>result,
            ()=router=>runtime.await,
        };
        events.close()?;
        Ok::<_, HelperIpcError>(result)
    };
    let (result, ()) = tokio::try_join!(session, forward_events)?;
    result?;
    Ok(())
}

pub async fn run_stdio() -> Result<(), HelperProcessError> {
    let event_writer = EventWriter::stdio()?;
    let events = event_writer.sender();
    let (request_sender, request_receiver) = mpsc::channel(REQUEST_QUEUE_CAPACITY);
    #[cfg(feature = "tls-ring")]
    let migration = std::sync::Arc::new(crate::migration::TicketBroker::new(events.clone()));
    #[cfg(feature = "tls-ring")]
    let reader_migration = migration.clone();
    let reader_events = events.clone();
    let (mode_tx, mode_rx) = tokio::sync::oneshot::channel();
    let _reader = std::thread::Builder::new()
        .name("oxide-spice-request-reader".to_owned())
        .spawn(move || {
            read_stdin_requests(
                request_sender,
                reader_events,
                mode_tx,
                #[cfg(feature = "tls-ring")]
                &reader_migration,
            );
            #[cfg(feature = "tls-ring")]
            reader_migration.close_input();
        })?;
    let runtime_result = run_helper(
        request_receiver,
        events,
        mode_rx.await.unwrap_or_default(),
        #[cfg(feature = "tls-ring")]
        migration,
    )
    .await;
    event_writer.finish()?;
    runtime_result?;
    Ok(())
}

fn read_stdin_requests(
    sender: mpsc::Sender<HelperRequest>,
    events: crate::event_writer::EventSender,
    mode: tokio::sync::oneshot::Sender<WireEncoding>,
    #[cfg(feature = "tls-ring")] migration: &crate::migration::TicketBroker,
) {
    let stdin = io::stdin();
    // A one-byte pre-handshake buffer prevents read-ahead into a pipelined Connect body.
    let mut hello_reader = BufReader::with_capacity(1, stdin.lock());
    let hello = match read_initial_hello(&mut hello_reader) {
        Ok(Some(hello)) => hello,
        Ok(None) => return,
        Err(error) => {
            let _ = events.send_control(HelperEvent::Error {
                category: HelperErrorCategory::Protocol,
                message: error.to_string(),
            });
            return;
        }
    };
    let acknowledgement = ServerHandshake::new(helper_build_info()).negotiate(hello.clone());
    let encoding = acknowledgement.wire_encoding(&hello);
    if events
        .send_barrier(HelperEvent::HelloAck { acknowledgement })
        .is_err()
    {
        return;
    }
    let Ok(encoding) = encoding else {
        return;
    };
    if mode.send(encoding).is_err() {
        return;
    }
    let mut reader = BufReader::new(hello_reader.into_inner());
    loop {
        let request = match read_request(&mut reader) {
            Ok(Some(request)) => request,
            Ok(None) => return,
            Err(error) => {
                let _ = events.send_control(HelperEvent::Error {
                    category: HelperErrorCategory::Protocol,
                    message: error.to_string(),
                });
                return;
            }
        };
        #[cfg(feature = "tls-ring")]
        if let HelperRequest::MigrationTicket { request_id, target } = request {
            if let Err(message) = migration.complete(request_id, target) {
                let _ = events.send_control(HelperEvent::Error {
                    category: HelperErrorCategory::Configuration,
                    message: message.into(),
                });
            }
            continue;
        }
        let close = matches!(request, HelperRequest::Close);
        #[cfg(feature = "tls-ring")]
        if close {
            migration.close_input();
        }
        if sender.blocking_send(request).is_err() {
            return;
        }
        if close {
            return;
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use oxide_spice_helper_protocol::{HELPER_IPC_PROTOCOL_VERSION, HelperHello};

    #[tokio::test]
    async fn in_process_helper_completes_hello_handshake_and_closes_cleanly() {
        let (req_tx, req_rx) = mpsc::channel(8);
        let (evt_tx, mut evt_rx) = mpsc::channel(8);
        let task = tokio::spawn(run_in_process(req_rx, evt_tx));

        req_tx
            .send(HelperRequest::Hello {
                hello: HelperHello {
                    protocol_version: HELPER_IPC_PROTOCOL_VERSION,
                    required_capabilities: vec![],
                    compact_wire: false,
                },
            })
            .await
            .expect("send hello");
        let ack = evt_rx.recv().await.expect("receive helloAck");
        assert!(matches!(
            ack,
            HelperEvent::HelloAck { acknowledgement } if acknowledgement.compatible
        ));

        req_tx.send(HelperRequest::Close).await.expect("send close");
        // The caller can keep the request channel open after Close.
        task.await
            .expect("join in-process helper")
            .expect("in-process helper exits cleanly");
    }
    #[tokio::test]
    async fn rejects_unnegotiated_connect_and_returns_after_runtime_failure() {
        use tokio::time::{Duration, timeout};
        let invalid_connect = || {
            read_request(&mut std::io::Cursor::new(b"{\"type\":\"connect\",\"options\":{\"endpoint\":{\"type\":\"tcp\",\"host\":\"unused\",\"port\":1},\"ticket\":\"private-ticket\",\"requestMigrationTickets\":true}}\n")).unwrap().unwrap()
        };
        for negotiated in [false, true] {
            let (req, rx) = mpsc::channel(3);
            let (tx, mut events) = mpsc::channel(1);
            let task = tokio::spawn(run_in_process(rx, tx));
            if negotiated {
                req.send(HelperRequest::Hello {
                    hello: HelperHello::current(vec![]),
                })
                .await
                .unwrap();
            }
            req.send(invalid_connect()).await.unwrap();
            timeout(Duration::from_secs(3),async{
                if negotiated{
                    assert!(matches!(events.recv().await,Some(HelperEvent::HelloAck{acknowledgement}) if acknowledgement.compatible));
                    assert!(matches!(events.recv().await,Some(HelperEvent::Status{status:oxide_spice_helper_protocol::HelperStatus::Connecting,..})));
                }
                let Some(HelperEvent::Error{category,message})=events.recv().await else{panic!("missing error");};
                if negotiated{assert!(matches!(category,HelperErrorCategory::Configuration));}
                else{assert!(matches!(category,HelperErrorCategory::Protocol));assert_eq!(message,HelperIpcError::ExpectedHello.to_string());}
                while events.recv().await.is_some(){}
                task.await.unwrap().unwrap();assert!(req.is_closed());
            }).await.expect("helper must exit while the request sender is still held");
        }
    }
}
