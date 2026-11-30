use crate::{event_writer::EventSender, runtime::build_connect_options};
use oxide_spice_client::{
    ClientError, ConnectionEndpoint, MigrationDestination, MigrationTlsConfiguration,
    ProxyMigrationTarget, ProxyMigrationTickets, TransportSecurity,
};
use oxide_spice_helper_protocol::{HelperConnectOptions, HelperEvent, HelperMigrationTarget};
use std::{fmt, sync::Mutex};
use tokio::sync::oneshot;

pub(crate) struct TicketBroker {
    events: EventSender,
    state: Mutex<BrokerState>,
}
#[derive(Default)]
struct BrokerState {
    input_closed: bool,
    pending: Option<(u64, oneshot::Sender<ProxyMigrationTarget>)>,
}

impl fmt::Debug for TicketBroker {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("TicketBroker").finish_non_exhaustive()
    }
}
impl TicketBroker {
    pub fn new(events: EventSender) -> Self {
        Self {
            events,
            state: Mutex::default(),
        }
    }
    pub fn close_input(&self) {
        let mut state = self.state.lock().unwrap();
        state.input_closed = true;
        state.pending.take();
    }
    pub fn complete(
        &self,
        id: u64,
        target: Option<HelperMigrationTarget>,
    ) -> Result<(), &'static str> {
        let reply = {
            let mut state = self.state.lock().unwrap();
            let pending = &mut state.pending;
            if !pending
                .as_ref()
                .is_some_and(|(expected, tx)| *expected == id && !tx.is_closed())
            {
                return Err("stale or unknown migration ticket request");
            }
            pending.take().unwrap().1
        };
        let Some(target) = target else {
            return Ok(());
        };
        let options = build_connect_options(HelperConnectOptions {
            endpoint: target.endpoint,
            ticket: target.ticket,
            transport_security: target.transport_security,
            request_migration_tickets: false,
            sasl: None,
            subscriptions: Default::default(),
            max_clipboard_bytes: None,
            tls_ciphers: None,
        })
        .map_err(|_| "invalid migration target TLS configuration")?;
        let ConnectionEndpoint::HttpConnect {
            proxy_host,
            proxy_port,
            target: routing_ticket,
            tls_port,
        } = options.endpoint
        else {
            return Err("proxy migration requires a new HTTP CONNECT route");
        };
        let TransportSecurity::Tls {
            server_name,
            client_config,
        } = options.transport_security
        else {
            return Err("proxy migration requires a verified TLS target");
        };
        reply
            .send(ProxyMigrationTarget {
                proxy_host,
                proxy_port,
                routing_ticket,
                tls_port,
                ticket: options.ticket,
                tls: MigrationTlsConfiguration {
                    server_name,
                    client_config,
                },
            })
            .map_err(|_| "migration ticket request expired")
    }
}
impl ProxyMigrationTickets for TicketBroker {
    fn request(
        &self,
        id: u64,
        d: &MigrationDestination,
        reply: oneshot::Sender<ProxyMigrationTarget>,
    ) -> Result<(), ClientError> {
        let mut state = self.state.lock().unwrap();
        if state.input_closed {
            return Err(ClientError::Cancelled);
        }
        let pending = &mut state.pending;
        if pending.as_ref().is_some_and(|(_, tx)| !tx.is_closed()) {
            return Err(ClientError::Configuration(
                "migration ticket request already pending",
            ));
        }
        *pending = Some((id, reply));
        if self
            .events
            .send_control(HelperEvent::MigrationTicketRequired {
                request_id: id,
                host: d.host.clone(),
                port: d.port,
                tls_port: d.secure_port,
                host_subject: d.certificate_subject.clone(),
            })
            .is_err()
        {
            pending.take();
            return Err(ClientError::TaskTerminated);
        }
        Ok(())
    }
}
