use crate::{HelperConnectOptions, HelperEndpoint, HelperSecret, HelperTransportSecurity};
use http::Uri;
use rustls_pki_types::{CertificateDer, pem::PemObject};
use std::collections::BTreeMap;

/// Identifies a field without exposing its contents (the host and password are tickets).
#[derive(Debug, thiserror::Error)]
#[error("invalid Proxmox virt-viewer configuration: {0}")]
pub struct ProxmoxConfigError(&'static str);

impl HelperConnectOptions {
    /// Reads the SPICE connection fields emitted by Proxmox. File lifetime belongs to the caller.
    pub fn from_proxmox_vv(input: &str) -> Result<Self, ProxmoxConfigError> {
        if input.len() > 1024 * 1024 {
            return Err(ProxmoxConfigError("file too large"));
        }
        let mut fields = BTreeMap::new();
        let mut section = false;
        for line in input.lines().map(str::trim) {
            if line.starts_with('[') {
                section = line == "[virt-viewer]";
                continue;
            }
            if !section || line.starts_with('#') || line.starts_with(';') || line.is_empty() {
                continue;
            }
            let (key, val) = line
                .split_once('=')
                .ok_or(ProxmoxConfigError("key/value syntax"))?;
            let key = key.trim();
            if matches!(
                key,
                "type" | "proxy" | "host" | "tls-port" | "ca" | "host-subject" | "password"
            ) && fields.insert(key, val.trim()).is_some()
            {
                return Err(ProxmoxConfigError("duplicate connection field"));
            }
        }
        let field = |key: &'static str| {
            fields
                .get(key)
                .copied()
                .filter(|s| !s.is_empty())
                .ok_or(ProxmoxConfigError(key))
        };
        if field("type")? != "spice" {
            return Err(ProxmoxConfigError("type"));
        }
        let proxy: Uri = field("proxy")?
            .parse()
            .map_err(|_| ProxmoxConfigError("proxy"))?;
        let authority = proxy.authority().ok_or(ProxmoxConfigError("proxy"))?;
        if proxy.scheme_str() != Some("http")
            || !matches!(proxy.path(), "" | "/")
            || proxy.query().is_some()
            || authority.as_str().contains('@')
        {
            return Err(ProxmoxConfigError("proxy"));
        }
        let proxy_host = authority
            .host()
            .trim_start_matches('[')
            .trim_end_matches(']');
        let proxy_port = match authority.as_str().strip_prefix(authority.host()) {
            Some("") => 80,
            Some(s) => s
                .strip_prefix(':')
                .and_then(|s| s.parse::<u16>().ok())
                .filter(|p| *p != 0)
                .ok_or(ProxmoxConfigError("proxy port"))?,
            None => return Err(ProxmoxConfigError("proxy")),
        };
        if proxy_host.is_empty() {
            return Err(ProxmoxConfigError("proxy host"));
        }
        let tls_port = field("tls-port")?
            .parse::<u16>()
            .ok()
            .filter(|p| *p != 0)
            .ok_or(ProxmoxConfigError("tls-port"))?;
        let pem = field("ca")?.replace("\\n", "\n");
        let roots = CertificateDer::pem_slice_iter(pem.as_bytes())
            .map(|der| der.map(|der| der.to_vec()))
            .collect::<Result<Vec<_>, _>>()
            .map_err(|_| ProxmoxConfigError("ca"))?;
        if roots.is_empty() {
            return Err(ProxmoxConfigError("ca"));
        }
        Ok(Self {
            endpoint: HelperEndpoint::HttpConnect {
                proxy_host: proxy_host.to_owned(),
                proxy_port,
                target: HelperSecret::new(field("host")?),
                tls_port,
            },
            transport_security: HelperTransportSecurity::TlsSubject {
                host_subject: field("host-subject")?.to_owned(),
                root_certificates_der: roots,
            },
            ticket: HelperSecret::new(field("password")?),
            sasl: None,
            request_migration_tickets: false,
            subscriptions: Default::default(),
        })
    }
}
impl crate::HelperMigrationTarget {
    pub fn from_proxmox_vv(input: &str) -> Result<Self, ProxmoxConfigError> {
        let options = HelperConnectOptions::from_proxmox_vv(input)?;
        Ok(Self {
            endpoint: options.endpoint,
            ticket: options.ticket,
            transport_security: options.transport_security,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn proxmox_vv_separates_route_ticket_guest_password_and_certificate_identity() {
        let file = "[virt-viewer]\ntype=spice\nproxy=http://[::1]:3128\nhost=pvespiceproxy:test::route\ntls-port=61001\nport=-1\nhost-subject=O=Cluster,CN=node1\nca=-----BEGIN CERTIFICATE-----\\nAQID\\n-----END CERTIFICATE-----\\n\npassword=guest-ticket\ndelete-this-file=1\n";
        let options = HelperConnectOptions::from_proxmox_vv(file).unwrap();
        assert!(
            matches!(&options.endpoint,HelperEndpoint::HttpConnect{proxy_host,proxy_port:3128,tls_port:61001,target} if proxy_host=="::1" && target.expose()=="pvespiceproxy:test::route")
        );
        assert!(
            matches!(&options.transport_security,HelperTransportSecurity::TlsSubject{host_subject,root_certificates_der} if host_subject=="O=Cluster,CN=node1" && root_certificates_der==&[vec![1,2,3]])
        );
        assert_eq!(options.ticket.expose(), "guest-ticket");
        assert!(
            HelperConnectOptions::from_proxmox_vv(&file.replace("host-subject=", "unused="))
                .is_err()
        );
        assert!(HelperConnectOptions::from_proxmox_vv(&file.replace(":3128", ":invalid")).is_err());
    }
}
