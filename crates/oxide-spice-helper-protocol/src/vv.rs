use crate::{
    HelperConnectOptions, HelperEndpoint, HelperSecret, HelperSecureChannel as C,
    HelperTransportSecurity as Security, ProxmoxConfigError as Error, proxmox::vv_fields,
};
use rustls_pki_types::{CertificateDer, pem::PemObject};
use std::collections::BTreeMap;

/// Presentation settings stay with the viewer. They do not grant device or file access.
pub struct ViewerFile {
    pub connect: HelperConnectOptions,
    pub title: Option<String>,
    pub fullscreen: bool,
    pub hotkeys: BTreeMap<String, String>,
    pub usb_requested: Option<bool>,
    pub smartcard_requested: Option<bool>,
    pub usb_auto_share: bool,
    pub usb_filter: Option<String>,
}
fn channel(name: &str, key: &'static str) -> Result<C, Error> {
    Ok(match name {
        "tunnel" => C::Tunnel,
        "main" => C::Main,
        "display" => C::Display,
        "inputs" => C::Inputs,
        "cursor" => C::Cursor,
        "playback" => C::Playback,
        "record" => C::Record,
        "smartcard" => C::Smartcard,
        "usbredir" => C::Usbredir,
        "port" => C::Port,
        "webdav" => C::Webdav,
        _ => return Err(Error(key)),
    })
}
impl ViewerFile {
    pub fn parse(input: &str) -> Result<Self, Error> {
        let f = vv_fields(input)?;
        let get = |k: &str| f.get(k).copied();
        if get("type") != Some("spice") {
            return Err(Error("type"));
        }
        let flag = |k| match get(k) {
            None | Some("0" | "false") => Ok(false),
            Some("1" | "true") => Ok(true),
            _ => Err(Error(k)),
        };
        for k in [
            "tls-ciphers",
            "ciphers",
            "ca-file",
            "cert",
            "proxy-user",
            "proxy-password",
        ] {
            if get(k).is_some_and(|s| !s.is_empty()) {
                return Err(Error(k));
            }
        }
        let port = |k| match get(k) {
            None | Some("-1") => Ok(None),
            Some(s) => s
                .parse::<u16>()
                .ok()
                .filter(|p| *p != 0)
                .map(Some)
                .ok_or(Error(k)),
        };
        let plain = port("port")?;
        let tls = port("tls-port")?;
        let mut channels = vec![];
        let mut all = false;
        if let Some(list) = get("secure-channels") {
            for name in list.trim_end_matches(';').split(';').map(str::trim) {
                if name == "all" {
                    all = true;
                    continue;
                }
                let c = channel(name, "secure-channels")?;
                if !channels.contains(&c) {
                    channels.push(c);
                }
            }
        }
        if tls.is_none()
            && (all || !channels.is_empty() || get("host-subject").is_some() || get("ca").is_some())
        {
            return Err(Error("tls-port"));
        }
        let disabled = get("disable-channels")
            .unwrap_or("")
            .split(';')
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(|s| channel(s, "disable-channels"))
            .collect::<Result<Vec<_>, _>>()?;
        if disabled.iter().any(|c| matches!(c, C::Main | C::Display)) {
            return Err(Error("main and display are required"));
        }
        let connect = {
            let host = get("host")
                .filter(|s| !s.is_empty())
                .ok_or(Error("host"))?
                .to_owned();
            let security = if tls.is_some() {
                let subject = get("host-subject");
                if let Some(ca) = get("ca") {
                    let pem = ca.replace("\\n", "\n");
                    let roots = CertificateDer::pem_slice_iter(pem.as_bytes())
                        .map(|r| r.map(|v| v.to_vec()))
                        .collect::<Result<Vec<_>, _>>()
                        .map_err(|_| Error("ca"))?;
                    if roots.is_empty() {
                        return Err(Error("ca"));
                    }
                    match subject {
                        Some(s) => Security::TlsSubject {
                            host_subject: s.into(),
                            root_certificates_der: roots,
                        },
                        None => Security::Tls {
                            server_name: host.clone(),
                            root_certificates_der: roots,
                        },
                    }
                } else {
                    Security::SystemTls {
                        server_name: if subject.is_some() {
                            String::new()
                        } else {
                            host.clone()
                        },
                        host_subject: subject.map(Into::into),
                    }
                }
            } else {
                Security::Plain
            };
            let endpoint = if let Some(proxy) = get("proxy") {
                if plain.is_some() && !all && !channels.is_empty() {
                    return Err(Error("mixed proxy channels"));
                }
                let (proxy_host, proxy_port) = crate::proxmox::proxy_address(proxy)?;
                HelperEndpoint::HttpConnect {
                    proxy_host,
                    proxy_port,
                    target: HelperSecret::new(host.as_str()),
                    tls_port: tls.ok_or(Error("tls-port"))?,
                }
            } else {
                match (plain, tls) {
                    (Some(port), Some(tls_port)) if !all && !channels.is_empty() => {
                        HelperEndpoint::ChannelPorts {
                            host: host.clone(),
                            port,
                            tls_port,
                            secure_channels: channels,
                        }
                    }
                    (_, Some(port)) | (Some(port), None) => HelperEndpoint::Tcp {
                        host: host.clone(),
                        port,
                    },
                    _ => return Err(Error("port")),
                }
            };
            let password = get("password").unwrap_or("");
            let sasl = get("username").map(|id| crate::HelperSasl::Password {
                hostname: host,
                service: "spice".into(),
                authentication_id: id.into(),
                authorization_id: None,
                password: HelperSecret::new(password),
                allow_gssapi: false,
            });
            HelperConnectOptions {
                endpoint,
                transport_security: security,
                ticket: HelperSecret::new(password),
                sasl,
                subscriptions: crate::HelperChannelSubscriptions {
                    disabled: disabled.into(),
                    ..Default::default()
                },
                request_migration_tickets: false,
            }
        };
        let hotkeys = [
            "toggle-fullscreen",
            "release-cursor",
            "secure-attention",
            "smartcard-insert",
            "smartcard-remove",
            "zoom-in",
            "zoom-out",
            "zoom-reset",
        ]
        .into_iter()
        .filter_map(|k| get(k).map(|v| (k.into(), v.into())))
        .collect();
        Ok(Self {
            connect,
            title: get("title").map(Into::into),
            fullscreen: flag("fullscreen")?,
            hotkeys,
            usb_requested: get("enable-usbredir")
                .map(|_| flag("enable-usbredir"))
                .transpose()?,
            smartcard_requested: get("enable-smartcard")
                .map(|_| flag("enable-smartcard"))
                .transpose()?,
            usb_auto_share: flag("enable-usb-autoshare")?,
            usb_filter: get("usb-filter").map(Into::into),
        })
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn normal_files_preserve_ports_security_and_viewer_intent() {
        let mixed = "[virt-viewer]\ntype=spice\nhost=vm\nport=5900\ntls-port=5901\nsecure-channels=main;inputs;\ndisable-channels=cursor;record;\nfullscreen=1\nrelease-cursor=ctrl+alt\n";
        let v = ViewerFile::parse(mixed).unwrap();
        assert_eq!(
            Vec::<C>::from(v.connect.subscriptions.disabled),
            [C::Cursor, C::Record]
        );
        assert!(v.fullscreen);
        assert_eq!(v.hotkeys["release-cursor"], "ctrl+alt");
        assert!(
            matches!(v.connect.endpoint,HelperEndpoint::ChannelPorts{port:5900,tls_port:5901,secure_channels,..} if secure_channels==[C::Main,C::Inputs])
        );
        assert!(
            matches!(v.connect.transport_security,Security::SystemTls{server_name,..} if server_name=="vm")
        );
        for broken in [
            mixed.replace("tls-port=5901", "tls-port=-1"),
            mixed.replace("inputs", "inputz"),
        ] {
            assert!(ViewerFile::parse(&broken).is_err());
        }
        let proxy = ViewerFile::parse(
            "[virt-viewer]\ntype=spice\nhost=vm\ntls-port=5901\nproxy=http://proxy:3128",
        )
        .unwrap();
        assert!(
            matches!(proxy.connect.endpoint,HelperEndpoint::HttpConnect{proxy_host,proxy_port:3128,tls_port:5901,..} if proxy_host=="proxy")
        );
        assert!(matches!(
            ViewerFile::parse("[virt-viewer]\ntype=spice\nhost=vm\nport=5900")
                .unwrap()
                .connect
                .transport_security,
            Security::Plain
        ));
    }
}
