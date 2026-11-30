use crate::tls::{
    self,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    pki_types::{CertificateDer, ServerName, UnixTime},
};
use crate::{ClientError, TransportSecurity};
use std::sync::Arc;
use x509_cert::{Certificate, der::Decode, name::Name};

impl TransportSecurity {
    /// Authenticate a TLS endpoint by trusted CA and complete certificate subject instead of DNS.
    pub fn tls_with_subject(
        roots: tls::RootCertStore,
        expected: &str,
    ) -> Result<Self, ClientError> {
        Self::tls_with_subject_and_provider(
            roots,
            expected,
            Arc::new(tls::crypto::ring::default_provider()),
        )
    }

    /// Authenticate a TLS endpoint by trusted CA and complete certificate subject
    /// using a caller-supplied rustls crypto provider (for explicit cipher-suite policies).
    pub fn tls_with_subject_and_provider(
        roots: tls::RootCertStore,
        expected: &str,
        provider: Arc<tls::crypto::CryptoProvider>,
    ) -> Result<Self, ClientError> {
        let verifier = SubjectVerifier::new_with_provider(roots, expected, provider.clone())?;
        let mut config = tls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|_| ClientError::Configuration("invalid TLS protocol versions"))?
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(verifier))
            .with_no_client_auth();
        // Proxmox's routing ticket is not a DNS name and must not be sent in SNI.
        config.enable_sni = false;
        Ok(Self::Tls {
            server_name: "0.0.0.0".into(),
            client_config: Arc::new(config),
        })
    }
}

#[derive(Debug)]
pub(crate) struct SubjectVerifier {
    roots: tls::RootCertStore,
    subject: Vec<String>,
    signatures: Arc<tls::client::WebPkiServerVerifier>,
}

impl SubjectVerifier {
    #[cfg(test)]
    pub(crate) fn new(roots: tls::RootCertStore, expected: &str) -> Result<Self, ClientError> {
        Self::new_with_provider(
            roots,
            expected,
            Arc::new(tls::crypto::ring::default_provider()),
        )
    }

    pub(crate) fn new_with_provider(
        roots: tls::RootCertStore,
        expected: &str,
        provider: Arc<tls::crypto::CryptoProvider>,
    ) -> Result<Self, ClientError> {
        let subject = expected
            .parse::<Name>()
            .map_err(|_| ClientError::Configuration("invalid TLS host-subject"))?;
        // Proxmox emits the certificate's RDNs in certificate order; RFC4514 parses them in reverse.
        let mut subject: Vec<_> = subject.iter_rdn().map(ToString::to_string).collect();
        subject.reverse();
        if subject.is_empty() {
            return Err(ClientError::Configuration("empty TLS host-subject"));
        }
        let signatures = tls::client::WebPkiServerVerifier::builder_with_provider(
            Arc::new(roots.clone()),
            provider,
        )
        .build()
        .map_err(|_| ClientError::Configuration("invalid TLS trust anchors"))?;
        Ok(Self {
            roots,
            subject,
            signatures,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use rcgen::{
        BasicConstraints, CertificateParams, CertifiedIssuer, DistinguishedName, DnType, IsCa,
        KeyPair,
    };
    fn authority() -> CertifiedIssuer<'static, KeyPair> {
        let mut p = CertificateParams::default();
        p.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        CertifiedIssuer::self_signed(p, KeyPair::generate().unwrap()).unwrap()
    }
    #[test]
    fn proxmox_subject_requires_full_identity_and_trusted_chain() {
        let ca = authority();
        let mut p = CertificateParams::new(vec!["unrelated.example".into()]).unwrap();
        p.distinguished_name = DistinguishedName::new();
        p.distinguished_name
            .push(DnType::OrganizationName, "Proxmox Virtual Environment");
        p.distinguished_name
            .push(DnType::OrganizationalUnitName, "PVE Cluster Node");
        p.distinguished_name.push(DnType::CommonName, "node1");
        let leaf = p.signed_by(&KeyPair::generate().unwrap(), &ca).unwrap();
        let verify = |ca: &CertifiedIssuer<'_, KeyPair>, dn: &str| {
            let mut roots = tls::RootCertStore::empty();
            roots.add(ca.der().clone()).unwrap();
            SubjectVerifier::new(roots, dn).unwrap().verify_server_cert(
                leaf.der(),
                &[],
                &ServerName::try_from("proxy.test").unwrap(),
                &[],
                UnixTime::now(),
            )
        };
        let dn = "O=Proxmox Virtual Environment,OU=PVE Cluster Node,CN=node1";
        assert!(verify(&ca, dn).is_ok());
        assert!(verify(&ca, "CN=node1").is_err());
        assert!(
            verify(
                &ca,
                "O=Proxmox Virtual Environment,OU=PVE Cluster Node,CN=node2"
            )
            .is_err()
        );
        assert!(verify(&authority(), dn).is_err());
    }
}

impl ServerCertVerifier for SubjectVerifier {
    fn verify_server_cert(
        &self,
        leaf: &CertificateDer<'_>,
        chain: &[CertificateDer<'_>],
        _: &ServerName<'_>,
        _: &[u8],
        now: UnixTime,
    ) -> Result<ServerCertVerified, tls::Error> {
        let parsed = tls::server::ParsedCertificate::try_from(leaf)?;
        tls::client::verify_server_cert_signed_by_trust_anchor(
            &parsed,
            &self.roots,
            chain,
            now,
            tls::crypto::ring::default_provider()
                .signature_verification_algorithms
                .all,
        )?;
        let cert = Certificate::from_der(leaf.as_ref())
            .map_err(|_| tls::Error::InvalidCertificate(tls::CertificateError::BadEncoding))?;
        if !cert
            .tbs_certificate()
            .subject()
            .iter_rdn()
            .map(ToString::to_string)
            .eq(self.subject.iter().cloned())
        {
            return Err(tls::Error::InvalidCertificate(
                tls::CertificateError::NotValidForName,
            ));
        }
        Ok(ServerCertVerified::assertion())
    }
    fn verify_tls12_signature(
        &self,
        msg: &[u8],
        cert: &CertificateDer<'_>,
        sig: &tls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, tls::Error> {
        self.signatures.verify_tls12_signature(msg, cert, sig)
    }
    fn verify_tls13_signature(
        &self,
        msg: &[u8],
        cert: &CertificateDer<'_>,
        sig: &tls::DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, tls::Error> {
        self.signatures.verify_tls13_signature(msg, cert, sig)
    }
    fn supported_verify_schemes(&self) -> Vec<tls::SignatureScheme> {
        self.signatures.supported_verify_schemes()
    }
}
