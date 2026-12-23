//! TLS configuration.
//!
//! * Servers started with `--tls` present `server.pem` and require client certificates issued by
//!   `ca.pem` (mutual TLS).
//! * Servers without it still offer encryption, using a persistent self-signed identity that
//!   clients can pin by fingerprint (`--pin`).
//!
//! TLS 1.3 only.

use crate::error::TransferError;
use rustls::client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier};
use rustls::crypto::{aws_lc_rs::default_provider, verify_tls13_signature, CryptoProvider};
use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer, ServerName, UnixTime};
use rustls::server::WebPkiClientVerifier;
use rustls::{ClientConfig, DigitallySignedStruct, RootCertStore, ServerConfig, SignatureScheme};
use std::path::Path;
use std::sync::Arc;

const ALPN: &[u8] = b"shift/2";
/// Label for the exported keying material that authentication proofs are bound to.
pub const EXPORTER_LABEL: &[u8] = b"EXPORTER-shift-v2-auth";
/// Used when `tls-keygen` is given no `--san`.
pub const DEFAULT_SANS: [&str; 3] = ["localhost", "127.0.0.1", "::1"];

pub type Fingerprint = [u8; 32];

fn tls(context: impl std::fmt::Display) -> impl FnOnce(String) -> TransferError {
    move |e| TransferError::Tls(format!("{context}: {e}"))
}

/// SHA-256 of a DER certificate.
pub fn fingerprint(cert: &CertificateDer<'_>) -> Fingerprint {
    let digest = ring::digest::digest(&ring::digest::SHA256, cert);
    digest.as_ref().try_into().expect("SHA-256 is 32 bytes")
}

/// Parse a hex fingerprint; colons and case are ignored.
pub fn parse_fingerprint(s: &str) -> Result<Fingerprint, TransferError> {
    let hex: Vec<u32> = s
        .chars()
        .filter(|c| *c != ':')
        .map(|c| c.to_digit(16))
        .collect::<Option<_>>()
        .filter(|h: &Vec<u32>| h.len() == 64)
        .ok_or_else(|| TransferError::Tls("fingerprint must be 64 hex digits (SHA-256)".into()))?;
    let mut out = [0u8; 32];
    for (o, pair) in out.iter_mut().zip(hex.chunks(2)) {
        *o = (pair[0] << 4 | pair[1]) as u8;
    }
    Ok(out)
}

// ---- key generation ----

fn write_key(path: &Path, pem: &str) -> Result<(), TransferError> {
    crate::utils::write_private(path, pem.as_bytes()).map_err(|e| tls(path.display())(e.to_string()))
}

/// Write a CA certificate plus CA-signed server and client certificates to `dir`.
///
/// The CA's private key is not kept, so all certificates of a deployment are issued together.
pub fn keygen(dir: &Path, sans: &[String], overwrite: bool) -> Result<(), TransferError> {
    use rcgen::{BasicConstraints, Certificate, CertificateParams, DnType, ExtendedKeyUsagePurpose, IsCa};
    let gen = |e: rcgen::Error| TransferError::Tls(format!("generating certificates: {e}"));
    let sans: Vec<String> =
        if sans.is_empty() { DEFAULT_SANS.iter().map(|s| s.to_string()).collect() } else { sans.to_vec() };

    let mut ca = CertificateParams::new(Vec::new());
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca.distinguished_name.push(DnType::CommonName, "shift CA");
    let ca = Certificate::from_params(ca).map_err(gen)?;
    let leaf = |names: Vec<String>, cn: &str, usage| {
        let mut p = CertificateParams::new(names);
        p.distinguished_name.push(DnType::CommonName, cn);
        p.extended_key_usages = vec![usage];
        Certificate::from_params(p).map_err(gen)
    };
    let server = leaf(sans, "shift server", ExtendedKeyUsagePurpose::ServerAuth)?;
    let client = leaf(vec!["shift-client".into()], "shift client", ExtendedKeyUsagePurpose::ClientAuth)?;

    const FILES: [&str; 5] = ["ca.pem", "server.pem", "server-key.pem", "client.pem", "client-key.pem"];
    std::fs::create_dir_all(dir)?;
    for name in FILES {
        let path = dir.join(name);
        if path.exists() {
            if !overwrite {
                return Err(TransferError::Tls(format!(
                    "{} already exists; use --overwrite to replace all certificates",
                    path.display()
                )));
            }
            // Remove rather than truncate, so the new key does not inherit loose permissions.
            std::fs::remove_file(path)?;
        }
    }
    std::fs::write(dir.join(FILES[0]), ca.serialize_pem().map_err(gen)?)?;
    std::fs::write(dir.join(FILES[1]), server.serialize_pem_with_signer(&ca).map_err(gen)?)?;
    write_key(&dir.join(FILES[2]), &server.serialize_private_key_pem())?;
    std::fs::write(dir.join(FILES[3]), client.serialize_pem_with_signer(&ca).map_err(gen)?)?;
    write_key(&dir.join(FILES[4]), &client.serialize_private_key_pem())?;
    Ok(())
}

// ---- loading ----

type Identity = (Vec<CertificateDer<'static>>, PrivateKeyDer<'static>);

fn load_certs(path: &Path) -> Result<Vec<CertificateDer<'static>>, TransferError> {
    let certs = CertificateDer::pem_file_iter(path)
        .and_then(|it| it.collect::<Result<Vec<_>, _>>())
        .map_err(|e| tls(path.display())(e.to_string()))?;
    if certs.is_empty() {
        return Err(tls(path.display())("no certificate found".into()));
    }
    Ok(certs)
}

fn load_identity(cert: &Path, key: &Path) -> Result<Identity, TransferError> {
    let key = PrivateKeyDer::from_pem_file(key).map_err(|e| tls(key.display())(e.to_string()))?;
    Ok((load_certs(cert)?, key))
}

fn load_roots(dir: &Path) -> Result<Arc<RootCertStore>, TransferError> {
    let path = dir.join("ca.pem");
    let mut roots = RootCertStore::empty();
    for cert in load_certs(&path)? {
        roots.add(cert).map_err(|e| tls(path.display())(e.to_string()))?;
    }
    Ok(Arc::new(roots))
}

fn provider() -> Arc<CryptoProvider> {
    Arc::new(default_provider())
}

/// Mutual TLS server configuration from a `tls-keygen` directory.
pub fn mutual_server_config(dir: &Path) -> Result<Arc<ServerConfig>, TransferError> {
    let (certs, key) = load_identity(&dir.join("server.pem"), &dir.join("server-key.pem"))?;
    let verifier = WebPkiClientVerifier::builder_with_provider(load_roots(dir)?, provider())
        .build()
        .map_err(|e| tls("client verifier")(e.to_string()))?;
    let mut config = ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .and_then(|b| b.with_client_cert_verifier(verifier).with_single_cert(certs, key))
        .map_err(|e| tls("server certificate")(e.to_string()))?;
    config.alpn_protocols = vec![ALPN.to_vec()];
    Ok(Arc::new(config))
}

/// Server configuration using the self-signed identity in `state_dir`, created on first use.
/// Clients authenticate by token and verify the server by the returned fingerprint.
pub fn self_signed_server_config(state_dir: &Path) -> Result<(Arc<ServerConfig>, Fingerprint), TransferError> {
    let (cert, key) = (state_dir.join("identity.pem"), state_dir.join("identity-key.pem"));
    if !cert.exists() || !key.exists() {
        let id = rcgen::generate_simple_self_signed(vec!["shift-server".into()])
            .map_err(|e| tls("generating identity")(e.to_string()))?;
        std::fs::create_dir_all(state_dir)?;
        if key.exists() {
            std::fs::remove_file(&key)?;
        }
        write_key(&key, &id.serialize_private_key_pem())?;
        std::fs::write(&cert, id.serialize_pem().map_err(|e| tls("generating identity")(e.to_string()))?)?;
    }
    let (certs, key) = load_identity(&cert, &key)?;
    let print = fingerprint(&certs[0]);
    let mut config = ServerConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .and_then(|b| b.with_no_client_auth().with_single_cert(certs, key))
        .map_err(|e| tls("server identity")(e.to_string()))?;
    config.alpn_protocols = vec![ALPN.to_vec()];
    Ok((Arc::new(config), print))
}

/// How a client decides whether to trust the server's certificate.
#[derive(Debug, Clone)]
pub enum ServerTrust {
    /// Verify against the CA in this directory and present its client certificate.
    MutualTls(std::path::PathBuf),
    /// Accept exactly this certificate.
    Pinned(Fingerprint),
    /// Accept any certificate, and rely on the token: both sides prove that they know it, and the
    /// proof is bound to this TLS session, so an interceptor cannot pass it on.
    Token,
}

pub fn client_config(trust: &ServerTrust) -> Result<Arc<ClientConfig>, TransferError> {
    let builder = ClientConfig::builder_with_provider(provider())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(|e| tls("client config")(e.to_string()))?;
    let pinned =
        |fingerprint| Arc::new(CertVerifier { fingerprint, provider: provider() }) as Arc<dyn ServerCertVerifier>;
    let mut config = match trust {
        ServerTrust::MutualTls(dir) => {
            let (certs, key) = load_identity(&dir.join("client.pem"), &dir.join("client-key.pem"))?;
            builder
                .with_root_certificates(load_roots(dir)?)
                .with_client_auth_cert(certs, key)
                .map_err(|e| tls("client certificate")(e.to_string()))?
        }
        ServerTrust::Pinned(print) => {
            builder.dangerous().with_custom_certificate_verifier(pinned(Some(*print))).with_no_client_auth()
        }
        ServerTrust::Token => builder.dangerous().with_custom_certificate_verifier(pinned(None)).with_no_client_auth(),
    };
    config.alpn_protocols = vec![ALPN.to_vec()];
    Ok(Arc::new(config))
}

/// Checks the certificate against a pin, or not at all ([`ServerTrust::Token`]). Either way the peer must
/// prove possession of the certificate's key.
#[derive(Debug)]
struct CertVerifier {
    fingerprint: Option<Fingerprint>,
    provider: Arc<CryptoProvider>,
}

impl ServerCertVerifier for CertVerifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp: &[u8],
        _now: UnixTime,
    ) -> Result<ServerCertVerified, rustls::Error> {
        match self.fingerprint {
            Some(want) if want != fingerprint(end_entity) => {
                Err(rustls::Error::General("server certificate does not match the pinned fingerprint".into()))
            }
            _ => Ok(ServerCertVerified::assertion()),
        }
    }

    fn verify_tls12_signature(
        &self,
        _: &[u8],
        _: &CertificateDer<'_>,
        _: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        Err(rustls::Error::General("TLS 1.2 is not supported".into()))
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &CertificateDer<'_>,
        dss: &DigitallySignedStruct,
    ) -> Result<HandshakeSignatureValid, rustls::Error> {
        verify_tls13_signature(message, cert, dss, &self.provider.signature_verification_algorithms)
    }

    fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
        self.provider.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn keygen_roundtrip_and_permissions() {
        let d = tempfile::tempdir().unwrap();
        keygen(d.path(), &["files.example.com".into(), "10.0.0.5".into()], false).unwrap();
        mutual_server_config(d.path()).unwrap();
        client_config(&ServerTrust::MutualTls(d.path().into())).unwrap();
        #[cfg(unix)]
        for key in ["server-key.pem", "client-key.pem"] {
            use std::os::unix::fs::PermissionsExt;
            let mode = std::fs::metadata(d.path().join(key)).unwrap().permissions().mode();
            assert_eq!(mode & 0o777, 0o600, "{key}");
        }
        assert!(keygen(d.path(), &[], false).is_err(), "must not clobber existing keys");
        keygen(d.path(), &[], true).unwrap();
    }

    #[test]
    fn loading_errors_are_reported() {
        let d = tempfile::tempdir().unwrap();
        assert!(mutual_server_config(d.path()).is_err());
        assert!(client_config(&ServerTrust::MutualTls(d.path().into())).is_err());
        keygen(d.path(), &[], false).unwrap();
        std::fs::write(d.path().join("ca.pem"), "garbage").unwrap();
        assert!(mutual_server_config(d.path()).is_err());
    }

    #[test]
    fn self_signed_identity_is_stable() {
        let d = tempfile::tempdir().unwrap();
        let a = self_signed_server_config(d.path()).unwrap().1;
        assert_eq!(a, self_signed_server_config(d.path()).unwrap().1);
        let hex = crate::utils::to_hex(&a);
        assert_eq!(parse_fingerprint(&hex.to_uppercase()).unwrap(), a);
        assert!(parse_fingerprint(&hex[1..]).is_err());
        assert!(parse_fingerprint(&"é".repeat(64)).is_err());
    }
}
