use crate::{Peer, Result, err, synchronized::Store};
use aws_lc_rs::{
    digest::{SHA256, digest},
    rand::SystemRandom,
    signature::{Ed25519KeyPair, KeyPair as _},
};
use rcgen::{CertificateParams, KeyPair, PKCS_ED25519};
use rustls::{
    ClientConfig, ServerConfig,
    pki_types::{CertificateDer, PrivatePkcs8KeyDer},
};
use std::{fs, io::Write, os::unix::fs::OpenOptionsExt, path::Path, sync::Arc};
use x509_parser::prelude::FromDer;

pub struct Identity {
    pair: Ed25519KeyPair,
    der: Vec<u8>,
    cert: CertificateDer<'static>,
}
impl Identity {
    pub fn open(path: &Path) -> Result<Self> {
        let der = match fs::read(path) {
            Ok(v) => v,
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                fs::create_dir_all(path.parent().ok_or_else(|| err("invalid key path"))?)?;
                let key = Ed25519KeyPair::generate_pkcs8(&SystemRandom::new()).map_err(err)?;
                let mut f = fs::OpenOptions::new()
                    .write(true)
                    .create_new(true)
                    .mode(0o600)
                    .open(path)?;
                f.write_all(key.as_ref())?;
                f.sync_all()?;
                key.as_ref().to_vec()
            }
            Err(e) => return Err(e),
        };
        Self::from_der(der)
    }
    pub fn from_der(der: Vec<u8>) -> Result<Self> {
        let pair = Ed25519KeyPair::from_pkcs8(&der).map_err(err)?;
        let key = KeyPair::from_der_and_sign_algo(
            &PrivatePkcs8KeyDer::from(der.clone()).into(),
            &PKCS_ED25519,
        )
        .map_err(err)?;
        let cert = CertificateParams::new(vec!["murmur".into()])
            .map_err(err)?
            .self_signed(&key)
            .map_err(err)?
            .der()
            .clone();
        Ok(Self { pair, der, cert })
    }
    pub fn key(&self) -> Vec<u8> {
        self.pair.public_key().as_ref().to_vec()
    }
    pub fn sign(&self, p: &Peer) -> Result<Vec<u8>> {
        Ok(self
            .pair
            .sign(&serde_json::to_vec(p).map_err(err)?)
            .as_ref()
            .to_vec())
    }
    pub fn client(&self, key: &[u8]) -> Result<Arc<ClientConfig>> {
        let mut c = ClientConfig::builder()
            .dangerous()
            .with_custom_certificate_verifier(Arc::new(Verifier::Pin(key.to_vec())))
            .with_client_auth_cert(
                vec![self.cert.clone()],
                PrivatePkcs8KeyDer::from(self.der.clone()).into(),
            )
            .map_err(err)?;
        c.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Arc::new(c))
    }
    pub fn server(&self, store: Store) -> Result<Arc<ServerConfig>> {
        let mut c = ServerConfig::builder()
            .with_client_cert_verifier(Arc::new(Verifier::Members(store)))
            .with_single_cert(
                vec![self.cert.clone()],
                PrivatePkcs8KeyDer::from(self.der.clone()).into(),
            )
            .map_err(err)?;
        c.alpn_protocols = vec![b"h2".to_vec()];
        Ok(Arc::new(c))
    }
}
pub fn node_id(key: &[u8]) -> u64 {
    u64::from_be_bytes(hash(key)[..8].try_into().unwrap())
}
pub fn hash(data: &[u8]) -> Vec<u8> {
    digest(&SHA256, data).as_ref().to_vec()
}
pub fn invite_key() -> Result<Vec<u8>> {
    Ok(Ed25519KeyPair::generate_pkcs8(&SystemRandom::new())
        .map_err(err)?
        .as_ref()
        .to_vec())
}
pub fn now() -> u64 {
    rustls::pki_types::UnixTime::now().as_secs()
}
pub fn public(cert: &CertificateDer<'_>) -> Result<Vec<u8>> {
    let (_, cert) =
        x509_parser::certificate::X509Certificate::from_der(cert.as_ref()).map_err(err)?;
    let k = cert.public_key();
    if k.algorithm.algorithm.to_id_string() != "1.3.101.112"
        || k.subject_public_key.data.len() != 32
    {
        return Err(err("expected Ed25519 key"));
    }
    Ok(k.subject_public_key.data.to_vec())
}
enum Verifier {
    Pin(Vec<u8>),
    Members(Store),
}
impl std::fmt::Debug for Verifier {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str("Ed25519 verifier")
    }
}
use rustls::{
    CertificateError, DigitallySignedStruct, DistinguishedName, SignatureScheme,
    client::danger::{HandshakeSignatureValid, ServerCertVerified, ServerCertVerifier},
    crypto::{verify_tls12_signature, verify_tls13_signature},
    pki_types::{ServerName, UnixTime},
    server::danger::{ClientCertVerified, ClientCertVerifier},
};
macro_rules! signature_verification {
    () => {
        fn verify_tls12_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
            verify_tls12_signature(
                message,
                cert,
                dss,
                &rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms,
            )
        }

        fn verify_tls13_signature(
            &self,
            message: &[u8],
            cert: &CertificateDer<'_>,
            dss: &DigitallySignedStruct,
        ) -> std::result::Result<HandshakeSignatureValid, rustls::Error> {
            verify_tls13_signature(
                message,
                cert,
                dss,
                &rustls::crypto::aws_lc_rs::default_provider().signature_verification_algorithms,
            )
        }

        fn supported_verify_schemes(&self) -> Vec<SignatureScheme> {
            vec![SignatureScheme::ED25519]
        }
    };
}
impl ServerCertVerifier for Verifier {
    fn verify_server_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        _server_name: &ServerName<'_>,
        _ocsp_response: &[u8],
        _now: UnixTime,
    ) -> std::result::Result<ServerCertVerified, rustls::Error> {
        let pubkey = public(end_entity)
            .map_err(|_| rustls::Error::InvalidCertificate(CertificateError::BadEncoding))?;
        if !matches!(self,Self::Pin(k) if k==&pubkey) {
            return Err(rustls::Error::InvalidCertificate(
                CertificateError::ApplicationVerificationFailure,
            ));
        }
        Ok(ServerCertVerified::assertion())
    }

    signature_verification!();
}

impl ClientCertVerifier for Verifier {
    fn root_hint_subjects(&self) -> &[DistinguishedName] {
        &[]
    }

    fn verify_client_cert(
        &self,
        end_entity: &CertificateDer<'_>,
        _intermediates: &[CertificateDer<'_>],
        now: UnixTime,
    ) -> std::result::Result<ClientCertVerified, rustls::Error> {
        let pubkey = public(end_entity)
            .map_err(|_| rustls::Error::InvalidCertificate(CertificateError::BadEncoding))?;
        if !matches!(self,Self::Members(s) if {
            let r = s.roster();
            r.peers.values().any(|p| p.key == pubkey) || r.removed.contains(&pubkey) || r.valid_invite(&pubkey,now.as_secs()) || r.admitted_with(&pubkey,now.as_secs())
        }) {
            return Err(rustls::Error::InvalidCertificate(
                CertificateError::ApplicationVerificationFailure,
            ));
        }
        Ok(ClientCertVerified::assertion())
    }

    signature_verification!();
}

#[test]
fn invite_tls_accepts_only_the_ticket_key_before_expiry() {
    use rusqlite::Connection;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("app.db");
    let app = Connection::open(&path).unwrap();
    let store = Store::init_at(path, Connection::open_in_memory().unwrap(), app).unwrap();
    let ticket = Identity::from_der(invite_key().unwrap()).unwrap();
    let other = Identity::from_der(invite_key().unwrap()).unwrap();
    let mut roster = crate::synchronized::Roster::default();
    roster.invites.insert((ticket.key(), 100));
    store.seed(roster, None).unwrap();
    let verifier = Verifier::Members(store);
    let verify = |id: &Identity, at| {
        verifier.verify_client_cert(
            &id.cert,
            &[],
            UnixTime::since_unix_epoch(std::time::Duration::from_secs(at)),
        )
    };
    assert!(verify(&ticket, 99).is_ok());
    assert!(verify(&ticket, 100).is_err());
    assert!(verify(&other, 99).is_err());
}
