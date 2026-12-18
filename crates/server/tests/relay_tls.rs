//! The relay and the forward over https: a holder at an `https` address that a root in
//! `tls::trust_also` vouches for is reached; one with a certificate of another authority is not.
//! These need two nodes on one database (PostgreSQL), and their own test binary: `trust_also` must
//! come before the process builds its TLS settings, once.

mod common;

use std::sync::{Arc, LazyLock};
use std::time::{Duration, Instant};

use common::{Hello, Live, TestServer, World, hello_frame, set_depth, ws_url};
use futures_util::{SinkExt, StreamExt};
use serde_json::json;
use tokio_rustls::rustls;
use tokio_rustls::rustls::pki_types::{CertificateDer, PrivateKeyDer, PrivatePkcs8KeyDer};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::tungstenite::client::IntoClientRequest;

/// A certificate authority.
struct Authority {
    issuer: rcgen::CertifiedIssuer<'static, rcgen::KeyPair>,
}

impl Authority {
    fn new(name: &str) -> Self {
        let mut params = rcgen::CertificateParams::new(Vec::new()).unwrap();
        params.is_ca = rcgen::IsCa::Ca(rcgen::BasicConstraints::Unconstrained);
        params
            .distinguished_name
            .push(rcgen::DnType::CommonName, name);
        params.key_usages = vec![
            rcgen::KeyUsagePurpose::KeyCertSign,
            rcgen::KeyUsagePurpose::DigitalSignature,
        ];
        let key = rcgen::KeyPair::generate().unwrap();
        Self {
            issuer: rcgen::CertifiedIssuer::self_signed(params, key).unwrap(),
        }
    }

    /// A certificate for `localhost` and `127.0.0.1`, and its key.
    fn issue(&self) -> (CertificateDer<'static>, PrivateKeyDer<'static>) {
        let params =
            rcgen::CertificateParams::new(vec!["localhost".to_owned(), "127.0.0.1".to_owned()])
                .unwrap();
        let key = rcgen::KeyPair::generate().unwrap();
        let cert = params.signed_by(&key, &self.issuer).unwrap();
        (
            cert.der().clone(),
            PrivateKeyDer::Pkcs8(PrivatePkcs8KeyDer::from(key.serialize_der())),
        )
    }
}

/// The authority the servers trust: made, and handed to `trust_also`, once, whichever test runs
/// first. Both tests force it before they start a server.
static TRUSTED: LazyLock<Authority> = LazyLock::new(|| {
    let ca = Authority::new("oswx test trusted root");
    oswx_server::tls::trust_also(ca.issuer.der().to_vec());
    ca
});

/// Terminates TLS with a certificate of `ca` on this machine and copies to `target` (an `http`
/// base). Answers the port.
async fn tls_front(ca: &Authority, target: &str) -> u16 {
    let (cert, key) = ca.issue();
    // (rustls 0.23.48 deprecates ring's provider for lacking post-quantum key exchange; a test
    // front on this machine does not need it.)
    #[allow(deprecated)]
    let provider = Arc::new(rustls::crypto::ring::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(vec![cert], key)
        .unwrap();
    let acceptor = tokio_rustls::TlsAcceptor::from(Arc::new(config));
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let port = listener.local_addr().unwrap().port();
    let target = target.trim_start_matches("http://").to_owned();
    tokio::spawn(async move {
        while let Ok((socket, _)) = listener.accept().await {
            let (acceptor, target) = (acceptor.clone(), target.clone());
            tokio::spawn(async move {
                let Ok(mut tls) = acceptor.accept(socket).await else {
                    return;
                };
                let Ok(mut plain) = tokio::net::TcpStream::connect(&target).await else {
                    return;
                };
                let _ = tokio::io::copy_bidirectional(&mut tls, &mut plain).await;
            });
        }
    });
    port
}

async fn restore(server: &TestServer, doc: &str, token: &str) -> (u16, serde_json::Value) {
    let (status, body) = server
        .post(
            &format!("/api/documents/{doc}/restore"),
            Some(token),
            json!({"seq": 1}),
        )
        .await;
    (status.as_u16(), body)
}

#[tokio::test]
async fn a_relay_and_a_forward_over_https_reach_a_trusted_holder() {
    if !common::on_postgres() {
        return;
    }
    LazyLock::force(&TRUSTED);
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    let port = tls_front(&TRUSTED, &a.base).await;
    a.set_node_address(&format!("https://localhost:{port}"))
        .await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let (bob, _) = world.editor(&a, "bob@example.com").await;
    let mut ada = Live::connect(&a, &doc, &world.admin).await;

    let mut bob = Live::connect(&b, &doc, &bob).await;
    assert_eq!(bob.welcome.role, "editor", "bob is welcomed through b");
    assert!(b.state.hub.loaded(&doc).is_none(), "b opened no room");
    for n in 0..5 {
        let outcome = bob.change(vec![set_depth(30 + n)], vec![], vec![]).await;
        assert_eq!(outcome.seq(), n as u64 + 1);
    }
    ada.drain().await;
    assert_eq!(ada.seq, 5, "ada saw bob's five changes");

    let (status, body) = restore(&b, &doc, &world.admin).await;
    assert_eq!(status, 200, "{body}");
    bob.close().await;
    ada.close().await;
}

#[tokio::test]
async fn a_holder_with_an_untrusted_certificate_closes_the_client_4410() {
    if !common::on_postgres() {
        return;
    }
    LazyLock::force(&TRUSTED);
    let (a, b) = TestServer::start_cluster(|_| {}).await;
    // (Another authority, which no one trusts.)
    let stranger = Authority::new("oswx test untrusted root");
    let port = tls_front(&stranger, &a.base).await;
    a.set_node_address(&format!("https://localhost:{port}"))
        .await;
    let world = World::new(&a).await.unwrap();
    let doc = world.document(&a, None, None, None).await;
    let (bob, _) = world.editor(&a, "bob@example.com").await;
    let _ada = Live::connect(&a, &doc, &world.admin).await;

    let request = ws_url(&b, &doc).into_client_request().unwrap();
    let (mut ws, _) = tokio_tungstenite::connect_async(request).await.unwrap();
    ws.send(Message::Binary(
        hello_frame(&bob, &Hello::default(), "bob-client").into(),
    ))
    .await
    .unwrap();
    let started = Instant::now();
    let limit = oswx_server::relay::RELAY_CONNECT_WAIT + Duration::from_secs(1);
    let code = tokio::time::timeout(limit, async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Close(frame))) => return frame.map(|f| u16::from(f.code)),
                Some(Ok(_)) => {}
                Some(Err(_)) | None => return None,
            }
        }
    })
    .await
    .expect("closed in time");
    assert_eq!(code, Some(4410));
    assert!(started.elapsed() < limit);

    let (status, body) = restore(&b, &doc, &world.admin).await;
    assert_eq!(
        (status, body),
        (503, json!({"detail": "the server is busy; try again"}))
    );
}
