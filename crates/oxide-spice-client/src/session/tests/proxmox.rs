use super::*;
use rcgen::{
    BasicConstraints, CertificateParams, CertifiedIssuer, DistinguishedName, DnType, IsCa, KeyPair,
};
use tokio_rustls::{TlsAcceptor, rustls};

pub(super) fn tls_fixture(node: &str) -> (TlsAcceptor, TransportSecurity) {
    let mut ca = CertificateParams::default();
    ca.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(ca, KeyPair::generate().unwrap()).unwrap();
    let key = KeyPair::generate().unwrap();
    let mut p = CertificateParams::new(vec!["different.test".into()]).unwrap();
    p.distinguished_name = DistinguishedName::new();
    p.distinguished_name
        .push(DnType::OrganizationName, "Cluster");
    p.distinguished_name.push(DnType::CommonName, node);
    let cert = p.signed_by(&key, &ca).unwrap();
    let acceptor = TlsAcceptor::from(Arc::new(
        rustls::ServerConfig::builder()
            .with_no_client_auth()
            .with_single_cert(
                vec![cert.der().clone()],
                rustls::pki_types::PrivatePkcs8KeyDer::from(key.serialize_der()).into(),
            )
            .unwrap(),
    ));
    let mut roots = rustls::RootCertStore::empty();
    roots.add(ca.der().clone()).unwrap();
    (
        acceptor,
        TransportSecurity::tls_with_subject(roots, &format!("O=Cluster,CN={node}")).unwrap(),
    )
}

pub(super) async fn accept_tunnel(
    listener: &TcpListener,
    acceptor: &TlsAcceptor,
    authority: &str,
) -> tokio_rustls::server::TlsStream<TcpStream> {
    let (mut socket, _) = listener.accept().await.unwrap();
    let expected = format!("CONNECT {authority} HTTP/1.1\r\nHost: {authority}\r\n\r\n");
    let mut request = vec![0; expected.len()];
    socket.read_exact(&mut request).await.unwrap();
    assert_eq!(request, expected.as_bytes());
    socket.write_all(b"HTTP/1.1 200 OK\r\n\r\n").await.unwrap();
    acceptor.accept(socket).await.unwrap()
}

#[tokio::test]
async fn proxmox_main_and_display_deliver_authenticated_first_frame() {
    let (acceptor, tls) = tls_fixture("node1");
    let listener = TcpListener::bind(("127.0.0.1", 0)).await.unwrap();
    let proxy_port = listener.local_addr().unwrap().port();
    let (painted, mut next) = mpsc::channel::<()>(1);
    let (done, closed) = tokio::sync::oneshot::channel::<()>();
    let server = tokio::spawn(async move {
        let key = RsaPrivateKey::new(&mut OsRng, 1024).unwrap();
        let mut main = accept_tunnel(
            &listener,
            &acceptor,
            "pvespiceproxy:test:101:node::sig:61001",
        )
        .await;
        accept_link(&mut main, &key, 0, ChannelType::Main, 0).await;
        write_test_main_init(&mut main, TEST_SESSION_ID).await;
        assert_eq!(
            read_mini_message(&mut main).await.0,
            main_client::ATTACH_CHANNELS
        );
        write_single_display_list(&mut main).await;
        let mut display = accept_tunnel(
            &listener,
            &acceptor,
            "pvespiceproxy:test:101:node::sig:61001",
        )
        .await;
        accept_link(&mut display, &key, TEST_SESSION_ID, ChannelType::Display, 0).await;
        assert_eq!(
            read_mini_message(&mut display).await.0,
            oxide_spice_protocol::display_client::INIT
        );
        let surface: Vec<_> = [0, 1, 1, SurfaceFormat::Xrgb32 as u32, 1]
            .into_iter()
            .flat_map(u32::to_le_bytes)
            .collect();
        write_mini_message(
            &mut display,
            oxide_spice_protocol::display_server::SURFACE_CREATE,
            &surface,
        )
        .await;
        use oxide_spice_protocol::display_server::{DRAW_COPY, INVALIDATE_LIST};
        // Make the first pixel cacheable, overpaint it, then redraw it by id alone.
        let mut first = one_pixel_draw_copy([0x21, 0x43, 0x65, 0]);
        first[57 + 9] = 1;
        for draw in [
            first,
            one_pixel_draw_copy([1, 2, 3, 0]),
            one_pixel_draw_copy_envelope(103, 1),
        ] {
            write_mini_message(&mut display, DRAW_COPY, &draw).await;
            next.recv().await.unwrap();
        }
        let mut invalidation = vec![1, 0, 1];
        invalidation.extend(1u64.to_le_bytes());
        write_mini_message(&mut display, INVALIDATE_LIST, &invalidation).await;
        let mut fresh = one_pixel_draw_copy([4, 5, 6, 0]);
        fresh[57 + 9] = 1;
        write_mini_message(&mut display, DRAW_COPY, &fresh).await;
        let _ = closed.await;
    });
    let mut opts = ConnectOptions::for_endpoint(
        ConnectionEndpoint::HttpConnect {
            proxy_host: "127.0.0.1".into(),
            proxy_port,
            target: TicketSecret::new("pvespiceproxy:test:101:node::sig"),
            tls_port: 61001,
        },
        TicketSecret::new("test-ticket"),
    );
    opts.transport_security = tls;
    let mut session = Session::connect(opts).await.unwrap();
    for (i, expected) in [
        [0x65, 0x43, 0x21, 255],
        [3, 2, 1, 255],
        [0x65, 0x43, 0x21, 255],
        [6, 5, 4, 255],
    ]
    .into_iter()
    .enumerate()
    {
        let frame = timeout(TEST_MESSAGE_TIMEOUT, session.next_frame())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(frame.surface.snapshot().await.unwrap().pixels, expected);
        if i < 3 {
            painted.send(()).await.unwrap();
        }
    }
    session.shutdown().await.unwrap();
    let _ = done.send(());
    server.await.unwrap();
}
