use super::proxmox::{accept_tunnel, tls_fixture};
use super::*;

async fn listener() -> TcpListener {
    TcpListener::bind(("127.0.0.1", 0)).await.unwrap()
}
async fn advertise_display(main: &mut (impl AsyncRead + AsyncWrite + Unpin)) {
    write_test_main_init(main, TEST_SESSION_ID).await;
    assert_eq!(
        read_mini_message(main).await.0,
        main_client::ATTACH_CHANNELS
    );
    write_single_display_list(main).await;
}
async fn paint(display: &mut (impl AsyncRead + AsyncWrite + Unpin)) {
    let surface: Vec<_> = [0, 1, 1, SurfaceFormat::Xrgb32 as u32, 1]
        .into_iter()
        .flat_map(u32::to_le_bytes)
        .collect();
    write_mini_message(
        display,
        oxide_spice_protocol::display_server::SURFACE_CREATE,
        &surface,
    )
    .await;
    write_mini_message(
        display,
        oxide_spice_protocol::display_server::DRAW_COPY,
        &one_pixel_draw_copy([1, 2, 3, 0]),
    )
    .await;
}

#[tokio::test]
async fn channel_ports_routes_main_and_display_and_never_retries_bad_tls_in_clear() {
    for (main_tls, untrusted) in [(true, false), (false, false), (false, true)] {
        let plain = listener().await;
        let secure = listener().await;
        let (acceptor, tls) = tls_fixture("node");
        let secure_channels = [if main_tls {
            ChannelType::Main
        } else {
            ChannelType::Display
        }]
        .into_iter()
        .collect();
        let mut opts = ConnectOptions::for_endpoint(
            ConnectionEndpoint::ChannelPorts {
                host: "127.0.0.1".into(),
                port: plain.local_addr().unwrap().port(),
                tls_port: secure.local_addr().unwrap().port(),
                secure_channels,
            },
            TicketSecret::new("test-ticket"),
        );
        opts.transport_security = if untrusted {
            tls_fixture("other").1
        } else {
            tls
        };
        let (done, closed) = tokio::sync::oneshot::channel::<()>();
        let server = tokio::spawn(async move {
            let key = RsaPrivateKey::new(&mut OsRng, 1024).unwrap();
            let mut main: BoxedStream = if main_tls {
                Box::pin(
                    acceptor
                        .accept(secure.accept().await.unwrap().0)
                        .await
                        .unwrap(),
                )
            } else {
                Box::pin(plain.accept().await.unwrap().0)
            };
            accept_link(&mut main, &key, 0, ChannelType::Main, 0).await;
            advertise_display(&mut main).await;
            let mut display: BoxedStream = if main_tls {
                Box::pin(plain.accept().await.unwrap().0)
            } else {
                let result = acceptor.accept(secure.accept().await.unwrap().0).await;
                if untrusted {
                    assert!(result.is_err());
                    assert!(
                        timeout(Duration::from_millis(200), plain.accept())
                            .await
                            .is_err(),
                        "retried Display in clear"
                    );
                    return;
                }
                Box::pin(result.unwrap())
            };
            accept_link(&mut display, &key, TEST_SESSION_ID, ChannelType::Display, 0).await;
            assert_eq!(
                read_mini_message(&mut display).await.0,
                oxide_spice_protocol::display_client::INIT
            );
            paint(&mut display).await;
            let _ = closed.await;
        });
        let result = timeout(TEST_MESSAGE_TIMEOUT, Session::connect(opts))
            .await
            .unwrap();
        if untrusted {
            assert!(matches!(result, Err(ClientError::Tls(_))));
        } else {
            let mut session = result.unwrap();
            let frame = timeout(TEST_MESSAGE_TIMEOUT, session.next_frame())
                .await
                .unwrap()
                .unwrap();
            assert_eq!(
                frame.surface.snapshot().await.unwrap().pixels,
                [3, 2, 1, 255]
            );
            session.shutdown().await.unwrap();
        }
        let _ = done.send(());
        timeout(TEST_MESSAGE_TIMEOUT, server)
            .await
            .unwrap()
            .unwrap();
    }
}

type Ticket = (
    u64,
    MigrationDestination,
    tokio::sync::oneshot::Sender<ProxyMigrationTarget>,
);
#[derive(Debug)]
struct Caller(mpsc::UnboundedSender<Ticket>);
impl ProxyMigrationTickets for Caller {
    fn request(
        &self,
        id: u64,
        destination: &MigrationDestination,
        reply: tokio::sync::oneshot::Sender<ProxyMigrationTarget>,
    ) -> Result<(), ClientError> {
        self.0
            .send((id, destination.clone(), reply))
            .map_err(|_| ClientError::TaskTerminated)
    }
}
use oxide_spice_protocol::MigrationDestination;
fn destination() -> Vec<u8> {
    let host = b"target.invalid\0";
    let subject = b"O=Cluster,CN=target\0";
    let mut d = Vec::new();
    d.extend(0u16.to_le_bytes());
    d.extend(61002u16.to_le_bytes());
    for n in [host.len(), 20, subject.len(), 20 + host.len()] {
        d.extend((n as u32).to_le_bytes());
    }
    d.extend(host);
    d.extend(subject);
    d
}

#[tokio::test]
async fn proxy_migration_cancels_stale_tickets_and_moves_display_using_new_identity() {
    timeout(Duration::from_secs(12), async {
        let source = listener().await;
        let target = listener().await;
        let source_port = source.local_addr().unwrap().port();
        let target_port = target.local_addr().unwrap().port();
        let (src_tls, source_security) = tls_fixture("source");
        let (dst_tls, target_security) = tls_fixture("target");
        let (tx, mut requests) = mpsc::unbounded_channel();
        let mut opts = ConnectOptions::for_endpoint(
            ConnectionEndpoint::HttpConnect {
                proxy_host: "127.0.0.1".into(),
                proxy_port: source_port,
                target: TicketSecret::new("old-route"),
                tls_port: 61001,
            },
            TicketSecret::new("test-ticket"),
        );
        opts.transport_security = source_security;
        opts.proxy_migration_tickets = Some(Arc::new(Caller(tx)));
        let (go, issued) = tokio::sync::oneshot::channel();
        let (stop_source, source_done) = tokio::sync::oneshot::channel::<()>();
        let source_task = tokio::spawn(async move {
            let key = RsaPrivateKey::new(&mut OsRng, 1024).unwrap();
            let mut main = accept_tunnel(&source, &src_tls, "old-route:61001").await;
            accept_link(&mut main, &key, 0, ChannelType::Main, 0).await;
            advertise_display(&mut main).await;
            let mut display = accept_tunnel(&source, &src_tls, "old-route:61001").await;
            accept_link(&mut display, &key, TEST_SESSION_ID, ChannelType::Display, 0).await;
            read_mini_message(&mut display).await;
            write_mini_message(&mut main, main_server::MIGRATE_BEGIN, &destination()).await;
            issued.await.unwrap();
            write_mini_message(&mut main, common_server::PING, &[7; 12]).await;
            assert_eq!(
                read_mini_message(&mut main).await,
                (oxide_spice_protocol::common_client::PONG, vec![7; 12])
            );
            write_mini_message(&mut main, main_server::MIGRATE_CANCEL, &[]).await;
            write_mini_message(&mut main, main_server::MIGRATE_BEGIN, &destination()).await;
            assert_eq!(
                read_mini_message(&mut main).await.0,
                main_client::MIGRATE_CONNECT_ERROR
            );
            write_mini_message(&mut main, main_server::MIGRATE_BEGIN, &destination()).await;
            assert_eq!(
                read_mini_message(&mut main).await.0,
                main_client::MIGRATE_CONNECTED
            );
            write_mini_message(&mut display, common_server::MIGRATE, &0u32.to_le_bytes()).await;
            write_mini_message(&mut main, main_server::MIGRATE_END, &[]).await;
            let _ = source_done.await;
        });
        let (stop_target, target_done) = tokio::sync::oneshot::channel::<()>();
        let target_task = tokio::spawn(async move {
            let key = RsaPrivateKey::new(&mut OsRng, 1024).unwrap();
            let mut main = accept_tunnel(&target, &dst_tls, "fresh-route:61002").await;
            accept_link_ticket(
                &mut main,
                &key,
                TEST_SESSION_ID,
                ChannelType::Main,
                0,
                b"fresh-password\0",
            )
            .await;
            let mut display = accept_tunnel(&target, &dst_tls, "fresh-route:61002").await;
            accept_link_ticket(
                &mut display,
                &key,
                TEST_SESSION_ID,
                ChannelType::Display,
                0,
                b"fresh-password\0",
            )
            .await;
            assert_eq!(
                read_mini_message(&mut display).await.0,
                oxide_spice_protocol::display_client::INIT
            );
            assert_eq!(
                read_mini_message(&mut main).await.0,
                main_client::MIGRATE_END
            );
            write_test_main_init(&mut main, TEST_SESSION_ID).await;
            paint(&mut display).await;
            let _ = target_done.await;
        });
        let mut session = Session::connect(opts).await.unwrap();
        let (first, _, stale) = requests.recv().await.unwrap();
        go.send(()).unwrap();
        let (second, _, decline) = requests.recv().await.unwrap();
        assert!(first < second);
        assert!(stale.is_closed());
        drop(decline);
        let (third, d, reply) = requests.recv().await.unwrap();
        assert!(second < third);
        assert_eq!(
            (
                d.host.as_str(),
                d.secure_port,
                d.certificate_subject.as_deref()
            ),
            ("target.invalid", 61002, Some("O=Cluster,CN=target"))
        );
        let TransportSecurity::Tls {
            server_name,
            client_config,
        } = target_security
        else {
            unreachable!()
        };
        assert!(
            reply
                .send(ProxyMigrationTarget {
                    proxy_host: "127.0.0.1".into(),
                    proxy_port: target_port,
                    tls_port: 61002,
                    routing_ticket: TicketSecret::new("fresh-route"),
                    ticket: TicketSecret::new("fresh-password"),
                    tls: MigrationTlsConfiguration {
                        server_name,
                        client_config
                    }
                })
                .is_ok()
        );
        let frame = session.next_frame().await.unwrap();
        assert_eq!(
            frame.surface.snapshot().await.unwrap().pixels,
            [3, 2, 1, 255]
        );
        session.shutdown().await.unwrap();
        let _ = stop_source.send(());
        let _ = stop_target.send(());
        source_task.await.unwrap();
        target_task.await.unwrap();
    })
    .await
    .unwrap();
}
