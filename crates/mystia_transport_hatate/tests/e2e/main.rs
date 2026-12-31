//! TLS, QUIC, HTTP/3, Extended CONNECT, draft-17 WebTransport and MOQT.
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![recursion_limit = "512"]

#[path = "../../../mystia_transport_sakuya/tests/e2e/contract.rs"]
mod contract;
#[path = "../../../mystia_transport_sakuya/tests/e2e/network.rs"]
mod network;
use bytes::Bytes;
use hatate_connection::{
    Client, ConnectionCore, ConnectionHandle, Data, HeadersFrame, Http, LayerChoices,
    PseudoHeaders, RequestStreamFrame, Server,
};
use hatate_connection_extended_connect::Headers;
use hatate_connection_web_transport::{self as wt, Handshake, ResponseHeaders, Session};
use hatate_quic_sakuya::{DatagramHandles, LayerAdapter};
use hatate_wire::{Role, error_code::ErrorCode};
use hatate_wire_web_transport::{
    WtInitialMaxData, WtInitialMaxStreamsBidi, WtInitialMaxStreamsUni,
};
use iku_capsule::{Capsule, CapsuleType};
use iku_pseudo_headers_extended_connect::ExtendedConnect;
use iku_semantics::{
    field::{
        FieldIndexing, FieldLine, FieldName, FieldSection, FieldValue, ReadField, WithIndexing,
    },
    status::StatusCode,
    token::Token,
};
use iku_uri::{Authority, PathAndQuery, Scheme};
use iku_web_transport::{AvailableProtocolsKey, SelectedProtocol, SelectedProtocolKey};
use mystia_transport::{
    CloseState, CommittedEnd, Observation, ReceiveStream, ReliableReset, SendStream, SessionEnd,
    StreamCredit, StreamDirection, Transport,
};
use mystia_transport_hatate::{HatateTransport, NegotiationError, TransportError};
use network::{ClientComposition, Established, ServerComposition, run};
use nitori_codec::EncodeInto as _;
use nitori_hetero::{list::list, sum::Sum2};
use sakuya_connection::v1::close::ApplicationClose;
use sakuya_var_int::VarInt;
use sakuya_wire_v1::application_error::ApplicationErrorCode;
use std::{
    pin::pin,
    sync::{Arc, Mutex},
    task::{Context, Waker},
};
use tokio::task::JoinSet;

/// HTTP/3's application error in the QUIC test composition.
#[derive(Debug, snafu::Snafu)]
#[snafu(display("HTTP/3 closed with {code}"))]
pub struct HttpCloseError {
    code: ErrorCode,
}
type ApplicationCloseError = HttpCloseError;
impl From<ErrorCode> for HttpCloseError {
    fn from(code: ErrorCode) -> Self {
        Self { code }
    }
}
impl ApplicationClose for HttpCloseError {
    fn code(&self) -> ApplicationErrorCode {
        ApplicationErrorCode::new(self.code.value())
    }
}
type Layer<C> = LayerAdapter<Established<C>, DatagramHandles<Established<C>>>;
type Shared<C> = Arc<Mutex<ConnectionCore<C>>>;
type Handle<C> = ConnectionHandle<Shared<C>>;
type Running<C, R> = wt::RunningSession<Shared<C>, R, Arc<Mutex<wt::SessionCore<Shared<C>, R>>>>;

macro_rules! http3 {
    ($http:ident, $role:expr, $quic:ty) => {
        struct $http;
        hatate_connection::composition!(
            impl for $http: LayerChoices<Layer<$quic>>, [
                Http,
                hatate_connection_extended_connect::Part,
                hatate_connection_datagram::Part,
                hatate_connection_web_transport::Part,
            ]
        );
        impl $http {
            fn start(layer: Established<$quic>, tasks: &mut JoinSet<()>, limit: u32) -> Handle<Self> {
                let layer = LayerAdapter::try_with_datagrams(layer).unwrap();
                let mut config = wt::Config::enabled();
                let streams = VarInt::from_u32(limit);
                config.settings.initial_max_streams_uni =
                    Some(WtInitialMaxStreamsUni::new(streams).unwrap());
                config.settings.initial_max_streams_bidi =
                    Some(WtInitialMaxStreamsBidi::new(streams).unwrap());
                config.settings.initial_max_data =
                    Some(WtInitialMaxData::new(VarInt::from_u32(64)));
                let parts = hatate_connection::protocol::PartLocals(list![
                    (),
                    hatate_connection_extended_connect::Settings::enabled(),
                    hatate_connection_datagram::Config::enabled(),
                    config,
                ]);
                let core = ConnectionCore::<Self>::with_settings(
                    layer, $role, Default::default(), parts,
                ).unwrap();
                let shared = Arc::new(Mutex::new(core));
                let driver = hatate_connection::ConnectionDriver::new(shared.clone()).unwrap();
                tasks.spawn_local(async move { let _ = driver.await; });
                ConnectionHandle::new(shared).unwrap()
            }
        }
    };
}
http3!(ClientHttp, Role::Client, ClientComposition);
http3!(ServerHttp, Role::Server, ServerComposition);

fn allow<T>(value: T) -> WithIndexing<T> {
    WithIndexing {
        value,
        indexing: FieldIndexing::Allow,
    }
}
fn protocols(name: &'static str, value: &'static str) -> FieldSection {
    let mut fields = FieldSection::new();
    fields.append(FieldLine::with_default_indexing(
        FieldName::from_static(name).unwrap(),
        FieldValue::from_static(value).unwrap(),
    ));
    fields
}

fn connect_headers() -> Headers {
    Headers {
        pseudo: PseudoHeaders::Request(Sum2::V1(ExtendedConnect {
            method_indexing: FieldIndexing::Allow,
            protocol: allow(Token::from_static("webtransport-h3").unwrap()),
            scheme: allow(Scheme::HTTPS),
            authority: Some(allow(Authority::new(b"example.com").unwrap())),
            path: allow(PathAndQuery::from_static("/moq").unwrap()),
        })),
        fields: protocols("wt-available-protocols", "\"moqt-23\", \"moqt-22\""),
    }
}

async fn open_session(http: Handle<ClientHttp>) -> (Running<ClientHttp, Client>, SelectedProtocol) {
    http.peer_settings(|_| ()).await.unwrap();
    let mut request = http.open_request().await.unwrap();
    HeadersFrame(connect_headers())
        .encode_into(request.send.part_mut::<Http>())
        .await
        .unwrap();
    let session = Session::declare(request).unwrap();
    let head = session.read_response::<ResponseHeaders>().await.unwrap();
    let headers = head.headers.unwrap();
    assert_eq!(headers.status().get(), 200);
    let selected = headers
        .fields()
        .read_field(SelectedProtocolKey)
        .unwrap()
        .unwrap();

    let Handshake::Established(core) = head.handshake else {
        panic!("server rejected the session")
    };
    (
        core.run_with(|core| Arc::new(Mutex::new(core))).unwrap(),
        selected,
    )
}
async fn accept_session(
    http: Handle<ServerHttp>,
    selection: &'static str,
) -> Running<ServerHttp, Server> {
    let mut request = http.accept_request().await.unwrap();
    let Some(RequestStreamFrame::Headers(headers)) = request
        .receive
        .part_mut::<Http>()
        .next_frame::<Headers>()
        .await
        .unwrap()
    else {
        panic!("missing CONNECT")
    };
    let headers = headers.unwrap();
    let PseudoHeaders::Request(Sum2::V1(connect)) = headers.pseudo else {
        panic!("missing Extended CONNECT")
    };
    assert_eq!(
        connect.protocol.value,
        Token::from_static("webtransport-h3").unwrap()
    );
    let offered = headers
        .fields
        .read_field(AvailableProtocolsKey)
        .unwrap()
        .unwrap();
    assert_eq!(offered.protocols()[0].as_str(), "moqt-23");
    http.peer_settings(|_| ()).await.unwrap();
    let session = Session::declare(request).unwrap();
    let response = Headers {
        pseudo: PseudoHeaders::Response(allow(StatusCode::new(200).unwrap())),
        fields: protocols("wt-protocol", selection),
    };
    let Handshake::Established(core) = session.write_response(response).await.unwrap() else {
        panic!("session not established")
    };
    core.run_with(|core| Arc::new(Mutex::new(core))).unwrap()
}

struct Pair {
    client: Running<ClientHttp, Client>,
    server: Running<ServerHttp, Server>,
    selected: SelectedProtocol,
    _tasks: JoinSet<()>,
    _quic: network::Pair,
}
async fn pair() -> Pair {
    configured("\"moqt-23\"", 4).await
}
async fn configured(selection: &'static str, limit: u32) -> Pair {
    let quic = network::connect(b"h3", Some(VarInt::from_u32(65535))).await;
    let mut tasks = JoinSet::new();
    let client = ClientHttp::start(quic.client.clone(), &mut tasks, limit);
    let server = ServerHttp::start(quic.server.clone(), &mut tasks, limit);
    let ((client, selected), server) =
        tokio::join!(open_session(client), accept_session(server, selection));
    Pair {
        client,
        server,
        selected,
        _tasks: tasks,
        _quic: quic,
    }
}
#[test]
fn setup_subscription_objects_and_datagrams() {
    contract::check_send!(HatateTransport<Shared<ClientHttp>>);
    contract::check_send!(HatateTransport<Shared<ServerHttp>>);
    fn check_driver<T: Send>(_: &T) {
        contract::assert_send::<T>()
    }
    run(async {
        let pair = pair().await;
        let (client, left) = HatateTransport::new(pair.client, 17, Some(&pair.selected)).unwrap();
        let (server, right) = HatateTransport::new(pair.server, 17, Some(&pair.selected)).unwrap();
        check_driver(&left);
        check_driver(&right);
        tokio::join!(left, right, contract::moqt(client, server, true));
    });
}
#[test]
fn skip_capsules_preserve_stream_headers_and_complete_cancelled_close() {
    run(async {
        let mut pair = pair().await;
        let (server, right) = HatateTransport::new(pair.server, 17, Some(&pair.selected)).unwrap();
        let right = tokio::task::spawn_local(right);
        // A host may already have written capsules before transferring CONNECT.
        let kind = CapsuleType::new(VarInt::from_u32(5));
        pair.client
            .writer
            .write_capsule(Capsule::new(kind, *b"unknown").unwrap())
            .await
            .unwrap();
        pair.client.writer.request_drain().await.unwrap();
        let (client, left) = HatateTransport::new(pair.client, 17, Some(&pair.selected)).unwrap();
        let left = tokio::task::spawn_local(left);
        contract::streams(&client, &server).await;
        assert!(matches!(
            client
                .close(0, Bytes::from_static(b"\xff"))
                .await
                .unwrap_err()
                .as_ref(),
            TransportError::Encoding { .. }
        ));
        assert!(matches!(
            client
                .close(0, Bytes::from(vec![b'a'; 1025]))
                .await
                .unwrap_err()
                .as_ref(),
            TransportError::Length { .. }
        ));
        assert_eq!(client.close_state(), CloseState::Open);
        let reason = Bytes::from_static("结束".as_bytes());
        assert!(
            pin!(client.close(45, reason.clone()))
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        assert_eq!(client.close_state(), CloseState::Closing);
        assert!(client.open_unidirectional().await.is_err());
        assert!(
            matches!(server.ended().await,SessionEnd::Peer{signal:Observation::Application(45),reason:r} if r==reason)
        );
        assert!(matches!(client.ended().await, SessionEnd::Local));
        assert!(matches!(
            client
                .can_open(StreamDirection::Bidirectional)
                .unwrap_err()
                .as_ref(),
            TransportError::Ended {
                end: wt::SessionEnd::LocallyClosed
            }
        ));
        assert!(matches!(
            server
                .can_open(StreamDirection::Unidirectional)
                .unwrap_err()
                .as_ref(),
            TransportError::Ended {
                end: wt::SessionEnd::PeerClosed
            }
        ));
        left.await.unwrap();
        right.await.unwrap();
    });
}
#[test]
fn reject_other_versions_and_protocols() {
    run(async {
        let pair = configured("\"moqt-22\"", 4).await;
        assert!(matches!(
            HatateTransport::new(pair.client, 7, Some(&pair.selected)),
            Err(NegotiationError::Draft)
        ));
        assert!(matches!(
            HatateTransport::new(pair.server, 17, Some(&pair.selected)),
            Err(NegotiationError::Protocol)
        ));
    });
}
#[test]
fn unpolled_driver_drop_ends_all_observers() {
    run(async {
        let pair = pair().await;
        let (client, driver) = HatateTransport::new(pair.client, 17, Some(&pair.selected)).unwrap();
        drop(driver);
        assert!(
            matches!(client.ended().await,SessionEnd::Failed(e) if matches!(e.as_ref(),TransportError::Ended{end:wt::SessionEnd::DriverDropped}))
        );
        assert_eq!(client.close_state(), CloseState::Ended);
    });
}

#[test]
fn bare_http_codes_are_not_application_zero() {
    use hatate_wire_web_transport::{SessionId, StreamHeader, StreamStart, WT_SESSION_GONE};
    use mystia_transport::SendStream;
    use nitori_codec::host::EncodeHostExt as _;
    use nitori_io::{KnownLen, calls::WriteAllHostExt as _};
    use sakuya_connection::prelude::{OpenStreams, ResetStream, StopStream};
    run(async {
        let pair = pair().await;
        let session = SessionId::try_from(pair.client.session.id().get()).unwrap();
        let (server, driver) = HatateTransport::new(pair.server, 17, Some(&pair.selected)).unwrap();
        let driver = tokio::task::spawn_local(driver);
        // An ordinary WT sender can only supply mapped application codes.
        // Drive this peer one layer down, with an actual WT stream header.
        for code in [ErrorCode::H3_NO_ERROR, WT_SESSION_GONE] {
            let (mut tx, mut rx) = pair._quic.client.open_bi().await.unwrap();
            let header = StreamHeader::new(StreamStart::Bidirectional, session);
            let mut bytes = vec![0; header.known_len()];
            bytes.as_mut_slice().sync_encode_unpin(header).unwrap();
            tx.write_all_unpin(bytes.as_slice(), ()).await.unwrap();
            let mut incoming = server.accept_bidirectional().await.unwrap();
            let raw = ApplicationErrorCode::new(code.value());
            rx.stop(raw).unwrap();
            tx.reset(raw).unwrap();
            contract::peer_signals(
                &mut incoming.receive,
                &mut incoming.send,
                code.value().get(),
                false,
            )
            .await;
            incoming.send.reset(55).unwrap();
        }
        let idle = server.open_unidirectional().await.unwrap();
        driver.abort();
        assert!(driver.await.unwrap_err().is_cancelled());
        assert!(matches!(idle.stopped().await, Observation::Failed(_)));
        assert!(matches!(server.ended().await, SessionEnd::Failed(_)));
    });
}

#[test]
fn cancelled_open_returns_webtransport_credit() {
    run(async {
        let pair = configured("\"moqt-23\"", 1).await;
        let (client, left) = HatateTransport::new(pair.client, 17, Some(&pair.selected)).unwrap();
        let (server, right) = HatateTransport::new(pair.server, 17, Some(&pair.selected)).unwrap();
        tokio::join!(left, right, async {
            contract::credit(&client, &server).await;
            client.close(0, Bytes::new()).await.unwrap();
        });
    });
}

#[test]
fn reject_missing_wt_protocol() {
    run(async {
        let pair = pair().await;
        assert!(matches!(
            HatateTransport::new(pair.client, 17, None),
            Err(NegotiationError::Protocol)
        ));
    });
}

#[test]
fn peer_close_precedes_fin_and_interrupts_local_close() {
    run(async {
        let quic = network::connect(b"h3", Some(VarInt::from_u32(65535))).await;
        let mut tasks = JoinSet::new();
        let client = ClientHttp::start(quic.client.clone(), &mut tasks, 4);
        let server = ServerHttp::start(quic.server.clone(), &mut tasks, 4);
        // Use an HTTP/3 client directly so the capsule and FIN are separate.
        client.peer_settings(|_| ()).await.unwrap();
        let mut request = client.open_request().await.unwrap();
        HeadersFrame(connect_headers())
            .encode_into(request.send.part_mut::<Http>())
            .await
            .unwrap();
        let running = accept_session(server, "\"moqt-23\"").await;
        let rx = request.receive.part_mut::<Http>();
        let selected = {
            let Some(RequestStreamFrame::Headers(head)) = rx.next_frame::<Headers>().await.unwrap()
            else {
                panic!("missing CONNECT response")
            };
            head.unwrap()
                .fields
                .read_field(SelectedProtocolKey)
                .unwrap()
                .unwrap()
        };
        let (transport, driver) = HatateTransport::new(running, 17, Some(&selected)).unwrap();
        let task = tokio::spawn(driver);
        // WT_CLOSE_SESSION (0x2843), length 8, code 42 and UTF-8 reason.
        Data(*b"\x68\x43\x08\x00\x00\x00\x2agone")
            .encode_into(request.send.part_mut::<Http>())
            .await
            .unwrap();
        // Server FIN proves that the WT driver processed the capsule.
        assert!(rx.next_frame::<Headers>().await.unwrap().is_none());
        assert_eq!(transport.close_state(), CloseState::Ended);
        assert!(
            pin!(transport.ended())
                .poll(&mut Context::from_waker(Waker::noop()))
                .is_pending()
        );
        let error = transport.close(17, Bytes::new()).await.unwrap_err();
        assert!(
            matches!(error.as_ref(),TransportError::Close{source:wt::CloseSessionError::Inactive{source}} if source.end==wt::SessionEnd::PeerClosed),
            "{error:?}"
        );
        assert!(!task.is_finished());
        request.send.take::<Http>().value.finish().unwrap();
        assert!(
            matches!(transport.ended().await,SessionEnd::Peer{signal:Observation::Application(42),reason} if reason==b"gone"[..])
        );
        assert!(Arc::ptr_eq(
            &error,
            &transport.close(18, Bytes::new()).await.unwrap_err()
        ));
        task.await.unwrap();
    });
}

#[test]
fn reset_preserves_the_first_local_code_and_accepts_automatic_resets() {
    use nitori_io::calls::WriteAllHostExt as _;
    run(async {
        let pair = pair().await;
        let (client, left) = HatateTransport::new(pair.client, 17, Some(&pair.selected)).unwrap();
        let (server, right) = HatateTransport::new(pair.server, 17, Some(&pair.selected)).unwrap();
        tokio::join!(left, right, async {
            let mut local = client.open_unidirectional().await.unwrap();
            let mut remote = server.accept_unidirectional().await.unwrap();
            local.reset(11).unwrap();
            local.reset(12).unwrap();
            assert_eq!(
                contract::read_one(&mut remote)
                    .await
                    .unwrap_err()
                    .application_code()
                    .unwrap()
                    .get(),
                11
            );
            assert_eq!(
                local.all_data_committed().await.unwrap(),
                CommittedEnd::Reset {
                    code: 11,
                    app_offset: 0
                }
            );
            local.reset(13).unwrap();

            let mut tx = client.open_unidirectional().await.unwrap();
            tx.write_all_unpin(&b"buffered"[..], ()).await.unwrap();
            let mut rx = server.accept_unidirectional().await.unwrap();
            assert_eq!(
                contract::read_one(&mut rx).await.unwrap(),
                Some(Bytes::from_static(b"b"))
            );
            rx.stop_sending(99).unwrap();
            rx.stop_sending(100).unwrap();
            assert!(matches!(
                contract::read_one(&mut rx).await,
                Err(wt::StreamError::Ended { .. })
            ));
            assert!(matches!(tx.stopped().await, Observation::Application(99)));
            tx.reset(101).unwrap();

            // Exchange another stream through FIN and ACK on the same
            // lossless connection so the automatic reset is acknowledged.
            let mut next = client.open_unidirectional().await.unwrap();
            next.finish().unwrap();
            let mut peer = server.accept_unidirectional().await.unwrap();
            assert!(contract::read_one(&mut peer).await.unwrap().is_none());
            next.all_data_committed().await.unwrap();
            // Keep the STOP code to avoid an earlier code-conflict
            // refusal. A changed prefix excludes a duplicate request.
            let refused = tx.reset_at(99, 1).unwrap_err();
            let mystia_transport_hatate::SendStreamError::Reset {
                source:
                    wt::ResetError::Stream {
                        source: sakuya_connection_reset_stream_at::ResetAtError::Stream { source },
                    },
            } = refused
            else {
                panic!("expected a terminal QUIC reset, got {refused:?}")
            };
            // The nested terminal state type belongs to the stream crate,
            // which this HTTP adapter does not import.
            assert!(
                std::error::Error::source(&source)
                    .unwrap()
                    .to_string()
                    .ends_with("DataRecvd"),
                "{source:?}"
            );
            tx.reset(103).unwrap();
            client.close(0, Bytes::new()).await.unwrap();
        });
    });
}
