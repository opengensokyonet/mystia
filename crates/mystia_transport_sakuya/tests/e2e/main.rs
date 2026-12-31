//! Raw QUIC over an in-memory sakuya network with real TLS.
#![forbid(unsafe_code)]
#![warn(missing_docs)]
#![recursion_limit = "512"]
mod contract;
mod network;
use bytes::Bytes;
use mystia_transport::{DatagramLimits, DatagramLimitsError, Observation, SessionEnd, Transport};
use mystia_transport_sakuya::ApplicationCloseError;
use mystia_transport_sakuya::{AlpnError, SakuyaTransport};
use network::{connect, run};
use nitori_sync::{LocalShare, SendShare, SyncShare};
use sakuya_var_int::VarInt;

#[test]
fn setup_subscription_objects_and_datagrams() {
    run(async {
        let pair = connect(b"moqt-23", Some(VarInt::from_u32(65535))).await;
        contract::moqt(
            SakuyaTransport::<_, SyncShare>::new(pair.client.clone()).unwrap(),
            SakuyaTransport::<_, SyncShare>::new(pair.server.clone()).unwrap(),
            false,
        )
        .await;
    });
}

#[test]
fn streams_and_opaque_close() {
    run(async {
        let pair = connect(b"moqt-23", None).await;
        let client = SakuyaTransport::<_, SyncShare>::new(pair.client.clone()).unwrap();
        let server = SakuyaTransport::<_, SendShare>::new(pair.server.clone()).unwrap();
        assert!(matches!(
            client.datagram_limits(),
            Err(DatagramLimitsError::Unsupported)
        ));
        contract::rejected_datagram(
            &client,
            1,
            mystia_transport::DatagramErrorKind::NotSupported,
        )
        .await;
        contract::streams(&client, &server).await;
        let reason = Bytes::from_static(b"\xff\0");
        client.close(u32::MAX, reason.clone()).await.unwrap();
        assert!(matches!(client.ended().await, SessionEnd::Local));
        assert!(
            matches!(server.ended().await,SessionEnd::Peer{signal:Observation::Application(n),reason:r} if n==u64::from(u32::MAX)&&r==reason)
        );
        assert!(matches!(
            client.datagram_limits(),
            Err(DatagramLimitsError::Ended { .. })
        ));
    });
}

#[test]
fn negotiated_zero_capacity() {
    run(async {
        let pair = connect(b"moqt-23", Some(VarInt::from_u32(2))).await;
        let client = SakuyaTransport::<_, LocalShare>::new(pair.client.clone()).unwrap();
        assert_eq!(
            client.datagram_limits().unwrap(),
            DatagramLimits {
                guaranteed: 0,
                peer: 0
            }
        );
    });
}
#[test]
fn h3_is_not_moqt() {
    run(async {
        let pair = connect(b"h3", None).await;
        assert!(matches!(
            SakuyaTransport::<_, SyncShare>::new(pair.client.clone()),
            Err(AlpnError)
        ));
        assert!(matches!(
            SakuyaTransport::<_, SyncShare>::new(pair.server.clone()),
            Err(AlpnError)
        ));
    });
}

#[test]
fn reset_and_stop_keep_all_62_bits() {
    use sakuya_connection::prelude::{AcceptStreams, ResetStream, StopStream};
    use sakuya_wire_v1::application_error::ApplicationErrorCode;
    run(async {
        let pair = connect(b"moqt-23", None).await;
        let client = SakuyaTransport::<_, SyncShare>::new(pair.client.clone()).unwrap();
        let mut local = client.open_bidirectional().await.unwrap();
        contract::write_one(&mut local.send).await.unwrap();
        let (mut tx, mut rx) = pair.server.accept_bi().await.unwrap();
        let code = ApplicationErrorCode::new(VarInt::MAX);
        rx.stop(code).unwrap();
        tx.reset(code).unwrap();
        contract::peer_signals(&mut local.receive, &mut local.send, VarInt::MAX.get(), true).await;
    });
}

#[test]
fn cancelled_quic_open_does_not_take_credit() {
    run(async {
        let limits = network::Limits {
            unidirectional: 1,
            bidirectional: 1,
            ..Default::default()
        };
        let pair = network::with_limits(b"moqt-23", None, limits).await;
        let client = SakuyaTransport::<_, SyncShare>::new(pair.client.clone()).unwrap();
        let server = SakuyaTransport::<_, SendShare>::new(pair.server.clone()).unwrap();
        contract::credit(&client, &server).await;
    });
}

#[test]
fn movable_streams_and_sessions() {
    use network::{ClientComposition, Established, ServerComposition};
    contract::check_send!(SakuyaTransport<Established<ClientComposition>, SyncShare>);
    contract::check_send!(SakuyaTransport<Established<ServerComposition>, SendShare>);
}

#[test]
fn absent_alpn_is_not_moqt() {
    run(async {
        let pair = network::handshake(None, None, network::Limits::default()).await;
        assert!(pair.client.application_protocol().is_none());
        assert!(matches!(
            SakuyaTransport::<_, LocalShare>::new(pair.client.clone()),
            Err(AlpnError)
        ));
        assert!(matches!(
            SakuyaTransport::<_, LocalShare>::new(pair.server.clone()),
            Err(AlpnError)
        ));
    });
}
#[test]
fn late_close_keeps_peer_diagnostics() {
    use mystia_transport::{StreamCredit, StreamDirection};
    use mystia_transport_sakuya::AdmissionError;
    use sakuya_stream_v1::connection::{CloseReason, ImmediateClose, LayerEnd};
    run(async {
        let pair = connect(b"moqt-23", Some(VarInt::from_u32(65535))).await;
        let client = SakuyaTransport::<_, SyncShare>::new(pair.client.clone()).unwrap();
        let server = SakuyaTransport::<_, SyncShare>::new(pair.server.clone()).unwrap();
        client.close(47, Bytes::from_static(b"peer")).await.unwrap();
        assert!(matches!(server.ended().await, SessionEnd::Peer { .. }));
        let late = server.close(2, Bytes::new()).await.unwrap_err();
        let DatagramLimitsError::Ended { source: limits } = server.datagram_limits().unwrap_err()
        else {
            panic!("missing layer end")
        };
        let credit = server
            .can_open(StreamDirection::Unidirectional)
            .unwrap_err();
        for error in [late, limits, credit] {
            let AdmissionError::Quic { source } = error else {
                panic!("lost peer close")
            };
            assert!(
                matches!(source.end(),LayerEnd::ConnectionClosed(CloseReason::Peer(ImmediateClose::Application(c))) if c.code.get().get()==47 && c.reason_phrase==b"peer"[..])
            );
        }
    });
}

#[test]
fn plain_reset_after_stop_is_idempotent_after_ack() {
    use mystia_transport::{CommittedEnd, ReceiveStream, ReliableReset, SendStream};
    use mystia_transport_sakuya::SendStreamError;
    use sakuya_connection_reset_stream_at::ResetAtError;
    use sakuya_stream_reset_stream_at::send::ResetAtError as StreamResetAtError;
    use sakuya_stream_v1::send::SendTerminalState;

    run(async {
        let pair = connect(b"moqt-23", None).await;
        let client = SakuyaTransport::<_, SyncShare>::new(pair.client.clone()).unwrap();
        let server = SakuyaTransport::<_, SyncShare>::new(pair.server.clone()).unwrap();
        let mut tx = client.open_unidirectional().await.unwrap();
        contract::write_one(&mut tx).await.unwrap();
        let mut rx = server.accept_unidirectional().await.unwrap();
        rx.stop_sending(99).unwrap();
        assert!(matches!(tx.stopped().await, Observation::Application(99)));
        // Raw QUIC can replace the automatic reset with a plain RESET_STREAM.
        tx.reset(99).unwrap();
        assert_eq!(
            tx.all_data_committed().await.unwrap(),
            CommittedEnd::Reset {
                code: 99,
                app_offset: 0,
            }
        );
        let error = tx.reset_at(99, 0).unwrap_err();
        let SendStreamError::ResetAt {
            source:
                ResetAtError::Stream {
                    source: StreamResetAtError::ProtocolTerminal { source },
                },
        } = error
        else {
            panic!("expected a terminal reset, got {error:?}")
        };
        assert_eq!(source.state(), SendTerminalState::ResetRecvd);
        tx.reset(103).unwrap();
    });
}
