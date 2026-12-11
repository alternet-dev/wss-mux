use tokio_tungstenite::tungstenite::Message as WsMessage;
use wss_mux::envelope::{ClientFrame, ServerFrame};
use wss_mux::error::ProtocolError;

use crate::common::{
    connect_ws, recv_close_code, recv_error_frame, recv_message, send_frame, send_text, sign_token,
    sign_token_with_offsets, spawn_server, test_state_with_manifest,
};

#[test]
fn v1_error_taxonomy_is_closed() {
    // Use the same rows for the fixtures and the exhaustive match. A new
    // ProtocolError must fail to compile here until the contract changes.
    macro_rules! check_errors {
        ($($variant:ident $({ id: $id:expr })? => $expected:expr),+ $(,)?) => {
            for error in [$(ProtocolError::$variant $({ id: $id })?),+] {
                let expected = match error {
                    $(ProtocolError::$variant { .. } => $expected),+
                };
                let ServerFrame::Error { code, .. } = error.to_frame() else {
                    panic!("expected an error frame for {error:?}");
                };
                let close = error.close_code();
                assert_eq!((code.as_str(), close), expected, "{error:?}");
                if let Some(close) = close {
                    assert!((4400..=4499).contains(&close), "{code} closed with {close}");
                }
            }
        };
    }

    check_errors! {
        UnknownFrameType => ("unknown_frame_type", Some(4400)),
        BadFrame => ("bad_frame", Some(4400)),
        Unauthenticated { id: None } => ("unauthenticated", Some(4401)),
        ExpiredToken => ("expired_token", Some(4401)),
        UnknownStream { id: "s1".into() } => ("unknown_stream", None),
        UnauthorizedSubscribe { id: "s1".into() } => ("unauthorized_subscribe", None),
        UnauthorizedPublish { id: "p1".into() } => ("unauthorized_publish", None),
        DuplicateSubscriptionId { id: "s1".into() } => ("duplicate_subscription_id", None),
        PublishPayloadTooLarge { id: "p1".into() } => ("publish_payload_too_large", None),
        RateLimited { id: None } => ("rate_limited", None),
        Overflow { id: "s1".into() } => ("overflow", None),
    }
}

#[tokio::test]
async fn bad_frame_emits_error_and_closes_4400() {
    let state = test_state_with_manifest();
    let addr = spawn_server(state).await;
    let mut ws = connect_ws(addr).await;

    send_text(&mut ws, "not valid json".into()).await;

    let (code, id) = recv_error_frame(&mut ws).await;
    assert_eq!(code, "bad_frame");
    assert_eq!(id, None);
    assert_eq!(recv_close_code(&mut ws).await, 4400);
}

#[tokio::test]
async fn unknown_frame_type_emits_error_and_closes_4400() {
    let state = test_state_with_manifest();
    let addr = spawn_server(state).await;
    let mut ws = connect_ws(addr).await;

    send_frame(
        &mut ws,
        &ClientFrame::Auth {
            token: sign_token(&["role:member"]),
        },
    )
    .await;
    send_text(&mut ws, r#"{"type":"nope"}"#.into()).await;

    let (code, _) = recv_error_frame(&mut ws).await;
    assert_eq!(code, "unknown_frame_type");
    assert_eq!(recv_close_code(&mut ws).await, 4400);
}

#[tokio::test]
async fn binary_frame_emits_bad_frame_and_closes_4400() {
    let state = test_state_with_manifest();
    let addr = spawn_server(state).await;
    let mut ws = connect_ws(addr).await;

    use futures_util::SinkExt;
    ws.send(WsMessage::Binary(vec![0, 1, 2]))
        .await
        .expect("send");

    let (code, _) = recv_error_frame(&mut ws).await;
    assert_eq!(code, "bad_frame");
    assert_eq!(recv_close_code(&mut ws).await, 4400);
}

#[tokio::test]
async fn subscribe_before_auth_emits_unauthenticated_and_closes_4401() {
    let state = test_state_with_manifest();
    let addr = spawn_server(state).await;
    let mut ws = connect_ws(addr).await;

    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            id: "s1".into(),
            stream: "chat_messages".into(),
            key: None,
        },
    )
    .await;

    let WsMessage::Text(frame) = recv_message(&mut ws).await else {
        panic!("expected an error frame");
    };
    assert_eq!(
        serde_json::from_str::<ServerFrame>(frame.as_str()).unwrap(),
        ServerFrame::Error {
            code: "unauthenticated".into(),
            message: "non-auth frame before auth".into(),
            id: Some("s1".into()),
        }
    );
    assert_eq!(recv_close_code(&mut ws).await, 4401);
}

#[tokio::test]
async fn expired_token_emits_expired_and_closes_4401() {
    let state = test_state_with_manifest();
    let addr = spawn_server(state).await;
    let mut ws = connect_ws(addr).await;

    let token = sign_token_with_offsets(&["role:member"], -7200, -3600);
    send_frame(&mut ws, &ClientFrame::Auth { token }).await;

    let (code, id) = recv_error_frame(&mut ws).await;
    assert_eq!(code, "expired_token");
    assert_eq!(id, None);
    assert_eq!(recv_close_code(&mut ws).await, 4401);
}

#[test]
fn invalid_signature_emits_unauthenticated_and_closes_4401() {
    use std::io;
    use std::sync::{Arc, Mutex};

    #[derive(Clone, Default)]
    struct Logs(Arc<Mutex<Vec<u8>>>);

    impl io::Write for Logs {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0.lock().unwrap().write(bytes)
        }

        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let logs = Logs::default();
    let writer = logs.clone();
    let subscriber = tracing_subscriber::fmt()
        .with_max_level(tracing::Level::DEBUG)
        .with_ansi(false)
        .with_writer(move || writer.clone())
        .finish();
    let token = "eyJ0eXAiOiJKV1QiLCJhbGciOiJIUzI1NiJ9.eyJpc3MiOiJ4IiwiaWF0IjoxLCJleHAiOjk5OTk5OTk5OTksInN1YiI6IngiLCJwcmluY2lwYWxzIjpbXX0.aaaaaa";

    tracing::subscriber::with_default(subscriber, || {
        tokio_test::block_on(async {
            let state = test_state_with_manifest();
            let addr = spawn_server(state).await;
            let mut ws = connect_ws(addr).await;

            send_frame(
                &mut ws,
                &ClientFrame::Auth {
                    token: token.into(),
                },
            )
            .await;

            let WsMessage::Text(frame) = recv_message(&mut ws).await else {
                panic!("expected an error frame");
            };
            assert_eq!(
                serde_json::from_str::<ServerFrame>(frame.as_str()).unwrap(),
                ServerFrame::Error {
                    code: "unauthenticated".into(),
                    message: "auth failed".into(),
                    id: None,
                }
            );
            assert_eq!(recv_close_code(&mut ws).await, 4401);
        });
    });

    let bytes = logs.0.lock().unwrap();
    let output = std::str::from_utf8(&bytes).unwrap();
    assert!(
        !output.contains(token),
        "debug logs contain the refused token"
    );
    assert!(
        output.lines().any(|line| line.contains("DEBUG")
            && line.contains("WebSocket token validation failed")
            && line.contains("InvalidSignature")),
        "expected the rejection reason at debug level"
    );
}

#[tokio::test]
async fn subscribe_to_unknown_stream_emits_error_and_stays_open() {
    let state = test_state_with_manifest();
    let addr = spawn_server(state).await;
    let mut ws = connect_ws(addr).await;

    send_frame(
        &mut ws,
        &ClientFrame::Auth {
            token: sign_token(&["role:member"]),
        },
    )
    .await;
    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            id: "s1".into(),
            stream: "no-such-stream".into(),
            key: None,
        },
    )
    .await;

    let (code, id) = recv_error_frame(&mut ws).await;
    assert_eq!(code, "unknown_stream");
    assert_eq!(id.as_deref(), Some("s1"));

    // Connection still works: a valid subscribe afterward doesn't emit an error.
    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            id: "s2".into(),
            stream: "chat_messages".into(),
            key: None,
        },
    )
    .await;
    send_frame(&mut ws, &ClientFrame::Unsubscribe { id: "s2".into() }).await;
}

#[tokio::test]
async fn unauthorized_subscribe_emits_error_and_stays_open() {
    let state = test_state_with_manifest();
    let addr = spawn_server(state).await;
    let mut ws = connect_ws(addr).await;

    send_frame(
        &mut ws,
        &ClientFrame::Auth {
            token: sign_token(&["role:guest"]),
        },
    )
    .await;
    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            id: "s1".into(),
            stream: "chat_messages".into(),
            key: None,
        },
    )
    .await;

    let (code, id) = recv_error_frame(&mut ws).await;
    assert_eq!(code, "unauthorized_subscribe");
    assert_eq!(id.as_deref(), Some("s1"));
}

#[tokio::test]
async fn duplicate_subscription_id_emits_error_and_stays_open() {
    let state = test_state_with_manifest();
    let addr = spawn_server(state).await;
    let mut ws = connect_ws(addr).await;

    send_frame(
        &mut ws,
        &ClientFrame::Auth {
            token: sign_token(&["role:member"]),
        },
    )
    .await;
    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            id: "s1".into(),
            stream: "chat_messages".into(),
            key: None,
        },
    )
    .await;
    send_frame(
        &mut ws,
        &ClientFrame::Subscribe {
            id: "s1".into(),
            stream: "chat_messages".into(),
            key: Some("room-42".into()),
        },
    )
    .await;

    let (code, id) = recv_error_frame(&mut ws).await;
    assert_eq!(code, "duplicate_subscription_id");
    assert_eq!(id.as_deref(), Some("s1"));
}
