use std::sync::Arc;

use crate::connection::SendError;
use crate::envelope::EventEnvelope;
use crate::error::ProtocolError;
use crate::server::metrics::{DropReason, DropReasonLabel, StreamLabel};
use crate::server::AppState;

/// Where an event entered the process. Producer pushes are relayed to
/// peers; peer relay receipts are not (the one-hop guard). Used so a
/// relayed event that matches no local subscription is metered as
/// cross-instance waste.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EventOrigin {
    Producer,
    Peer,
}

#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct DispatchStats {
    pub delivered: usize,
    pub dropped_full: usize,
    pub dropped_closed: usize,
}

/// Fan an event out to every matching subscription. v0.4 model (c):
/// each subscription owns its own channel (sized at subscribe time from
/// the stream's effective `queue_depth`). The dispatcher just sends to
/// that channel — no per-connection shared queue, no in-flight
/// accounting. A full per-sub channel is that subscription overflowing
/// on its own; the connection and its other subscriptions are
/// untouched.
pub fn dispatch(state: &AppState, envelope: EventEnvelope, origin: EventOrigin) -> DispatchStats {
    let mut stats = DispatchStats::default();
    let matches = state.matching_subscriptions(&envelope.stream, envelope.key.as_deref());

    if matches.is_empty() {
        state
            .metrics()
            .events_dropped
            .get_or_create(&DropReasonLabel {
                reason: DropReason::NoSubscribers,
            })
            .inc();
        if origin == EventOrigin::Peer {
            state.metrics().relay_events_unwanted.inc();
        }
        return stats;
    }

    let stream_label = StreamLabel {
        stream: envelope.stream.clone(),
    };
    let envelope = Arc::new(envelope);

    for matched in matches {
        let conn_id = matched.conn_id;
        let sub_id = matched.id;
        let Some((sender, cap)) = matched.sender else {
            // No live channel for this subscription (torn down, or not
            // yet registered with the writer) — treat as closed.
            stats.dropped_closed += 1;
            state
                .metrics()
                .events_dropped
                .get_or_create(&DropReasonLabel {
                    reason: DropReason::ChannelClosed,
                })
                .inc();
            continue;
        };

        // send-queue-depth metric: meaningful only for a bounded sub
        // (`cap == 0` ⇒ unbounded/unlimited, no depth).
        if cap != 0 {
            if let Some(remaining) = sender.capacity() {
                state
                    .metrics()
                    .send_queue_depth
                    .observe(cap.saturating_sub(remaining) as f64);
            }
        }

        match sender.try_send_event(&sub_id, &envelope) {
            Ok(()) => {
                stats.delivered += 1;
                state
                    .metrics()
                    .events_dispatched
                    .get_or_create(&stream_label)
                    .inc();
            }
            Err(SendError::Full) => {
                // This subscription's own channel is full → per-sub
                // overflow. The keep-open error rides the connection
                // *control* channel (the sub's channel is the thing
                // that's full); the subscription alone is dropped, the
                // connection and its other subscriptions keep running.
                let reply = ProtocolError::Overflow { id: sub_id.clone() }.to_outbound();
                state.discard_subscription(
                    conn_id,
                    &sub_id,
                    &envelope.stream,
                    Some(&sender),
                    Some(reply),
                );
                stats.dropped_full += 1;
                state
                    .metrics()
                    .events_dropped
                    .get_or_create(&DropReasonLabel {
                        reason: DropReason::Overflow,
                    })
                    .inc();
            }
            Err(SendError::Closed) => {
                // Receiver gone (writer evicted it / connection tearing
                // down). Drop the stale entry; count as closed.
                state.discard_subscription(conn_id, &sub_id, &envelope.stream, Some(&sender), None);
                stats.dropped_closed += 1;
                state
                    .metrics()
                    .events_dropped
                    .get_or_create(&DropReasonLabel {
                        reason: DropReason::ChannelClosed,
                    })
                    .inc();
            }
        }
    }
    stats
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::connection::{event_channel, outbound_channel, Outbound, SubscriptionItem};
    use crate::envelope::ServerFrame;
    use crate::registry::Binding;
    use serde_json::json;

    fn test_config(queue_depth: usize) -> Config {
        let mut c = Config::new(
            "t".into(),
            crate::config::HandshakeKeyConfig {
                hs256_secret: Some("k".into()),
                ed25519_public_pem: None,
            },
            "p".into(),
        );
        c.queue_depth = queue_depth;
        c.inbound_rate_per_sec = 0;
        c.inbound_burst = 0;
        c
    }

    fn env(stream: &str) -> EventEnvelope {
        EventEnvelope {
            stream: stream.into(),
            key: None,
            payload: json!({}),
        }
    }

    /// Register a subscription end-to-end the way the reader does: a
    /// per-sub channel of `cap` plus a binding in the registry.
    fn subscribe(
        state: &AppState,
        conn: u64,
        sub: &str,
        stream: &str,
        cap: usize,
    ) -> OutboundRxHandle {
        let (tx, rx) = outbound_channel(cap);
        state.register_sub_sender(conn, sub, tx, cap);
        state.registry().subscribe(stream, conn, sub.into(), None);
        OutboundRxHandle(rx)
    }

    // Keeps the per-sub receiver alive in tests (dropping it would make
    // try_send return Closed). `recv` drains synchronously.
    struct OutboundRxHandle(crate::connection::OutboundRx);
    impl OutboundRxHandle {
        fn try_drain(&mut self) -> Vec<Outbound> {
            let mut out = Vec::new();
            while let Ok(v) = self.0.try_recv() {
                out.push(v);
            }
            out
        }
    }

    #[test]
    fn no_subscribers_increments_dropped_metric() {
        let state = AppState::new(test_config(8));
        let stats = dispatch(&state, env("chat_messages"), EventOrigin::Producer);
        assert_eq!(stats.delivered, 0);
        let body = state.metrics().encode();
        assert!(
            body.contains("wss_mux_events_dropped_total{reason=\"no_subscribers\"} 1"),
            "expected no_subscribers drop in metrics body, got:\n{body}"
        );
    }

    #[test]
    fn peer_origin_no_subscribers_is_metered_as_unwanted() {
        let state = AppState::new(test_config(8));
        let _ = dispatch(&state, env("chat_messages"), EventOrigin::Peer);
        let body = state.metrics().encode();
        assert!(
            body.contains("wss_mux_relay_events_unwanted_total 1"),
            "expected peer-origin unwanted relay metered, got:\n{body}"
        );
    }

    #[test]
    fn producer_origin_no_subscribers_does_not_count_as_unwanted() {
        let state = AppState::new(test_config(8));
        let _ = dispatch(&state, env("chat_messages"), EventOrigin::Producer);
        let body = state.metrics().encode();
        assert!(
            !body.contains("wss_mux_relay_events_unwanted_total 1"),
            "producer-origin no-subscriber must NOT be an unwanted relay"
        );
    }

    #[test]
    fn happy_path_delivers_to_the_subscription_channel() {
        let state = AppState::new(test_config(8));
        let mut rx = subscribe(&state, 1, "s1", "chat_messages", 8);

        let stats = dispatch(
            &state,
            EventEnvelope {
                stream: "chat_messages".into(),
                key: None,
                payload: json!({"hello": "world"}),
            },
            EventOrigin::Producer,
        );

        assert_eq!(stats.delivered, 1);
        let drained = rx.try_drain();
        assert_eq!(drained.len(), 1);
        let id = match &drained[0] {
            Outbound::Frame(ServerFrame::Event { id, .. }) => id,
            Outbound::Frame(ServerFrame::Error { .. }) | Outbound::Close { .. } => {
                panic!("expected event frame")
            }
        };
        assert_eq!(id, "s1");
    }

    #[test]
    fn websocket_fanout_shares_the_event_payload() {
        let state = AppState::new(test_config(8));
        let subscribe = |conn, id: &str| {
            let (tx, rx) = event_channel(8);
            state.register_event_sender(
                "chat_messages",
                Binding {
                    conn_id: conn,
                    sub_id: id.into(),
                    key: None,
                },
                tx,
                8,
            );
            rx
        };
        let mut a = subscribe(1, "a");
        let mut b = subscribe(2, "b");
        let stats = dispatch(
            &state,
            EventEnvelope {
                stream: "chat_messages".into(),
                key: None,
                payload: json!({"text": "shared"}),
            },
            EventOrigin::Producer,
        );
        assert_eq!(stats.delivered, 2);
        let Ok(SubscriptionItem::Event { envelope: a, .. }) = a.try_recv() else {
            panic!("first subscriber did not receive an event");
        };
        let Ok(SubscriptionItem::Event { envelope: b, .. }) = b.try_recv() else {
            panic!("second subscriber did not receive an event");
        };
        assert!(Arc::ptr_eq(&a, &b), "fanout copied the envelope");
    }

    #[test]
    fn library_fanout_retains_the_original_payload_until_consumed() {
        let state = AppState::new(test_config(8));
        let mut a = subscribe(&state, 1, "a", "events", 8);
        let mut b = subscribe(&state, 2, "b", "events", 0);
        let payload = serde_json::Value::String("shared event payload".into());
        let original = payload.as_str().unwrap().as_ptr();
        let stats = dispatch(
            &state,
            EventEnvelope {
                stream: "events".into(),
                key: None,
                payload,
            },
            EventOrigin::Producer,
        );
        assert_eq!(stats.delivered, 2);
        assert_eq!(a.try_drain().len(), 1);
        let received = b.try_drain();
        let [Outbound::Frame(ServerFrame::Event { id, payload, .. })] = received.as_slice() else {
            panic!("expected one library event");
        };
        assert_eq!(id, "b");
        assert_eq!(payload.as_str().unwrap().as_ptr(), original);
    }

    #[test]
    fn a_matched_sender_cannot_route_to_a_reused_subscription_id() {
        let state = AppState::new(test_config(8));
        let register = |key: &str| {
            let (tx, rx) = event_channel(8);
            state.register_event_sender(
                "chat_messages",
                Binding {
                    conn_id: 1,
                    sub_id: "same-id".into(),
                    key: Some(key.into()),
                },
                tx,
                8,
            );
            rx
        };
        let old_rx = register("old-key");
        let matched = state
            .matching_subscriptions("chat_messages", Some("old-key"))
            .pop()
            .unwrap();
        state.remove_sub_sender(1, "same-id");
        drop(old_rx);
        let _new_rx = register("new-key");

        let (sender, _) = matched.sender.unwrap();
        let mut event = env("chat_messages");
        event.key = Some("old-key".into());
        assert!(matches!(
            sender.try_send_event(&matched.id, &Arc::new(event)),
            Err(SendError::Closed)
        ));
        assert!(!state.discard_subscription(
            matched.conn_id,
            &matched.id,
            "chat_messages",
            Some(&sender),
            None
        ));
        assert_eq!(
            state.sub_sender(1, "same-id").unwrap().0.capacity(),
            Some(8)
        );
        assert_eq!(state.metrics().subscriptions_active.get(), 1);
        assert_eq!(
            state
                .registry()
                .matches("chat_messages", Some("new-key"))
                .len(),
            1
        );
    }

    #[test]
    fn closed_subscription_channel_counts_as_dropped_closed() {
        let state = AppState::new(test_config(8));
        let rx = subscribe(&state, 7, "s1", "chat_messages", 8);
        drop(rx); // writer side gone

        let stats = dispatch(&state, env("chat_messages"), EventOrigin::Producer);
        assert_eq!(stats.dropped_closed, 1);
        // Stale sender pruned; binding cleaned.
        assert!(state.sub_sender(7, "s1").is_none());
        assert!(state.registry().matches("chat_messages", None).is_empty());
    }

    #[test]
    fn full_sub_channel_overflows_alone_via_control_and_drops_only_that_sub() {
        let state = AppState::new(test_config(2));
        // Connection control channel (where the keep-open overflow
        // error must be delivered).
        let (ctl_tx, ctl_rx) = outbound_channel(0);
        state.register_control(1, ctl_tx);
        let mut ctl = OutboundRxHandle(ctl_rx);
        // s1 cap 2, never drained → fills then overflows. s2 healthy.
        let mut rx1 = subscribe(&state, 1, "s1", "chat_messages", 2);
        let mut rx2 = subscribe(&state, 1, "s2", "other", 8);

        for _ in 0..2 {
            dispatch(&state, env("chat_messages"), EventOrigin::Producer);
        }
        // 3rd: s1 channel is full → per-sub overflow.
        let stats = dispatch(&state, env("chat_messages"), EventOrigin::Producer);
        assert_eq!(stats.dropped_full, 1);
        assert_eq!(stats.delivered, 0);

        // Only s1 is gone; the connection (control) and s2 survive.
        assert!(state.control_sender(1).is_some());
        assert!(state.sub_sender(1, "s1").is_none());
        assert!(state.registry().matches("chat_messages", None).is_empty());
        dispatch(&state, env("other"), EventOrigin::Producer);
        assert_eq!(rx2.try_drain().len(), 1, "s2 keeps delivering");

        // Client got a keep-open overflow error for s1 on the control
        // channel.
        let saw = ctl.try_drain().into_iter().any(|o| {
            matches!(o, Outbound::Frame(ServerFrame::Error { code, id, .. })
                if code == "overflow" && id.as_deref() == Some("s1"))
        });
        assert!(saw, "expected overflow error for s1 on the control channel");
        let _ = rx1.try_drain();
    }

    #[test]
    fn unbounded_sub_never_overflows() {
        let state = AppState::new(test_config(0));
        // cap 0 ⇒ unbounded per-sub channel; nothing drains it.
        let mut rx = subscribe(&state, 1, "s1", "chat_messages", 0);
        for i in 0..1000 {
            let s = dispatch(
                &state,
                EventEnvelope {
                    stream: "chat_messages".into(),
                    key: None,
                    payload: json!({ "i": i }),
                },
                EventOrigin::Producer,
            );
            assert_eq!(s.delivered, 1);
            assert_eq!(s.dropped_full, 0);
        }
        assert!(state.registry().matches("chat_messages", None).len() == 1);
        assert_eq!(rx.try_drain().len(), 1000);
    }
}
