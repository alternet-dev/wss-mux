//! Microbenchmarks for subscription lookup (`Registry::matches`) and
//! subscribe/unsubscribe churn.

use criterion::{black_box, criterion_group, criterion_main, BenchmarkId, Criterion};

use wss_mux::registry::Binding;
use wss_mux::server::AppState;

#[path = "common/mod.rs"]
#[allow(dead_code)]
mod common;

fn bench_matches(c: &mut Criterion) {
    let mut group = c.benchmark_group("registry_matches");
    for n in [1usize, 10, 100, 1000, 10_000] {
        // Unkeyed subscriptions, unkeyed event — every binding matches.
        group.bench_with_input(BenchmarkId::new("unkeyed", n), &n, |b, &n| {
            let (state, _receivers) = common::state_with_subs("bench_stream", n, 1, false);
            let registry = state.registry();
            b.iter(|| registry.matches(black_box("bench_stream"), black_box(None)));
        });
        // Keyed subscriptions, keyed event — the linear key-filter scan.
        group.bench_with_input(BenchmarkId::new("keyed", n), &n, |b, &n| {
            let (state, _receivers) = common::state_with_subs("bench_stream", n, 1, true);
            let registry = state.registry();
            b.iter(|| registry.matches(black_box("bench_stream"), black_box(Some("key-0"))));
        });
    }
    group.finish();
}

fn bench_subscribe_unsubscribe(c: &mut Criterion) {
    let state = AppState::new(common::bench_config(1));
    let conn_id = state.open_connection();
    c.bench_function("subscription_churn", |b| {
        b.iter(|| {
            let _receiver = state.subscribe(
                black_box("bench_stream"),
                Binding {
                    conn_id,
                    sub_id: "s1".into(),
                    key: None,
                },
                1,
            );
            state.remove_sub_sender(conn_id, "s1");
        });
    });
}

criterion_group!(benches, bench_matches, bench_subscribe_unsubscribe);
criterion_main!(benches);
