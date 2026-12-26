//! What one written point costs the reactive layer.

#![allow(clippy::unwrap_used)] // benches may unwrap

use std::collections::BTreeMap;
use std::hint::black_box;

use chronix_core::FieldValue;
use chronix_streaming::cdc::{CdcEvent, EventBus};
use chronix_streaming::signal::{EventTrigger, ThresholdOp, TriggerCondition, TriggerEngine};
use criterion::{Criterion, criterion_group, criterion_main};

fn written(seq: u64) -> CdcEvent {
    CdcEvent::PointWritten {
        measurement: "cpu".into(),
        tags: BTreeMap::from([("host".into(), "server1".into())]),
        fields: BTreeMap::from([("value".into(), FieldValue::F64(42.0))]),
        timestamp: seq as i64 * 1_000_000_000,
        seq,
    }
}

/// A point that fires nothing, past every trigger of its measurement.
fn triggers(c: &mut Criterion) {
    for count in [1, 100] {
        let engine = TriggerEngine::new();
        for i in 0..count {
            let condition = TriggerCondition::FieldThreshold {
                field: "value".into(),
                op: ThresholdOp::Gt,
                value: 90.0 + f64::from(i),
            };
            let id = format!("trigger_{i}");
            engine
                .register(EventTrigger::new(id.clone(), id, "cpu", condition))
                .unwrap();
        }
        let mut seq = 0;
        c.bench_function(&format!("point_past_{count}_triggers"), |b| {
            b.iter(|| {
                seq += 1;
                engine.process_event(black_box(&written(seq)))
            });
        });
    }
}

fn delivery(c: &mut Criterion) {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap();
    let bus = EventBus::with_default_capacity();
    let mut subscriber = bus.subscribe();
    let mut seq = 0;
    c.bench_function("publish_and_receive", |b| {
        b.iter(|| {
            seq += 1;
            bus.publish(written(seq));
            runtime.block_on(subscriber.recv()).unwrap()
        });
    });
}

criterion_group!(benches, triggers, delivery);
criterion_main!(benches);
