//! What a Cedar decision and a policy reload cost with many policies.

#![allow(clippy::unwrap_used)] // benches may unwrap

use std::hint::black_box;

use chronix_security::authz::{AuthzEngine, ChronixAction, ChronixNamespace, ChronixPrincipal};
use criterion::{Criterion, criterion_group, criterion_main};

fn policy(id: usize) -> String {
    format!(
        r#"permit(
  principal in Chronix::Role::"role_{id}",
  action == Chronix::Action::"Read",
  resource == Chronix::Namespace::"namespace_{id}"
);"#
    )
}

fn decisions(c: &mut Criterion) {
    let allowed = ChronixPrincipal::new("alice").with_role("role_50");
    let stranger = ChronixPrincipal::new("mallory");
    let resource = ChronixNamespace::new("namespace_50");
    for policies in [100, 1_000] {
        let engine = AuthzEngine::new();
        for id in 0..policies {
            engine
                .add_policy(&format!("policy_{id}"), &policy(id))
                .unwrap();
        }
        for (name, principal, expected) in [("allow", &allowed, true), ("deny", &stranger, false)] {
            let decide =
                || engine.authorize_namespace(black_box(principal), ChronixAction::Read, &resource);
            assert_eq!(decide().is_allowed(), expected);
            c.bench_function(&format!("authz_{name}_{policies}_policies"), |b| {
                b.iter(decide);
            });
        }
    }
}

fn reload(c: &mut Criterion) {
    let text: String = (0..1_000).map(|id| policy(id) + "\n").collect();
    let engine = AuthzEngine::new();
    c.bench_function("authz_load_1000_policies", |b| {
        b.iter(|| engine.load_policies(black_box(&text)).unwrap());
    });
}

criterion_group!(benches, decisions, reload);
criterion_main!(benches);
