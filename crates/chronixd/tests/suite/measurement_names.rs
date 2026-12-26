//! Every route that takes a measurement's name refuses one that cannot exist.
//!
//! A name is part of a series key, so a separator inside it would make two
//! series one. The engine refuses such a point when it is written; a route
//! that stores the name for later use has to refuse it itself.

use std::collections::BTreeSet;

use serde_json::{Value, json};

use crate::{route_scan, route_scoping, soft_delete};

/// As JSON and as a path segment.
const BAD: &str = "po\u{0}wer";
const BAD_PATH: &str = "po%00wer";

/// Request bodies with a measurement in them, and where each is sent.
fn bodies() -> Vec<(&'static str, &'static str, Value)> {
    let now = "2026-01-01T00:00:00Z";
    vec![
        (
            "WritePointRequest",
            "/api/v1/write",
            json!({ "measurement": BAD, "fields": { "w": 1.0 } }),
        ),
        (
            "QueryRequest",
            "/api/v1/chronix/query",
            json!({ "measurement": BAD }),
        ),
        (
            "DeleteBody",
            "/api/v1/delete",
            json!({ "measurement": BAD }),
        ),
        (
            "CreateRollupRequest",
            "/api/v1/rollups",
            json!({ "name": "r1", "source_measurement": BAD, "target_measurement": "hourly",
                    "every": "1h", "aggregations": ["avg"] }),
        ),
        (
            "CreateRollupRequest",
            "/api/v1/rollups",
            json!({ "name": "r2", "source_measurement": "power", "target_measurement": BAD,
                    "every": "1h", "aggregations": ["avg"], "origin": now }),
        ),
        (
            "DeclareDetectorRequest",
            "/api/v1/detectors",
            json!({ "name": "d1", "source_measurement": BAD, "field": "w", "zscore": 3.0 }),
        ),
        (
            "DeclareDetectorRequest",
            "/api/v1/detectors",
            json!({ "name": "d2", "source_measurement": "power", "field": "w", "zscore": 3.0,
                    "output_measurement": BAD }),
        ),
        (
            "ExportRequest",
            "/api/v1/export/parquet",
            json!({ "measurement": BAD, "output_path": "out.parquet" }),
        ),
    ]
}

/// Structs with a measurement that are no request body, each with the reason.
fn is_no_body(name: &str) -> bool {
    match name {
        // Answers.
        "TriggerView"
        | "SignalView"
        | "DeleteBatchItemResult"
        | "RollupInfo"
        | "DetectorInfo"
        | "DetectorResponse" => true,
        // A filter on a stream: a name nothing has matches nothing.
        "CdcStreamParams" => true,
        _ => false,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn every_route_naming_a_measurement_validates_it() {
    let (base, _dir) = soft_delete::server(None).await;
    let client = soft_delete::client();
    let mut accepted = Vec::new();

    for (_, path, body) in bodies() {
        let sent = client.post(format!("{base}{path}")).json(&body);
        let answer = sent.send().await.unwrap();
        if !answer.status().is_client_error() {
            accepted.push(format!("POST {path} {body}: {}", answer.status()));
        }
    }
    for path in route_scan::mounted_paths() {
        if !path.starts_with("/api/v1/measurements/{name}") {
            continue;
        }
        let url = format!("{base}{}", path.replace("{name}", BAD_PATH));
        let fields = json!({ "fields": [{ "name": "f", "type": "f64" }] });
        for request in [
            client.get(&url),
            client.delete(&url),
            client.post(&url).json(&fields),
        ] {
            let answer = request.send().await.unwrap();
            if !answer.status().is_client_error() {
                accepted.push(format!("{path}: {}", answer.status()));
            }
        }
    }
    assert!(accepted.is_empty(), "accepted:\n{}", accepted.join("\n"));

    for list in ["measurements", "rollups", "detectors"] {
        let url = format!("{base}/api/v1/{list}");
        let text = client.get(url).send().await.unwrap().text().await.unwrap();
        assert!(!text.contains(r"\u0000"), "{list}: {text}");
    }
}

/// A body with a measurement that nobody listed above is a route the test
/// above does not know.
#[test]
fn every_body_naming_a_measurement_is_listed() {
    let listed: BTreeSet<&str> = bodies().iter().map(|(name, ..)| *name).collect();
    let mut unknown = Vec::new();
    for source in route_scoping::handler_sources() {
        for item in source.split("pub struct ").skip(1) {
            let body = &item[..item.find("\n}").unwrap_or(item.len())];
            let name: String = body.chars().take_while(|c| c.is_alphanumeric()).collect();
            let takes_one = body.lines().any(|line| {
                let line = line.trim();
                line.starts_with("pub ") && line.contains("measurement: ")
            });
            if takes_one && !is_no_body(&name) && !listed.contains(name.as_str()) {
                unknown.push(name);
            }
        }
    }
    assert!(unknown.is_empty(), "no request here for {unknown:?}");
}
