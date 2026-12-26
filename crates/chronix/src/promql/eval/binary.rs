//! Binary expression evaluation for PromQL.
//!
//! Handles arithmetic, comparison, and set operations between scalars
//! and instant vectors, including `on()`/`ignoring()` label matching
//! and `group_left`/`group_right` many-to-one/one-to-many cardinality.

use std::collections::{HashMap, HashSet};

use crate::promql::ast::{
    BinaryOp, Expr, PromQLValue, Series, VectorMatching, VectorMatchingCardinality,
};

use super::value::{Value, without_name};
use super::{EvalError, PromQLEvaluator, QueryParams};

// ── PromQLEvaluator method ─────────────────────────────────────────────

impl PromQLEvaluator {
    pub(crate) fn eval_binary(
        &self,
        op: BinaryOp,
        lhs: &Expr,
        rhs: &Expr,
        bool_mod: bool,
        matching: Option<&VectorMatching>,
        params: &QueryParams,
    ) -> Result<PromQLValue, EvalError> {
        let lval = self.eval(lhs, params)?;
        let rval = self.eval(rhs, params)?;

        match (lval, rval) {
            (PromQLValue::Scalar(a), PromQLValue::Scalar(b)) => {
                let (result, _) = apply_binary_op(op, a, b, bool_mod);
                Ok(PromQLValue::Scalar(result))
            }
            (PromQLValue::Vector(series), PromQLValue::Scalar(s)) => Ok(PromQLValue::Vector(
                vector_scalar(op, &series, s, false, bool_mod, params.time),
            )),
            (PromQLValue::Scalar(s), PromQLValue::Vector(series)) => Ok(PromQLValue::Vector(
                vector_scalar(op, &series, s, true, bool_mod, params.time),
            )),
            (PromQLValue::Vector(left), PromQLValue::Vector(right)) => {
                if op.is_set_operator() {
                    return Ok(PromQLValue::Vector(apply_set_op(
                        op, &left, &right, matching,
                    )));
                }
                vector_vector(op, &left, &right, bool_mod, matching, params.time)
                    .map(PromQLValue::Vector)
            }
            _ => Err(EvalError("unsupported binary operation types".into())),
        }
    }
}

// ── Free functions ─────────────────────────────────────────────────────

/// Whether the result is a new value rather than a filtered sample.
fn drops_name(op: BinaryOp, bool_mod: bool) -> bool {
    op.is_arithmetic() || (op.is_comparison() && bool_mod)
}

/// `l op r` for one pair of values; `None` when a comparison filters it out
/// or the operation is not defined for a distribution.
fn apply(op: BinaryOp, l: &Value, r: &Value, bool_mod: bool) -> Option<Value> {
    match (l, r) {
        (Value::Float(a), Value::Float(b)) => {
            let (value, keep) = apply_binary_op(op, *a, *b, bool_mod);
            keep.then_some(Value::Float(value))
        }
        (Value::Histogram(a), Value::Histogram(b)) => {
            let mut out = a.clone();
            match op {
                BinaryOp::Add => out.merge(b).ok()?,
                BinaryOp::Sub => out.subtract(b).ok()?,
                BinaryOp::Eql | BinaryOp::Neq => {
                    let holds = (a == b) == (op == BinaryOp::Eql);
                    if bool_mod {
                        return Some(Value::Float(f64::from(u8::from(holds))));
                    }
                    return holds.then_some(Value::Histogram(out));
                }
                _ => return None,
            }
            Some(Value::Histogram(out))
        }
        (Value::Histogram(h), Value::Float(f)) | (Value::Float(f), Value::Histogram(h)) => {
            let factor = match op {
                BinaryOp::Mul => *f,
                BinaryOp::Div if matches!(l, Value::Histogram(_)) => 1.0 / f,
                _ => return None,
            };
            let mut out = h.clone();
            out.scale(factor);
            Some(Value::Histogram(out))
        }
    }
}

/// A vector against a scalar, which stands on the left if `scalar_left`.
///
/// A comparison filters the vector, so what survives keeps the vector
/// element's value whichever side the scalar was written on.
fn vector_scalar(
    op: BinaryOp,
    series: &[Series],
    scalar: f64,
    scalar_left: bool,
    bool_mod: bool,
    at: i64,
) -> Vec<Series> {
    let scalar = Value::Float(scalar);
    let filters = op.is_comparison() && !bool_mod;
    series
        .iter()
        .filter_map(|s| {
            let element = Value::of(s)?;
            let result = if scalar_left {
                apply(op, &scalar, &element, bool_mod)?
            } else {
                apply(op, &element, &scalar, bool_mod)?
            };
            let labels = if drops_name(op, bool_mod) {
                without_name(&s.labels)
            } else {
                s.labels.clone()
            };
            Some(if filters { element } else { result }.into_series(labels, at))
        })
        .collect()
}

/// A vector against a vector, matched on their label signatures.
///
/// One side is the "one" side: each match group may hold one series there.
/// That is the right side, or the left under `group_right`.
fn vector_vector(
    op: BinaryOp,
    left: &[Series],
    right: &[Series],
    bool_mod: bool,
    matching: Option<&VectorMatching>,
    at: i64,
) -> Result<Vec<Series>, EvalError> {
    let card = matching.map_or(VectorMatchingCardinality::OneToOne, |m| m.card);
    let one_is_left = card == VectorMatchingCardinality::OneToMany;
    let grouped = card != VectorMatchingCardinality::OneToOne;
    let (one, many, one_name) = if one_is_left {
        (left, right, "left")
    } else {
        (right, left, "right")
    };

    let mut index: HashMap<String, &Series> = HashMap::with_capacity(one.len());
    for s in one {
        let sig = matching_signature(&s.labels, matching);
        if index.contains_key(&sig) {
            let group = describe_signature(&sig);
            return Err(EvalError(if grouped {
                format!(
                    "found duplicate series for the match group {group} on the {one_name} \
                     hand-side of the operation: many-to-many matching not allowed, matching \
                     labels must be unique on one side"
                )
            } else {
                format!(
                    "found duplicate series on the {one_name} hand side of the operation: \
                     many-to-one matching must be explicit (group_left/group_right); match \
                     group {group}"
                )
            }));
        }
        index.insert(sig, s);
    }

    let mut result = Vec::new();
    let mut matched: HashSet<String> = HashSet::new();
    for m in many {
        let sig = matching_signature(&m.labels, matching);
        let Some(o) = index.get(&sig) else { continue };
        if !grouped && !matched.insert(sig.clone()) {
            return Err(EvalError(format!(
                "found duplicate series on the left hand side of the operation: many-to-one \
                 matching must be explicit (group_left/group_right); match group {}",
                describe_signature(&sig)
            )));
        }
        let (l, r) = if one_is_left { (*o, m) } else { (m, *o) };
        let (Some(l), Some(r)) = (Value::of(l), Value::of(r)) else {
            continue;
        };
        let Some(value) = apply(op, &l, &r, bool_mod) else {
            continue;
        };
        let mut labels = if drops_name(op, bool_mod) {
            without_name(&m.labels)
        } else {
            m.labels.clone()
        };
        if !grouped {
            prune_matching_labels(&mut labels, matching);
        }
        // A label named in `group_left(…)` comes from the "one" side, and one
        // that side lacks is absent from the result.
        for name in matching.iter().flat_map(|m| &m.include) {
            labels.retain(|(k, _)| k != name);
            labels.extend(o.labels.iter().find(|(k, _)| k == name).cloned());
        }
        labels.sort();
        result.push(value.into_series(labels, at));
    }
    Ok(result)
}

/// Applies a binary operation and returns `(result_value, keep)`.
///
/// For comparison operators without `bool` modifier, `keep` indicates whether
/// the comparison passed. This avoids conflating NaN-as-sentinel with genuine
/// NaN input values (matching Prometheus's `vectorElemBinop` which returns
/// `(float64, bool)`).
///
/// For arithmetic operators and comparison operators with `bool` modifier,
/// `keep` is always `true` (every sample is kept).
pub(crate) fn apply_binary_op(op: BinaryOp, a: f64, b: f64, bool_mod: bool) -> (f64, bool) {
    match op {
        BinaryOp::Add => (a + b, true),
        BinaryOp::Sub => (a - b, true),
        BinaryOp::Mul => (a * b, true),
        BinaryOp::Div => (a / b, true),
        BinaryOp::Mod => (a % b, true),
        BinaryOp::Pow => (a.powf(b), true),
        BinaryOp::Eql => {
            let cmp = a == b;
            if bool_mod {
                (if cmp { 1.0 } else { 0.0 }, true)
            } else {
                (a, cmp)
            }
        }
        BinaryOp::Neq => {
            let cmp = a != b;
            if bool_mod {
                (if cmp { 1.0 } else { 0.0 }, true)
            } else {
                (a, cmp)
            }
        }
        BinaryOp::Lss => {
            let cmp = a < b;
            if bool_mod {
                (if cmp { 1.0 } else { 0.0 }, true)
            } else {
                (a, cmp)
            }
        }
        BinaryOp::Gtr => {
            let cmp = a > b;
            if bool_mod {
                (if cmp { 1.0 } else { 0.0 }, true)
            } else {
                (a, cmp)
            }
        }
        BinaryOp::Lte => {
            let cmp = a <= b;
            if bool_mod {
                (if cmp { 1.0 } else { 0.0 }, true)
            } else {
                (a, cmp)
            }
        }
        BinaryOp::Gte => {
            let cmp = a >= b;
            if bool_mod {
                (if cmp { 1.0 } else { 0.0 }, true)
            } else {
                (a, cmp)
            }
        }
        BinaryOp::And | BinaryOp::Or | BinaryOp::Unless => {
            // Set operations on scalars: not well-defined, return a
            (a, true)
        }
    }
}

#[cfg(test)]
pub(crate) fn labels_match_with_matching(
    a: &[(String, String)],
    b: &[(String, String)],
    matching: Option<&VectorMatching>,
) -> bool {
    matching_signature(a, matching) == matching_signature(b, matching)
}

/// Apply `on(...)` / `ignoring(...)` to a **one-to-one** result's labels.
///
/// Prometheus prunes here only for `CardOneToOne`: with `group_left` or
/// `group_right` the many side keeps its full label set, because that side is
/// what identifies the output series. Pruning there as well meant
/// `sum by (a, b) (x) / on(a) group_left(c) y` dropped `b` from the result —
/// collapsing distinct output series into one, which is a wrong answer rather
/// than a cosmetic one.
fn prune_matching_labels(labels: &mut Vec<(String, String)>, matching: Option<&VectorMatching>) {
    let Some(m) = matching else { return };
    if m.on {
        labels.retain(|(k, _)| m.labels.contains(k));
    } else if !m.labels.is_empty() {
        labels.retain(|(k, _)| !m.labels.contains(k));
    }
}

/// Render a matching signature back into `{k="v", …}` for an error message.
fn describe_signature(sig: &str) -> String {
    let mut out = String::from("{");
    for (i, pair) in sig.split('\u{2}').filter(|p| !p.is_empty()).enumerate() {
        let (k, v) = pair.split_once('\u{1}').unwrap_or((pair, ""));
        if i > 0 {
            out.push_str(", ");
        }
        out.push_str(k);
        out.push_str("=\"");
        out.push_str(v);
        out.push('"');
    }
    out.push('}');
    out
}

/// Compute the vector-matching signature for a label set.
///
/// With `on(...)` only the listed labels participate; with `ignoring(...)`
/// all labels except the listed ones (and `__name__`) participate; without a
/// matching clause all labels except `__name__` participate. Labels are
/// sorted so the signature is order-independent.
fn matching_signature(labels: &[(String, String)], matching: Option<&VectorMatching>) -> String {
    let mut sig: Vec<(String, String)> = match matching {
        Some(m) if m.on => labels
            .iter()
            .filter(|(k, _)| m.labels.contains(k))
            .cloned()
            .collect(),
        Some(m) if !m.labels.is_empty() => labels
            .iter()
            .filter(|(k, _)| k != "__name__" && !m.labels.contains(k))
            .cloned()
            .collect(),
        _ => labels
            .iter()
            .filter(|(k, _)| k != "__name__")
            .cloned()
            .collect(),
    };
    sig.sort();
    let mut out = String::new();
    for (k, v) in &sig {
        out.push_str(k);
        out.push('\u{1}');
        out.push_str(v);
        out.push('\u{2}');
    }
    out
}

/// Build a hash index from matching signature → series indices for O(N+M)
/// vector matching.
fn build_matching_index(
    series: &[Series],
    matching: Option<&VectorMatching>,
) -> HashMap<String, Vec<usize>> {
    let mut index: HashMap<String, Vec<usize>> = HashMap::new();
    for (i, s) in series.iter().enumerate() {
        index
            .entry(matching_signature(&s.labels, matching))
            .or_default()
            .push(i);
    }
    index
}

/// Evaluate PromQL set operators (`and`, `or`, `unless`) on two instant
/// vectors.
fn apply_set_op(
    op: BinaryOp,
    left: &[Series],
    right: &[Series],
    matching: Option<&VectorMatching>,
) -> Vec<Series> {
    let right_map = build_matching_index(right, matching);
    match op {
        BinaryOp::And => left
            .iter()
            .filter(|ls| {
                let sig = matching_signature(&ls.labels, matching);
                right_map.contains_key(&sig)
            })
            .cloned()
            .collect(),
        BinaryOp::Or => {
            let left_sigs: HashSet<String> = left
                .iter()
                .map(|ls| matching_signature(&ls.labels, matching))
                .collect();
            let mut result: Vec<Series> = left.to_vec();
            for rs in right {
                let sig = matching_signature(&rs.labels, matching);
                if !left_sigs.contains(&sig) {
                    result.push(rs.clone());
                }
            }
            result
        }
        BinaryOp::Unless => left
            .iter()
            .filter(|ls| {
                let sig = matching_signature(&ls.labels, matching);
                !right_map.contains_key(&sig)
            })
            .cloned()
            .collect(),
        _ => left.to_vec(), // unreachable for set ops
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::promql::ast::Sample;
    use crate::promql::ast::VectorMatchingCardinality;

    #[test]
    fn test_apply_binary_op() {
        assert_eq!(apply_binary_op(BinaryOp::Add, 1.0, 2.0, false), (3.0, true));
        assert_eq!(apply_binary_op(BinaryOp::Sub, 5.0, 3.0, false), (2.0, true));
        assert_eq!(
            apply_binary_op(BinaryOp::Mul, 4.0, 3.0, false),
            (12.0, true)
        );
        assert_eq!(
            apply_binary_op(BinaryOp::Div, 10.0, 4.0, false),
            (2.5, true)
        );
        assert_eq!(apply_binary_op(BinaryOp::Pow, 2.0, 3.0, false), (8.0, true));
    }

    #[test]
    fn test_comparison_bool_modifier() {
        assert_eq!(apply_binary_op(BinaryOp::Gtr, 5.0, 3.0, true), (1.0, true));
        assert_eq!(apply_binary_op(BinaryOp::Gtr, 1.0, 3.0, true), (0.0, true));
        assert_eq!(apply_binary_op(BinaryOp::Eql, 5.0, 5.0, true), (1.0, true));
        assert_eq!(apply_binary_op(BinaryOp::Eql, 5.0, 3.0, true), (0.0, true));
    }

    #[test]
    fn test_comparison_filter_mode() {
        // Filter mode (no bool modifier): keep=true when comparison passes, keep=false when it fails
        let (val, keep) = apply_binary_op(BinaryOp::Gtr, 5.0, 3.0, false);
        assert_eq!(val, 5.0);
        assert!(keep);

        let (val, keep) = apply_binary_op(BinaryOp::Gtr, 1.0, 3.0, false);
        assert_eq!(val, 1.0);
        assert!(!keep);

        // NaN input: comparison still returns keep based on IEEE semantics
        let (val, keep) = apply_binary_op(BinaryOp::Neq, f64::NAN, 5.0, false);
        assert!(val.is_nan());
        assert!(keep); // NaN != 5.0 is true in IEEE 754
    }

    #[test]
    fn test_labels_match() {
        let a = vec![
            ("__name__".into(), "a".into()),
            ("host".into(), "srv1".into()),
        ];
        let b = vec![
            ("__name__".into(), "b".into()),
            ("host".into(), "srv1".into()),
        ];
        assert!(labels_match_with_matching(&a, &b, None)); // __name__ excluded

        let c = vec![
            ("__name__".into(), "c".into()),
            ("host".into(), "srv2".into()),
        ];
        assert!(!labels_match_with_matching(&a, &c, None));
    }

    #[test]
    fn test_labels_match_with_on_modifier() {
        let a = vec![
            ("__name__".into(), "cpu".into()),
            ("host".into(), "srv1".into()),
            ("region".into(), "us".into()),
        ];
        let b = vec![
            ("__name__".into(), "mem".into()),
            ("host".into(), "srv1".into()),
            ("region".into(), "eu".into()),
        ];
        // Without matching: different "region" → no match
        assert!(!labels_match_with_matching(&a, &b, None));

        // With on(host): only compare "host" → match
        let matching = VectorMatching {
            card: VectorMatchingCardinality::OneToOne,
            labels: vec!["host".into()],
            on: true,
            include: vec![],
        };
        assert!(labels_match_with_matching(&a, &b, Some(&matching)));

        // With ignoring(region): ignore "region" → compare only "host" → match
        let matching_ign = VectorMatching {
            card: VectorMatchingCardinality::OneToOne,
            labels: vec!["region".into()],
            on: false,
            include: vec![],
        };
        assert!(labels_match_with_matching(&a, &b, Some(&matching_ign)));
    }

    #[test]
    fn test_labels_match_with_on_no_match() {
        let a = vec![
            ("host".into(), "srv1".into()),
            ("region".into(), "us".into()),
        ];
        let b = vec![
            ("host".into(), "srv2".into()),
            ("region".into(), "us".into()),
        ];
        let matching = VectorMatching {
            card: VectorMatchingCardinality::OneToOne,
            labels: vec!["host".into()],
            on: true,
            include: vec![],
        };
        // Different "host" → no match even with on(host)
        assert!(!labels_match_with_matching(&a, &b, Some(&matching)));
    }

    #[test]
    fn test_binary_op_drops_name() {
        assert!(BinaryOp::Add.is_arithmetic());
        assert!(BinaryOp::Sub.is_arithmetic());
        assert!(BinaryOp::Mul.is_arithmetic());
        assert!(BinaryOp::Div.is_arithmetic());
        assert!(BinaryOp::Mod.is_arithmetic());
        assert!(BinaryOp::Pow.is_arithmetic());
        assert!(!BinaryOp::Eql.is_arithmetic());
        assert!(!BinaryOp::And.is_arithmetic());
    }

    #[test]
    fn test_apply_set_op_with_on_matching() {
        let left = vec![
            Series {
                labels: vec![("host".into(), "a".into()), ("region".into(), "us".into())],
                samples: vec![Sample {
                    timestamp: 0,
                    value: 1.0,
                }],
                histograms: Vec::new(),
            },
            Series {
                labels: vec![("host".into(), "b".into()), ("region".into(), "eu".into())],
                samples: vec![Sample {
                    timestamp: 0,
                    value: 2.0,
                }],
                histograms: Vec::new(),
            },
        ];
        let right = vec![Series {
            labels: vec![("host".into(), "a".into()), ("region".into(), "eu".into())],
            samples: vec![Sample {
                timestamp: 0,
                value: 3.0,
            }],
            histograms: Vec::new(),
        }];
        // Without matching: "a,us" ≠ "a,eu" → AND returns empty
        let result_no_match = apply_set_op(BinaryOp::And, &left, &right, None);
        assert!(result_no_match.is_empty());

        // With on(host): match only on "host" → "a" matches "a"
        let matching = VectorMatching {
            card: VectorMatchingCardinality::OneToOne,
            labels: vec!["host".into()],
            on: true,
            include: vec![],
        };
        let result_on = apply_set_op(BinaryOp::And, &left, &right, Some(&matching));
        assert_eq!(result_on.len(), 1);
        assert_eq!(
            result_on[0]
                .labels
                .iter()
                .find(|(k, _)| k == "host")
                .unwrap()
                .1,
            "a"
        );
    }
}
