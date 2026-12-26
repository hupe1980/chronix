//! Expressions that derive a series from the series of a context.

use crate::multivariate::context::MultiSeriesContext;
use crate::multivariate::error::MultivariateError;

/// An expression that produces a derived series from a context.
pub trait DerivedSeriesExpr: Send + Sync {
    /// Evaluate the expression against the given context.
    fn evaluate(&self, ctx: &MultiSeriesContext) -> Result<Vec<f64>, MultivariateError>;
}

// ─── Built-in expressions ───────────────────────────────────────────

/// Arithmetic on two named series.
pub struct ArithmeticExpr {
    /// Name of the left operand series.
    pub left: String,
    /// Name of the right operand series.
    pub right: String,
    /// Binary arithmetic operator.
    pub op: ArithOp,
}

/// Binary arithmetic operators for derived series.
#[derive(Debug, Clone, Copy)]
pub enum ArithOp {
    /// Element-wise addition.
    Add,
    /// Element-wise subtraction.
    Sub,
    /// Element-wise multiplication.
    Mul,
    /// Element-wise division (safe: divides by zero yield 0.0).
    Div,
}

impl DerivedSeriesExpr for ArithmeticExpr {
    fn evaluate(&self, ctx: &MultiSeriesContext) -> Result<Vec<f64>, MultivariateError> {
        let l = ctx
            .matrix
            .series_by_name(&self.left)
            .ok_or_else(|| MultivariateError::SeriesNotFound(self.left.clone()))?;
        let r = ctx
            .matrix
            .series_by_name(&self.right)
            .ok_or_else(|| MultivariateError::SeriesNotFound(self.right.clone()))?;
        if l.len() != r.len() {
            return Err(MultivariateError::DimensionMismatch {
                expected: l.len(),
                got: r.len(),
            });
        }
        let result = match self.op {
            ArithOp::Add => l.iter().zip(r.iter()).map(|(a, b)| a + b).collect(),
            ArithOp::Sub => l.iter().zip(r.iter()).map(|(a, b)| a - b).collect(),
            ArithOp::Mul => l.iter().zip(r.iter()).map(|(a, b)| a * b).collect(),
            ArithOp::Div => l
                .iter()
                .zip(r.iter())
                .map(|(a, b)| if b.abs() > 1e-15 { a / b } else { 0.0 })
                .collect(),
        };
        Ok(result)
    }
}

/// Log returns: ln(p_t / p_{t-1}).
pub struct LogReturnExpr {
    /// Name of the price / value series.
    pub series_name: String,
}

impl DerivedSeriesExpr for LogReturnExpr {
    fn evaluate(&self, ctx: &MultiSeriesContext) -> Result<Vec<f64>, MultivariateError> {
        let s = ctx
            .matrix
            .series_by_name(&self.series_name)
            .ok_or_else(|| MultivariateError::SeriesNotFound(self.series_name.clone()))?;
        let mut result = Vec::with_capacity(s.len());
        result.push(0.0); // first point has no return
        for w in s.windows(2) {
            if w[0].abs() > 1e-15 {
                let ratio = w[1] / w[0];
                if ratio > 0.0 {
                    result.push(ratio.ln());
                } else {
                    result.push(f64::NAN);
                }
            } else {
                result.push(0.0);
            }
        }
        Ok(result)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_ctx() -> MultiSeriesContext {
        MultiSeriesContext::build(
            vec![
                (
                    "a".to_string(),
                    vec![0, 1_000_000_000, 2_000_000_000],
                    vec![10.0, 20.0, 30.0],
                ),
                (
                    "b".to_string(),
                    vec![0, 1_000_000_000, 2_000_000_000],
                    vec![5.0, 10.0, 15.0],
                ),
            ],
            None,
        )
        .unwrap()
    }

    #[test]
    fn arithmetic_add() {
        let ctx = test_ctx();
        let expr = ArithmeticExpr {
            left: "a".to_string(),
            right: "b".to_string(),
            op: ArithOp::Add,
        };
        let result = expr.evaluate(&ctx).unwrap();
        assert!((result[0] - 15.0).abs() < 1e-6);
        assert!((result[1] - 30.0).abs() < 1e-6);
        assert!((result[2] - 45.0).abs() < 1e-6);
    }

    #[test]
    fn log_return() {
        let ctx = test_ctx();
        let expr = LogReturnExpr {
            series_name: "a".to_string(),
        };
        let result = expr.evaluate(&ctx).unwrap();
        assert!((result[0] - 0.0).abs() < 1e-6);
        assert!((result[1] - (20.0f64 / 10.0).ln()).abs() < 1e-6);
    }
}
