//! A memtable's rows as Arrow batches, for the segment writer.

use std::sync::Arc;

use arrow::array::{ArrayRef, Int64Array, StringBuilder};
use arrow::datatypes::{DataType, Field, Schema};
use arrow::record_batch::RecordBatch;

use super::key::{Row, Series, Shape};
use crate::segment::metadata::roles;

/// One measurement's rows, ready for the segment writer.
#[derive(Debug)]
pub struct MeasurementBatch {
    /// The measurement.
    pub measurement: String,
    /// Its rows, by series and time: the time column, the tags by name, then
    /// the fields by name, each carrying its role as field metadata.
    pub batch: RecordBatch,
}

/// Per-column Arrow builder for one field.
enum FieldBuilder {
    F64(arrow::array::Float64Builder),
    I64(arrow::array::Int64Builder),
    U64(arrow::array::UInt64Builder),
    Bool(arrow::array::BooleanBuilder),
    Str(arrow::array::StringBuilder),
    /// An exact decimal column, with the scale the first value carried.
    ///
    /// The scale is fixed for the column by the write path, which rescales
    /// every value to the schema's declared scale before it reaches the
    /// memtable — so the first value's scale is the column's scale.
    Decimal(arrow::array::Decimal128Builder, u8),
    /// A native histogram column.
    ///
    /// Arrow has no composite-sample type, so each value is a `postcard`
    /// blob in a `Binary` column and the query layer decodes it. That is the
    /// same shape Prometheus uses — a histogram is read through the
    /// `histogram_*` family, never through arithmetic — and it keeps the
    /// Arrow schema of a histogram column stable regardless of resolution,
    /// which a struct-of-lists encoding would not.
    Histogram(arrow::array::BinaryBuilder),
}

impl FieldBuilder {
    fn for_value(v: &chronix_core::FieldValue) -> Self {
        use chronix_core::FieldValue as V;
        match v {
            V::F64(_) => Self::F64(arrow::array::Float64Builder::new()),
            V::I64(_) => Self::I64(arrow::array::Int64Builder::new()),
            V::U64(_) => Self::U64(arrow::array::UInt64Builder::new()),
            V::Bool(_) => Self::Bool(arrow::array::BooleanBuilder::new()),
            V::String(_) => Self::Str(arrow::array::StringBuilder::new()),
            // The Arrow type is set on the builder rather than on the
            // finished array: `with_precision_and_scale` re-validates every
            // value and can fail, and there is no honest thing to return
            // from a failure here. The scale comes from a validated
            // `Decimal`, so it is inside Arrow's range by construction.
            V::Decimal(d) => Self::Decimal(
                arrow::array::Decimal128Builder::new().with_data_type(
                    arrow::datatypes::DataType::Decimal128(
                        chronix_core::DECIMAL_PRECISION,
                        d.scale() as i8,
                    ),
                ),
                d.scale(),
            ),
            V::Histogram(_) => Self::Histogram(arrow::array::BinaryBuilder::new()),
        }
    }

    fn append_null(&mut self) {
        match self {
            Self::F64(b) => b.append_null(),
            Self::I64(b) => b.append_null(),
            Self::U64(b) => b.append_null(),
            Self::Bool(b) => b.append_null(),
            Self::Str(b) => b.append_null(),
            Self::Decimal(b, _) => b.append_null(),
            Self::Histogram(b) => b.append_null(),
        }
    }

    /// Append a value; a value of another type than the column's is a null,
    /// because the schema registry has already refused it at write time
    /// and this is the last line of defence, not the first.
    fn append(&mut self, v: &chronix_core::FieldValue) {
        use chronix_core::FieldValue as V;
        match (self, v) {
            (Self::F64(b), V::F64(x)) => b.append_value(*x),
            (Self::I64(b), V::I64(x)) => b.append_value(*x),
            (Self::U64(b), V::U64(x)) => b.append_value(*x),
            (Self::Bool(b), V::Bool(x)) => b.append_value(*x),
            (Self::Str(b), V::String(x)) => b.append_value(x),
            // A value at another scale is rescaled rather than dropped: the
            // write path has already normalised the batch, so reaching this
            // means the value came from somewhere that had not — and a
            // lossless widening is still the right answer.
            (Self::Decimal(b, scale), V::Decimal(x)) => match x.rescale(*scale) {
                Ok(v) => b.append_value(v.mantissa()),
                Err(_) => b.append_null(),
            },
            // A histogram that cannot be encoded is a null rather than a
            // panic, for the same reason a mistyped value is: the schema
            // registry refused it at write time and this is the last line of
            // defence. `postcard` on an owned struct with no borrowed data
            // has no failure mode in practice, so this arm is unreachable
            // rather than lossy.
            (Self::Histogram(b), V::Histogram(h)) => match postcard::to_allocvec(h.as_ref()) {
                Ok(bytes) => b.append_value(bytes),
                Err(_) => b.append_null(),
            },
            (this, _) => this.append_null(),
        }
    }

    fn finish(self) -> (arrow::datatypes::DataType, arrow::array::ArrayRef) {
        use arrow::datatypes::DataType;
        match self {
            Self::Histogram(mut b) => (DataType::Binary, Arc::new(b.finish())),
            Self::F64(mut b) => (DataType::Float64, Arc::new(b.finish())),
            Self::I64(mut b) => (DataType::Int64, Arc::new(b.finish())),
            Self::U64(mut b) => (DataType::UInt64, Arc::new(b.finish())),
            Self::Bool(mut b) => (DataType::Boolean, Arc::new(b.finish())),
            Self::Str(mut b) => (DataType::Utf8, Arc::new(b.finish())),
            Self::Decimal(mut b, scale) => {
                let dt = DataType::Decimal128(chronix_core::DECIMAL_PRECISION, scale as i8);
                (dt, Arc::new(b.finish()))
            }
        }
    }
}

/// A field column under construction. It may lag behind the row count; the
/// rows it missed are nulls.
struct FieldColumn {
    name: Arc<str>,
    builder: FieldBuilder,
    len: usize,
}

impl FieldColumn {
    fn pad(&mut self, rows: usize) {
        for _ in self.len..rows {
            self.builder.append_null();
        }
        self.len = rows;
    }
}

/// Builds one measurement's batch from its series, in order.
pub(super) struct BatchBuilder {
    timestamps: Vec<i64>,
    tags: Vec<(Arc<str>, StringBuilder)>,
    fields: Vec<FieldColumn>,
    /// The last row's shape, and which column each of its names is.
    shape: Option<(Shape, Vec<usize>)>,
}

impl BatchBuilder {
    /// `series` are all the measurement's, so that every tag is known.
    pub fn new(series: &[Arc<Series>]) -> Self {
        let names: std::collections::BTreeSet<&Arc<str>> = series
            .iter()
            .flat_map(|s| s.key.tags().iter().map(|(name, _)| name))
            .collect();
        Self {
            timestamps: Vec::new(),
            tags: names
                .into_iter()
                .map(|name| (Arc::clone(name), StringBuilder::new()))
                .collect(),
            fields: Vec::new(),
            shape: None,
        }
    }

    pub fn push_row(&mut self, timestamp: i64, row: &Row) {
        let known = self
            .shape
            .take()
            .filter(|(shape, _)| Arc::ptr_eq(shape, &row.shape));
        let (shape, columns) = known.unwrap_or_else(|| {
            let columns = row.shape.iter().zip(&row.values).map(|(name, value)| {
                let found = self.fields.iter().position(|c| c.name == *name);
                found.unwrap_or_else(|| {
                    self.fields.push(FieldColumn {
                        name: Arc::clone(name),
                        builder: FieldBuilder::for_value(value),
                        len: 0,
                    });
                    self.fields.len() - 1
                })
            });
            (Arc::clone(&row.shape), columns.collect())
        });
        for (&column, value) in columns.iter().zip(&row.values) {
            let column = &mut self.fields[column];
            column.pad(self.timestamps.len());
            column.builder.append(value);
            column.len += 1;
        }
        self.timestamps.push(timestamp);
        self.shape = Some((shape, columns));
    }

    /// Give the rows pushed since the last call the tags of `series`.
    pub fn end_series(&mut self, series: &Series, rows: usize) {
        for (name, column) in &mut self.tags {
            let value = series.key.tag(name);
            for _ in 0..rows {
                column.append_option(value);
            }
        }
    }

    pub fn rows(&self) -> usize {
        self.timestamps.len()
    }

    pub fn finish(mut self) -> Result<RecordBatch, arrow::error::ArrowError> {
        let rows = self.timestamps.len();
        let field = |name: &str, data_type, nullable, role| {
            Field::new(name, data_type, nullable).with_metadata(roles::arrow_metadata(role))
        };
        let mut schema = vec![field(
            chronix_core::TIME_COLUMN,
            DataType::Int64,
            false,
            roles::TIMESTAMP,
        )];
        let mut columns: Vec<ArrayRef> = vec![Arc::new(Int64Array::from(self.timestamps))];
        for (name, mut values) in self.tags {
            schema.push(field(&name, DataType::Utf8, true, roles::TAG));
            columns.push(Arc::new(values.finish()));
        }
        self.fields.sort_by(|a, b| a.name.cmp(&b.name));
        for mut column in self.fields {
            column.pad(rows);
            let (data_type, values) = column.builder.finish();
            schema.push(field(&column.name, data_type, true, roles::FIELD));
            columns.push(values);
        }
        RecordBatch::try_new(Arc::new(Schema::new(schema)), columns)
    }
}
