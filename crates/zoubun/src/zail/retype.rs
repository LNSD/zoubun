//! Floats as the integers of the same bits, and back.
//!
//! DataFusion takes `-0.0` for `0.0` when it groups, and for some keys every `NaN` for the same one.
//! It returns one value for all that it merged, too. Integers have no such cases.

use std::{
    hash::{
        Hash,
        Hasher,
    },
    sync::Arc,
};

use datafusion::{
    arrow::{
        array::{
            ArrayData,
            RecordBatch,
            make_array,
        },
        datatypes::{
            DataType,
            Field,
            FieldRef,
            Schema,
        },
    },
    common::{
        Result,
        internal_err,
    },
    logical_expr::ColumnarValue,
    physical_plan::PhysicalExpr,
};

/// The type of the same layout that has an integer for each float, at any depth.
pub(super) fn without_floats(data_type: &DataType) -> DataType {
    let field = |field: &FieldRef| -> FieldRef {
        let data_type = without_floats(field.data_type());
        Arc::new(Field::clone(field).with_data_type(data_type))
    };
    match data_type {
        DataType::Float16 => DataType::UInt16,
        DataType::Float32 => DataType::UInt32,
        DataType::Float64 => DataType::UInt64,
        DataType::List(item) => DataType::List(field(item)),
        DataType::LargeList(item) => DataType::LargeList(field(item)),
        DataType::ListView(item) => DataType::ListView(field(item)),
        DataType::LargeListView(item) => DataType::LargeListView(field(item)),
        DataType::FixedSizeList(item, size) => DataType::FixedSizeList(field(item), *size),
        DataType::Map(entries, sorted) => DataType::Map(field(entries), *sorted),
        DataType::Struct(fields) => DataType::Struct(fields.iter().map(field).collect()),
        DataType::RunEndEncoded(ends, values) => {
            DataType::RunEndEncoded(Arc::clone(ends), field(values))
        }
        DataType::Dictionary(key, value) => {
            DataType::Dictionary(key.clone(), Box::new(without_floats(value)))
        }
        // Not unions: Parquet has no form for them, so no table has such a column. A float or a nested
        // type that Arrow adds needs an arm above, and a nested one also in `child_types`. Without it,
        // its floats are grouped by the rule of DataFusion, and nothing fails.
        other => other.clone(),
    }
}

/// The values of an expression as those of a field whose type has the same layout.
///
/// The result has the nullability and the metadata of the field.
#[derive(Debug, Clone, Eq)]
pub(super) struct Retype {
    pub(super) values: Arc<dyn PhysicalExpr>,
    pub(super) field: FieldRef,
}

// Both are written out because the derived `PartialEq` moves out of an `Arc<dyn PhysicalExpr>`.
impl PartialEq for Retype {
    fn eq(&self, other: &Self) -> bool {
        self.values.eq(&other.values) && self.field == other.field
    }
}

impl Hash for Retype {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.values.hash(state);
        self.field.hash(state);
    }
}

impl std::fmt::Display for Retype {
    /// Formats the expression and the type, as a plan shows them.
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "retype({}, {})", self.values, self.field.data_type())
    }
}

impl PhysicalExpr for Retype {
    fn return_field(&self, _: &Schema) -> Result<FieldRef> {
        Ok(Arc::clone(&self.field))
    }

    fn evaluate(&self, batch: &RecordBatch) -> Result<ColumnarValue> {
        let values = self.values.evaluate(batch)?.into_array(batch.num_rows())?;
        let retyped = retype(values.to_data(), self.field.data_type())?;
        Ok(ColumnarValue::Array(make_array(retyped)))
    }

    fn children(&self) -> Vec<&Arc<dyn PhysicalExpr>> {
        vec![&self.values]
    }

    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn PhysicalExpr>>,
    ) -> Result<Arc<dyn PhysicalExpr>> {
        let (Some(values), true) = (children.pop(), children.is_empty()) else {
            return internal_err!("{self} has one child");
        };
        let field = Arc::clone(&self.field);
        Ok(Arc::new(Self { values, field }))
    }

    fn fmt_sql(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.values.fmt_sql(f)
    }
}

/// Gives the buffers of an array another type.
fn retype(data: ArrayData, to: &DataType) -> Result<ArrayData> {
    if data.data_type() == to {
        return Ok(data);
    }
    let children = data.child_data().iter().zip(child_types(to));
    let children = children
        .map(|(child, to)| retype(child.clone(), to))
        .collect::<Result<_>>()?;
    let retyped = data.into_builder().data_type(to.clone());
    // Fails if the layouts differ.
    Ok(retyped.child_data(children).build()?)
}

fn child_types(data_type: &DataType) -> Vec<&DataType> {
    match data_type {
        DataType::List(child)
        | DataType::LargeList(child)
        | DataType::ListView(child)
        | DataType::LargeListView(child)
        | DataType::FixedSizeList(child, _)
        | DataType::Map(child, _) => vec![child.data_type()],
        DataType::Struct(children) => children.iter().map(|child| child.data_type()).collect(),
        DataType::RunEndEncoded(ends, values) => vec![ends.data_type(), values.data_type()],
        DataType::Dictionary(_, values) => vec![values],
        _ => Vec::new(),
    }
}
