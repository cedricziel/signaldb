//! Materialization shared by ingest and compaction. A nullable flag records
//! that even a null promoted value is an exact copy of its typed map entry.

use std::collections::HashSet;
use std::sync::Arc;

use anyhow::{Context, Result};
use datafusion::arrow::array::{
    Array, ArrayRef, BooleanArray, MapArray, RecordBatch, StringArray, UInt32Array, new_null_array,
};
use datafusion::arrow::compute::take;
use datafusion::arrow::datatypes::{DataType, Field, Schema};

use crate::schema::logical::AttributeLevel;
use crate::schema::type_authority::CanonicalType;
use crate::schema::typed_attributes::{canonical_of_home_column, container_level, residue_column};

/// Nullable Boolean companion to a typed promotion. Only true and null are written.
pub fn completeness_column(column: &str) -> String {
    format!("__complete_{column}")
}

/// Copy each key from its canonical home. Use the write schema's order for
/// newly evolved fields, including flags added to pre-existing promotions.
pub fn materialize(
    batch: RecordBatch,
    attrs: &[(AttributeLevel, String, String, CanonicalType)],
    target: &[String],
) -> Result<RecordBatch> {
    if attrs.is_empty()
        && !target
            .iter()
            .any(|name| name.starts_with("__complete_attr_"))
    {
        return Ok(batch);
    }
    let schema = batch.schema();
    let mut fields = schema.fields().to_vec();
    let mut columns = batch.columns().to_vec();
    let mut replace = |name: &str, values: ArrayRef| {
        if let Ok(index) = schema.index_of(name) {
            columns[index] = values;
        } else {
            fields.push(Arc::new(Field::new(name, values.data_type().clone(), true)));
            columns.push(values);
        }
    };
    for (level, key, column, canonical) in attrs {
        let home = schema
            .fields()
            .iter()
            .position(|field| {
                canonical_of_home_column(field.name()).is_some_and(|(container, ty)| {
                    matches!(field.data_type(), DataType::Map(..))
                        && schema.index_of(&residue_column(container)).is_ok()
                        && container_level(container) == *level
                        && ty == *canonical
                })
            })
            .context("missing typed home for promoted attribute")?;
        let map = batch
            .column(home)
            .as_any()
            .downcast_ref::<MapArray>()
            .context("expected typed map")?;
        let keys = map
            .keys()
            .as_any()
            .downcast_ref::<StringArray>()
            .context("expected string keys")?;
        let indices = UInt32Array::from_iter(map.value_offsets().windows(2).enumerate().map(
            |(row, offsets)| {
                if map.is_null(row) {
                    return None;
                }
                (offsets[0]..offsets[1])
                    .find(|&index| keys.value(index as usize) == key)
                    .map(|index| index as u32)
            },
        ));
        replace(column, take(map.values(), &indices, None)?);
    }
    let copied: HashSet<_> = attrs
        .iter()
        .map(|(_, _, column, _)| column.as_str())
        .collect();
    for flag in target
        .iter()
        .filter(|name| name.starts_with("__complete_attr_"))
    {
        if copied.contains(flag.trim_start_matches("__complete_")) {
            replace(
                flag,
                Arc::new(BooleanArray::from(vec![true; batch.num_rows()])),
            );
        } else if schema.index_of(flag).is_err() {
            replace(flag, new_null_array(&DataType::Boolean, batch.num_rows()));
        }
    }
    if fields.len() == schema.fields().len()
        && target.iter().eq(fields.iter().map(|field| field.name()))
    {
        return Ok(RecordBatch::try_new(schema, columns)?);
    }
    let expanded = RecordBatch::try_new(Arc::new(Schema::new(fields)), columns)?;
    let order = target
        .iter()
        .map(|name| expanded.schema().index_of(name))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(expanded.project(&order)?)
}
