//! Store a repeated resource as one dictionary-encoded binary value per
//! Parquet row group. The tag is outside the CBOR map range used by legacy
//! residue. No resource outlives its file or depends on a mutable catalog row.
use crate::attrs::typed::{TypedAttrBuilder, decode_typed_arrays};
use crate::schema::{
    type_authority::{ObservedKind, Placement},
    typed_attributes::typed_columns,
};
use datafusion::{
    arrow::{
        array::{Array, BinaryArray, BinaryBuilder, MapArray, RecordBatch, new_null_array},
        compute::interleave,
        datatypes::SchemaRef,
    },
    catalog::Session,
    common::{DataFusionError, Result, tree_node::TreeNodeRecursion},
    datasource::TableProvider,
    execution::{SendableRecordBatchStream, TaskContext},
    logical_expr::{Expr, TableProviderFilterPushDown, TableType},
    physical_expr::{PhysicalExpr, expressions::Column},
    physical_plan::{
        DisplayAs, DisplayFormatType, ExecutionPlan, PlanProperties, projection::ProjectionExec,
        stream::RecordBatchStreamAdapter,
    },
};
use futures::TryStreamExt;
use std::{
    collections::{HashMap, HashSet},
    fmt,
    sync::Arc,
};

pub const PROPERTY: &str = "signaldb.resource_dictionary";
const PREFIX: &[u8] = b"\xffSDBR";
const TAG: &[u8] = b"\xffSDBR\x01";
type Snapshot = (serde_json::Map<String, serde_json::Value>, Option<Vec<u8>>);

fn placement(kind: ObservedKind) -> Placement {
    kind.canonical()
        .map_or(Placement::Residue { off_type: false }, Placement::Home)
}

fn indices(schema: &SchemaRef) -> Option<[usize; 5]> {
    let [a, b, c, d, e] =
        typed_columns("resource_attributes").map(|name| schema.index_of(&name).ok());
    Some([a?, b?, c?, d?, e?])
}

fn binary(batch: &RecordBatch, index: usize) -> Result<&BinaryArray> {
    batch
        .column(index)
        .as_any()
        .downcast_ref()
        .ok_or_else(|| DataFusionError::Execution("invalid resource residue".into()))
}

fn external(e: impl std::error::Error + Send + Sync + 'static) -> DataFusionError {
    DataFusionError::External(Box::new(e))
}

/// Keep high-cardinality batches inline. Bound the total distinct payload
/// below the default Parquet dictionary limit and never collapse two physical
/// placements merely because they share a logical resource identity.
pub fn pack(batch: RecordBatch) -> Result<RecordBatch> {
    let Some(cols) = indices(&batch.schema()) else {
        return Ok(batch);
    };
    if batch.num_rows() < 16 || cols[..4].iter().any(|i| batch.column(*i).null_count() != 0) {
        return Ok(batch);
    }
    let [a, b, c, d, r] = cols;
    let map = |i| {
        batch
            .column(i)
            .as_any()
            .downcast_ref::<MapArray>()
            .ok_or_else(|| DataFusionError::Execution("invalid resource map".into()))
    };
    let residue = binary(&batch, r)?;
    let maps = [map(a)?, map(b)?, map(c)?, map(d)?];
    let mut distinct = HashSet::new();
    let mut bytes = 0;
    let mut encoded = BinaryBuilder::new();
    let mut payload = Vec::new();
    // Bound temporary decoded documents independently of the size of a
    // compaction batch. Cap binary offsets before Arrow's i32 limit.
    for start in (0..batch.num_rows()).step_by(128) {
        let n = 128.min(batch.num_rows() - start);
        let [strings, ints, doubles, flags] = maps.map(|m| m.slice(start, n));
        let homes =
            decode_typed_arrays(&strings, &ints, &doubles, &flags, &BinaryArray::new_null(n))
                .map_err(external)?;
        for (doc, raw) in homes.into_iter().zip(residue.slice(start, n).iter()) {
            payload.clear();
            payload.extend_from_slice(TAG);
            ciborium::into_writer(&(doc, raw), &mut payload).map_err(external)?;
            if !distinct.contains(&payload) {
                bytes += payload.len();
                if bytes > 512 * 1024 || distinct.len() >= batch.num_rows() / 4 {
                    return Ok(batch);
                }
                distinct.insert(payload.clone());
            }
            if encoded.values_slice().len() + payload.len() > 64 * 1024 * 1024 {
                return Ok(batch);
            }
            encoded.append_value(&payload);
        }
    }
    let mut arrays = batch.columns().to_vec();
    for &i in &cols[..4] {
        arrays[i] = new_null_array(arrays[i].data_type(), batch.num_rows());
    }
    arrays[r] = Arc::new(encoded.finish());
    Ok(RecordBatch::try_new(batch.schema(), arrays)?)
}

fn restore(batch: RecordBatch) -> Result<RecordBatch> {
    let Some(cols) = indices(&batch.schema()) else {
        return Ok(batch);
    };
    let residue = binary(&batch, cols[4])?;
    if !residue.iter().flatten().any(|v| v.starts_with(PREFIX)) {
        return Ok(batch);
    }
    let fields = cols.map(|i| batch.schema().field(i).clone());
    let mut builder = TypedAttrBuilder::new(&fields).map_err(external)?;
    let mut raw = Vec::new();
    let mut unique = HashMap::new();
    let mut selection = Vec::with_capacity(batch.num_rows());
    for (i, payload) in residue.iter().enumerate() {
        let Some(tagged) = payload.filter(|v| v.starts_with(PREFIX)) else {
            selection.push((0, i));
            continue;
        };
        let value = tagged.strip_prefix(TAG).ok_or_else(|| {
            DataFusionError::Execution("unsupported resource dictionary version".into())
        })?;
        let index = match unique.entry(value) {
            std::collections::hash_map::Entry::Occupied(e) => *e.get(),
            std::collections::hash_map::Entry::Vacant(e) => {
                let (doc, original): Snapshot = ciborium::from_reader(value).map_err(external)?;
                builder
                    .append_row(Some(&doc), |_, kind| placement(kind))
                    .map_err(external)?;
                raw.push(original);
                *e.insert(raw.len() - 1)
            }
        };
        selection.push((1, index));
    }
    let mut restored = builder.finish().map_err(external)?;
    restored[4] = Arc::new(BinaryArray::from_iter(raw.iter().map(Option::as_deref)));
    let mut arrays = batch.columns().to_vec();
    for (i, new) in cols.into_iter().zip(restored) {
        arrays[i] = interleave(&[arrays[i].as_ref(), new.as_ref()], &selection)?;
    }
    Ok(RecordBatch::try_new(batch.schema(), arrays)?)
}

#[derive(Debug)]
pub struct ResourceTable(pub Arc<dyn TableProvider>);

fn references_resource(filter: &Expr) -> bool {
    filter
        .column_refs()
        .iter()
        .any(|c| c.name.starts_with("resource_attributes_"))
}

#[async_trait::async_trait]
impl TableProvider for ResourceTable {
    fn schema(&self) -> SchemaRef {
        self.0.schema()
    }
    fn table_type(&self) -> TableType {
        self.0.table_type()
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        let mut push = self.0.supports_filters_pushdown(filters)?;
        for (f, mode) in filters.iter().zip(&mut push) {
            if references_resource(f) {
                // The outer warm index can probe tokens emitted before packing.
                // Keep DataFusion's exact predicate above reconstruction.
                *mode = TableProviderFilterPushDown::Inexact;
            }
        }
        Ok(push)
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&[usize]>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        // The physical maps are null for packed rows. Neither a Parquet
        // predicate nor an early limit may discard rows before restoration.
        let physical: Vec<_> = filters
            .iter()
            .filter(|f| !references_resource(f))
            .cloned()
            .collect();
        let limit = limit.filter(|_| physical.len() == filters.len());
        let filters = physical.as_slice();
        let schema = self.schema();
        let Some(cols) = indices(&schema) else {
            return self.0.scan(state, projection, filters, limit).await;
        };
        let mut full = projection.map_or_else(
            || (0..schema.fields().len()).collect::<Vec<_>>(),
            |p| p.to_vec(),
        );
        if !full.iter().any(|i| cols.contains(i)) {
            return self.0.scan(state, projection, filters, limit).await;
        }
        let requested = full.len();
        for index in cols {
            if !full.contains(&index) {
                full.push(index);
            }
        }
        let input = self.0.scan(state, Some(&full), filters, limit).await?;
        let plan = Arc::new(RestoreExec { input });
        if requested == full.len() {
            return Ok(plan);
        }
        let projection = full[..requested].iter().enumerate().map(|(i, &field)| {
            let name = schema.field(field).name().clone();
            (
                Arc::new(Column::new(&name, i)) as Arc<dyn PhysicalExpr>,
                name,
            )
        });
        Ok(Arc::new(ProjectionExec::try_new(projection, plan)?))
    }
}

#[derive(Debug)]
struct RestoreExec {
    input: Arc<dyn ExecutionPlan>,
}
impl DisplayAs for RestoreExec {
    fn fmt_as(&self, _: DisplayFormatType, f: &mut fmt::Formatter) -> fmt::Result {
        f.write_str(self.name())
    }
}
impl ExecutionPlan for RestoreExec {
    fn name(&self) -> &str {
        "RestoreResources"
    }
    fn properties(&self) -> &Arc<PlanProperties> {
        self.input.properties()
    }
    fn children(&self) -> Vec<&Arc<dyn ExecutionPlan>> {
        vec![&self.input]
    }
    fn apply_expressions(
        &self,
        _: &mut dyn FnMut(&Arc<dyn PhysicalExpr>) -> Result<TreeNodeRecursion>,
    ) -> Result<TreeNodeRecursion> {
        Ok(TreeNodeRecursion::Continue)
    }
    fn with_new_children(
        self: Arc<Self>,
        mut children: Vec<Arc<dyn ExecutionPlan>>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        Ok(Arc::new(Self {
            input: children.remove(0),
        }))
    }
    fn execute(
        &self,
        partition: usize,
        context: Arc<TaskContext>,
    ) -> Result<SendableRecordBatchStream> {
        let stream = self
            .input
            .execute(partition, context)?
            .and_then(|b| async move { restore(b) });
        Ok(Box::pin(RecordBatchStreamAdapter::new(
            self.schema(),
            stream,
        )))
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::schema::{SCHEMA_DEFINITIONS, type_authority::CanonicalType};
    use datafusion::arrow::array::{Int64Array, StringArray};
    use datafusion::arrow::compute::concat_batches;
    use datafusion::arrow::datatypes::{Field, Fields, Schema};

    fn fixture(n: usize) -> RecordBatch {
        let schema = SCHEMA_DEFINITIONS
            .resolve_trace_schema("physical-v5")
            .unwrap()
            .to_iceberg_schema()
            .unwrap();
        let fields: Fields = schema.fields().try_into().unwrap();
        let attrs = typed_columns("resource_attributes").map(|name| {
            fields
                .iter()
                .find(|f| f.name() == &name)
                .unwrap()
                .as_ref()
                .clone()
        });
        let mut builder = TypedAttrBuilder::new(&attrs).unwrap();
        for row in 0..n {
            let resource = serde_json::json!({"service.name":"checkout","process.pid":42,"version":row%2,"float":1.5,"flag":false,"wrong":"text","complex":[1,"test"]});
            builder
                .append_row(resource.as_object(), |key, kind| {
                    if key == "wrong" {
                        Placement::Home(CanonicalType::Int64)
                    } else {
                        placement(kind)
                    }
                })
                .unwrap();
        }
        let mut cols = builder.finish().unwrap().to_vec();
        cols.push(Arc::new(StringArray::from_iter_values(
            (0..n).map(|row| format!("{:032x}", row % 2)),
        )));
        cols.push(Arc::new(Int64Array::from_iter_values(0..n as i64)));
        let mut names = attrs.to_vec();
        for (i, name) in [(5, "resource_identity"), (6, "event")] {
            names.push(Field::new(name, cols[i].data_type().clone(), true));
        }
        RecordBatch::try_new(Arc::new(Schema::new(names)), cols).unwrap()
    }

    #[test]
    fn mixed_files_restore_each_home_residue_and_row_order() {
        let plain = fixture(100);
        let packed = pack(plain.clone()).unwrap();
        assert_eq!(packed.column(0).null_count(), 100);
        let mixed = concat_batches(&plain.schema(), [&plain, &packed]).unwrap();
        let expected = concat_batches(&plain.schema(), [&plain, &plain]).unwrap();
        assert_eq!(restore(mixed).unwrap(), expected);
        assert_eq!(pack(fixture(2)).unwrap(), fixture(2));
    }

    #[test]
    fn parquet_dictionary_round_trip_preserves_original_snapshot() {
        use datafusion::parquet::arrow::{
            ArrowWriter, arrow_reader::ParquetRecordBatchReaderBuilder,
        };
        let plain = fixture(512);
        let packed = pack(plain.clone()).unwrap();
        let mut writer = ArrowWriter::try_new(Vec::new(), packed.schema(), None).unwrap();
        writer.write(&packed).unwrap();
        let reader = ParquetRecordBatchReaderBuilder::try_new(bytes::Bytes::from(
            writer.into_inner().unwrap(),
        ))
        .unwrap();
        let residue = reader
            .metadata()
            .row_group(0)
            .columns()
            .iter()
            .find(|c| c.column_path().string() == "resource_attributes_residue")
            .unwrap();
        assert!(residue.dictionary_page_offset().is_some());
        let scanned = reader.build().unwrap().next().unwrap().unwrap();
        assert_eq!(restore(scanned).unwrap(), plain);
    }

    #[test]
    fn high_cardinality_and_legacy_schemas_stay_inline() {
        let batch = fixture(100);
        let mut arrays = batch.columns().to_vec();
        arrays[4] = Arc::new(BinaryArray::from_iter_values(
            (0u8..100).map(|v| [0xa1, 0x61, b'x', 0x18, v]),
        ));
        let unique = RecordBatch::try_new(batch.schema(), arrays).unwrap();
        assert_eq!(pack(unique.clone()).unwrap(), unique);
        let historical = batch.project(&[6]).unwrap();
        assert_eq!(
            restore(pack(historical.clone()).unwrap()).unwrap(),
            historical
        );
    }

    #[test]
    fn unknown_or_corrupt_dictionary_versions_fail_the_scan() {
        let batch = fixture(16);
        for bytes in [b"\xffSDBR\x02".as_slice(), TAG] {
            let mut arrays = batch.columns().to_vec();
            arrays[4] = Arc::new(BinaryArray::from_iter_values(std::iter::repeat_n(
                bytes, 16,
            )));
            let corrupt = RecordBatch::try_new(batch.schema(), arrays).unwrap();
            assert!(restore(corrupt).is_err());
        }
    }

    #[tokio::test]
    async fn filters_and_projection_work_across_both_encodings() {
        use datafusion::datasource::MemTable;
        use datafusion::prelude::*;
        let batch = fixture(100);
        let table = MemTable::try_new(
            batch.schema(),
            vec![vec![batch.clone(), pack(batch).unwrap()]],
        )
        .unwrap();
        let ctx = SessionContext::new();
        ctx.register_table("signals", Arc::new(ResourceTable(Arc::new(table))))
            .unwrap();
        let batches = ctx
            .sql("SELECT event FROM signals WHERE resource_attributes_int['version'] = 1")
            .await
            .unwrap()
            .collect()
            .await
            .unwrap();
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            100
        );
    }
}
