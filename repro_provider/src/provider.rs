use async_trait::async_trait;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::memory::DataSourceExec;
use datafusion::common::{stats::Precision, ColumnStatistics, DFSchema, ScalarValue, Statistics};
use datafusion::datasource::{
    listing::PartitionedFile,
    object_store::ObjectStoreUrl,
    physical_plan::{FileGroup, FileScanConfigBuilder, ParquetSource},
    table_schema::TableSchema,
    TableProvider,
};
use datafusion::logical_expr::{self};
use datafusion::parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use datafusion::physical_plan::{self};
use datafusion::prelude::*;
use std::path::{Path, PathBuf};
use std::{any::Any, error::Error, sync::Arc};

#[derive(Debug, Clone)]
struct DummyCatalog {}

unsafe impl Sync for DummyCatalog {}
unsafe impl Send for DummyCatalog {}

#[derive(Clone, Debug)]
struct CatalogEntry {
    parquet_path: String,
    row_count: usize,
    a_min: i64,
    a_max: i64,
    a_distinct: usize,
    b: i32,
    file_size: u64,
}

impl DummyCatalog {
    fn new() -> Self {
        Self {}
    }

    fn list(&self) -> Vec<CatalogEntry> {
        let dummy_entry = CatalogEntry {
            parquet_path: "canned.parquet".to_string(),
            row_count: 10,
            a_min: 0,
            a_max: 9,
            a_distinct: 9,
            b: 42,
            file_size: 529,
        };
        vec![dummy_entry]
    }
}

#[derive(Clone, Debug)]
pub struct ReproProvider {
    catalog_conn: DummyCatalog,
    pub base_path: String,
    pub file_schema: SchemaRef,
}

impl ReproProvider {
    pub fn try_new(base_path: &Path) -> Result<Self, Box<dyn Error + Send + Sync>> {
        // Make catalog connection
        let catalog_conn = DummyCatalog::new();
        // Get first canary file
        let files = catalog_conn.list();
        if files.len() != 1 {
            return Err(Box::from("No reference file for schema inference"));
        }
        let os_base_path = base_path.to_str().ok_or("no valid base path provided")?;
        let mut canary_file = base_path.to_path_buf();
        canary_file.push(files[0].parquet_path.clone());
        // Read and clone its schema, clearing metadata (which may contain
        // cruft from tools used to create the parquet file, e.g. pandas or polars)
        let canary_data = std::fs::File::open(canary_file)?;
        let reader = ParquetRecordBatchReaderBuilder::try_new(canary_data)?;
        let file_schema = Arc::new(Schema::new(reader.schema().fields().to_vec()));

        // Create ReproProvider
        Ok(ReproProvider {
            catalog_conn: catalog_conn,
            base_path: os_base_path.to_string(),
            file_schema: file_schema,
        })
    }

    fn make_file_groups(&self) -> Result<Vec<FileGroup>, Box<dyn Error + Send + Sync>> {
        // "Query" the catalog
        let entries = self.catalog_conn.list();
        // Build list of partitioned files
        let files: Vec<PartitionedFile> = entries
            .iter()
            .map(|entry| {
                // Get overall statistics
                let mut statistics = Statistics::new_unknown(&self.file_schema)
                    .with_num_rows(Precision::Exact(entry.row_count))
                    .with_total_byte_size(Precision::Exact(entry.file_size as usize));
                // Create statistics for "a" column
                let a_idx = self.file_schema.index_of("a").unwrap();
                let a_statistics = ColumnStatistics {
                    null_count: Precision::Exact(0),
                    max_value: Precision::Exact(ScalarValue::Int64(Some(entry.a_max))),
                    min_value: Precision::Exact(ScalarValue::Int64(Some(entry.a_min))),
                    sum_value: Precision::Absent,
                    distinct_count: Precision::Exact(entry.a_distinct),
                    byte_size: Precision::Exact(std::mem::size_of::<i64>() * entry.row_count),
                };
                statistics.column_statistics[a_idx] = a_statistics;
                // Created partitioned file object and add partition_values
                let mut path = PathBuf::new();
                path.push(self.base_path.clone());
                path.push(entry.parquet_path.clone());
                let os_path = path.to_str().unwrap();
                let mut file = PartitionedFile::new(
                    object_store::path::Path::from(os_path),
                    entry.file_size, // row count estimate
                );
                file.partition_values = vec![ScalarValue::Int32(Some(entry.b))];
                file
            })
            .collect();
        // Make one trivial file group. This is fine since this dummy repro dataset
        // has only one file.
        let groups = vec![FileGroup::new(files)];
        Ok(groups)
    }
}

fn repro_partitions() -> Vec<Arc<Field>> {
    vec![Arc::new(Field::new("b", DataType::Int32, true))]
}

#[async_trait]
impl TableProvider for ReproProvider {
    fn as_any(&self) -> &dyn Any {
        self
    }

    fn schema(&self) -> SchemaRef {
        let mut fields = self.file_schema.fields().to_vec();
        let extras = repro_partitions();
        for field in extras {
            fields.push(field);
        }
        Arc::new(Schema::new(fields))
    }

    fn table_type(&self) -> logical_expr::TableType {
        logical_expr::TableType::Base
    }

    async fn scan(
        &self,
        state: &dyn datafusion::catalog::Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> datafusion::error::Result<Arc<dyn physical_plan::ExecutionPlan>> {
        // Prune catalog
        let file_groups = self.make_file_groups()?;

        // Parse predicate
        let df_schema = DFSchema::try_from(self.schema())?;
        // convert filters like [`a = 1`, `b = 2`] to a single filter like `a = 1 AND b = 2`
        let predicate = logical_expr::utils::conjunction(filters.to_vec());
        let predicate = predicate
            .map(|predicate| state.create_physical_expr(predicate, &df_schema))
            .transpose()?
            // if there are no filters, use a literal true to have a predicate
            // that always evaluates to true we can pass to the index
            .unwrap_or_else(|| datafusion::physical_expr::expressions::lit(true));

        // Build Parquet Source
        let object_store_url = ObjectStoreUrl::local_filesystem();
        let partitions = repro_partitions();
        let table_schema = TableSchema::new(self.file_schema.clone(), partitions);
        let source = Arc::new(ParquetSource::new(table_schema).with_predicate(predicate));
        let file_scan_config_builder = FileScanConfigBuilder::new(object_store_url, source)
            .with_file_groups(file_groups)
            .with_projection_indices(projection.cloned())?
            .with_limit(limit)
            .build();

        // Create and return executor
        let exec = DataSourceExec::from_data_source(file_scan_config_builder);
        Ok(exec)
    }

    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> datafusion::error::Result<Vec<logical_expr::TableProviderFilterPushDown>> {
        Ok(vec![
            logical_expr::TableProviderFilterPushDown::Inexact;
            filters.len()
        ])
    }
}
