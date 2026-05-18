use super::ReproProvider;
use datafusion::arrow::util::pretty::pretty_format_batches;
use datafusion::prelude::SessionContext;
use std::error::Error;
use std::path::PathBuf;
use std::sync::Arc;
use tokio;

#[tokio::test(flavor = "multi_thread", worker_threads = 1)]
pub async fn test_i64_filter() -> Result<(), Box<dyn Error + Send + Sync>> {
    // Create DataFusion session
    let ctx = SessionContext::new();

    // Register via table provider
    let table_name = "dummy_table";
    let mut base_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"));
    base_path.push("dummy_dataset");
    println!("Creating new table {}", table_name,);
    let stp = ReproProvider::try_new(&base_path).unwrap();
    ctx.register_table(table_name, Arc::new(stp))?;
    assert!(ctx.table_exist(table_name)?);

    // Run test query
    let df = ctx
        .sql("SELECT * FROM dummy_table WHERE a < 5")
        .await?;
    let table = df.collect().await?;
    let pretty_results = pretty_format_batches(&table)?.to_string();
    println!("{}", &pretty_results);
    Ok(())
}
