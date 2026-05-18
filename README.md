# datafusion-python 53 issue reproduction

A custom table-provider written in Rust and then expoed via python is working with
datafusion and datafusion-python version 52, but after the upgrade to 53 is getting
an error where a filter involving a literal 64-bit integer is appearing to get a
type mismatch across the FFI layer leading to an error like

```
assertion `left == right` failed: Simplified expression should have the same data type as the original
  left: Null
 right: Int64
```

## Dummy dataset description

The repro table provider is a partitioned parquet dataset with a custom (and trivial)
catalog listing a single canned parquet file, which was created using Polars

```python
import polars as pl
df = pl.DataFrame({"a":range(10)})
df.write_parquet('dummy_dataset/canned.parquet')
```

and its file size was read from disk and embedded in the Rust code.

The repro provider is constructed using the base path, which in this case is the 
path to `dummy_dataset`. The SQL query to be run on this dataset that reproduces the error is

```sql
SELECT * FROM dummy_table WHERE a < 5
```

## Running the successful Rust test

A cargo test queries the dummy dataset successfully:

```
cd repro_provider
cargo test -- --no-capture
```

with output including the following table:

```
running 1 test
Creating new table dummy_table
+---+----+
| a | b  |
+---+----+
| 0 | 42 |
| 1 | 42 |
| 2 | 42 |
| 3 | 42 |
| 4 | 42 |
+---+----+
test tests::test_i64_filter ... ok
```

## Running the unsuccesful Python equivalent

The python repro script first runs a successful query that queries the table with a simple limit,
and then runs the repro query, which involves pushing the `WHERE a < 5` across
the FFI layer:
```
cd py_repro_provider
uv venv
source .venv/bin/activate
maturin develop
python repro.py
```

This will output something like this, followed by backtrace info:
```
Successful query:
   a   b
0  0  42
Unsuccesful query:

thread '<unnamed>' panicked at /home/jwimberley/.cargo/registry/src/index.crates.io-1949cf8c6b5b557f/datafusion-physical-expr-53.1.0/src/simplifier/mod.rs:76:17:
assertion `left == right` failed: Simplified expression should have the same data type as the original
  left: Null
 right: Int64
note: run with `RUST_BACKTRACE=1` environment variable to display a backtrace
```
