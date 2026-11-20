# Day-05 (2026-11-20): PySpark DataFrames, Structured APIs & Complex Nested Data

## 1. Why DataFrames
A DataFrame is a distributed table with a schema; operations compile into a logical plan that **Catalyst** optimizes and **Tungsten** executes with off-heap binary rows and whole-stage codegen. Compared with RDD lambdas, Python never touches the rows (JVM executes built-in expressions), so performance is near-Scala.

## 2. Explicit Schema Enforcement
Inferring schema requires a full extra pass over JSON/CSV and silently drifts (`long` vs `double`). Production pipelines declare `StructType` and use `mode=PERMISSIVE` with `columnNameOfCorruptRecord` (route to quarantine), or `FAILFAST` for contract-critical feeds.

## 3. Complex Types
| Type | Access | Tools |
|---|---|---|
| `StructType` | `col("customer.address.city")` | `withField`, `dropFields`, `select("customer.*")` |
| `ArrayType` | `getItem`, `size`, `array_contains` | `explode`, `posexplode`, `transform`, `filter`, `aggregate` |
| `MapType` | `col("attrs")["k"]` | `map_keys`, `map_values`, `explode`, `map_filter` |
| `VARIANT` (Spark 4.0) | `variant_get(v, '$.a.b', 'int')` | `parse_json`, `try_variant_get`, schema-free semi-structured payloads stored in a single binary column, faster than JSON strings |

## 4. `explode` Family
- `explode` drops rows with null/empty arrays; `explode_outer` keeps them with null.
- `posexplode` adds the element position (line-number semantics for order lines).
- Exploding multiplies row count: aggregate or filter before exploding when possible.

## 5. Null-Safe Wrangling
Use `coalesce`, `when/otherwise`, `try_cast` (ANSI mode makes invalid `cast` raise errors), `na.fill/drop`, `<=>` null-safe equality, and `nullif`. Avoid Python UDFs for null handling.

## 6. Enterprise Use Case
Retail omni-channel order feed: JSON events with nested customer, line-item arrays and open-ended attribute maps. Flattening yields a clean `order_lines` fact table plus a quarantine table for malformed events (see `nested_schema_pipeline.py`).

## 7. Runbook
| Symptom | Cause | Fix |
|---|---|---|
| All columns null after `from_json` | Schema mismatch (type/case) | Compare with a sampled `spark.read.json`; check timestamp formats |
| `CAST_INVALID_INPUT` | ANSI mode strict casting | Use `try_cast` or clean input first |
| Exploded dataset huge | Cartesian effect of multiple `explode` calls | Explode one array at a time, aggregate in between |
| Driver slow with many columns | Very wide plans | Select needed columns early; avoid `withColumn` in loops (use `select`/`withColumns`) |
