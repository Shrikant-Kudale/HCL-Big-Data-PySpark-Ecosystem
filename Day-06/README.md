# Day-06 (2026-11-21): Spark SQL, Window Functions, UDFs & Arrow-Optimized Pandas UDFs

## 1. Catalyst Optimizer: Logical -> Physical
1. **Parse** SQL/DataFrame calls into an unresolved logical plan.
2. **Analyze** - resolve tables/columns/types using the catalog (ANSI semantics).
3. **Logical optimization** - rule-based: constant folding, predicate pushdown, column pruning, join reordering, subquery decorrelation.
4. **Physical planning** - generate candidate physical plans, pick via cost (statistics, `ANALYZE TABLE`), e.g. BroadcastHashJoin vs SortMergeJoin.
5. **Code generation** - Tungsten **whole-stage codegen** fuses pipelined operators into one Java method (marked `*(n)` in `explain`), eliminating virtual calls and keeping data in registers/off-heap UnsafeRows.
`catalyst_explain_plans.py` prints `simple`, `extended`, `codegen`, `cost`, and `formatted` modes.

## 2. Window Functions
`func() OVER (PARTITION BY ... ORDER BY ... ROWS|RANGE BETWEEN ...)` computes per-row results without collapsing rows. Spark must shuffle by the partition key and sort within it - always choose a partition key with good cardinality (an empty `PARTITION BY` moves everything to one task).
- Ranking: `row_number`, `rank` (gaps), `dense_rank` (no gaps), `ntile`.
- Offset: `lag`, `lead`, `first_value`, `last_value`.
- Frames: `ROWS BETWEEN 6 PRECEDING AND CURRENT ROW` (physical rows) vs `RANGE BETWEEN INTERVAL 7 DAYS PRECEDING AND CURRENT ROW` (logical value range).

## 3. UDF Performance Ladder
| Option | Mechanism | Cost |
|---|---|---|
| Built-in functions / SQL | Catalyst-optimizable, codegen | Fastest - always first choice |
| Scala/Java UDF | JVM, opaque to optimizer | Medium |
| Python UDF (row-at-a-time, pickle) | JVM <-> Python serialization per row | Slowest |
| **Arrow-optimized Python UDF** (`useArrow=True`, default-able in Spark 4) | Columnar Arrow batches | ~2x+ faster than pickle |
| **Pandas UDF** (`@pandas_udf`) | Arrow batches -> `pd.Series`, vectorized NumPy | Fast for numerics/ML inference |
Rules: keep UDFs deterministic; avoid them in filters that block predicate pushdown; tune `spark.sql.execution.arrow.maxRecordsPerBatch`.

## 4. Enterprise Use Case
BFSI transaction analytics: rank merchants per customer, compute 7-day rolling spend and day-over-day change to feed risk rules; vectorized UDF scores each transaction with a lightweight statistical anomaly function.

## 5. Runbook
| Symptom | Cause | Fix |
|---|---|---|
| Window stage has 1 task | `PARTITION BY` missing/constant | Add a real partition key or pre-aggregate |
| `WindowExec` spill to disk | Huge partitions per key | Increase memory, reduce frame size, split heavy keys |
| Python UDF job 10x slower | Row-at-a-time serialization | Rewrite with built-ins, or Pandas/Arrow UDF |
| `ArrowInvalid` / type errors | Pandas dtype vs declared return type | Match return schema, cast explicitly, handle NaN |
| Plan shows no pushdown | UDF/cast on filter column | Filter on raw columns before applying UDFs |
