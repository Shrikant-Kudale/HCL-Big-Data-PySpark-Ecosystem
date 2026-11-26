# Day-11 (2026-11-26): Distributed Machine Learning at Scale with PySpark MLlib

## 1. MLlib Architecture
`pyspark.ml` (DataFrame-based API, the maintained one; `pyspark.mllib` RDD API is maintenance-only). Core abstractions:
- **Transformer** (`transform`): `VectorAssembler`, `StringIndexerModel`, fitted models.
- **Estimator** (`fit` -> Transformer): `StringIndexer`, `StandardScaler`, `GBTClassifier`, `ALS`.
- **Pipeline** chains stages and guarantees identical feature logic at train and score time; a fitted `PipelineModel` is a single serializable artifact.
- **Evaluator** + **ParamGridBuilder** + **CrossValidator / TrainValidationSplit** for tuning.

## 2. How Training Distributes
- Data stays partitioned; features are packed into `Vector` columns (dense/sparse).
- Tree ensembles (RandomForest/GBT): the driver coordinates level-wise tree growth; executors compute **histogram statistics per feature bin** (`maxBins`) on their partitions and aggregate with `treeAggregate`. Cost grows with `maxDepth`, `numTrees`, features, bins.
- Linear models/logistic regression: iterative L-BFGS, each iteration an aggregate over data - **cache** the training DataFrame.
- ALS: block-partitioned alternating least squares; user/item factor blocks are exchanged via shuffles (`numUserBlocks`, `numItemBlocks`); `implicitPrefs=True` for clicks/views.

## 3. Feature Engineering Rules
1. `StringIndexer(handleInvalid="keep")` + `OneHotEncoder` for categoricals (high cardinality: hashing or frequency-based indexing).
2. Impute nulls (`Imputer`) before assembling - `VectorAssembler(handleInvalid="keep|skip|error")`.
3. `StandardScaler(withMean=True)` mainly for linear/SVM/KMeans; trees do not need it.
4. Handle class imbalance (weightCol, undersampling) - fraud/churn are rare classes; evaluate with **PR-AUC** not accuracy.
5. Split by time or by entity to avoid leakage.

## 4. Hyperparameter Tuning at Scale
`CrossValidator(parallelism=N)` fits N models concurrently (needs cluster headroom). Cache the data, keep grids small (random-search style grid), use `collectSubModels=False`. For large data prefer `TrainValidationSplit`.

## 5. Files
- `mllib_churn_pipeline.py`: preprocessing + RandomForest vs GBT, CrossValidator on PR-AUC, feature importances, model persistence.
- `als_recommender.py`: implicit-feedback ALS for plan/add-on recommendations with ranking evaluation.
- `churn_customers_sample.csv`.

## 6. Enterprise Use Case
Telecom churn: 40M subscribers x 120 behavioural features; weekly retraining, scores pushed to CRM campaign tooling. ALS recommends data-add-on packs to prepaid users.

## 7. Runbook
| Symptom | Cause | Fix |
|---|---|---|
| `Java heap space` in tree training | Too many bins/depth for executor | Reduce `maxBins/maxDepth`, increase executor memory, fewer cores per executor |
| Model scores 0.99 AUC then collapses in prod | Label/time leakage | Time-based split, remove post-event features |
| CrossValidator takes forever | Grid too large, `parallelism=1` | Reduce grid, set `parallelism`, cache input |
| ALS gives NaN predictions | Cold-start users/items | `coldStartStrategy="drop"`, fallback to popularity |
| `Unseen label` error at scoring | New category | `StringIndexer(handleInvalid="keep")` |
