# Completion report — Batch & Stream Processing

Audit of the batch and stream extension inside `real-time-data-platform/`
(`orchestration/`, `stream-processing/`, `batch-processing/`, and the processing
GitOps under `processing/` and `infra/argocd/real-time-data-platform/`)
against [`docs/design-batch-stream-processing.md`](../docs/design-batch-stream-processing.md)
on `main` at `27545d7`, then again after the fixes on this branch.

This report does not re-score the earlier CDC, lake, dbt, and governance platform
except where the extension depends on it.

Status values: **done**, **partial**, **missing**.
Cluster runs (Airflow on k3s, Flink scale test, Spark scale test, live Marquez)
are **gated**. They stay **done** where committed evidence already meets the
acceptance line. This environment has no Docker daemon and no k3s, so those
runs were not repeated and no new numbers were invented.

## Counts

| | done | partial | missing |
|---|---:|---:|---:|
| Before (main `27545d7`) | 18 | 2 | 0 |
| After (this branch) | 20 | 0 | 0 |

20 design rows (gap table 3, architecture 3, build order 8, acceptance 6).
The two partial rows were one defect: `WindowAggregation.Sum.merge` dropped
`method` and `status` when the left accumulator was empty. Tumbling windows
usually call `add` rather than `merge`, which is why the scale test still
matched 153/153 panes. After the fix, both rows are **done**. The scale-test
numbers were not re-measured and are not restated as new results.

Automated tests the design's behaviours did not have are listed separately
and are not in the 20.

## Gap coverage

| # | Requirement | Before | Evidence | Notes |
|---|---|---|---|---|
| G2 | Airflow orchestration of the batch layer | done | `orchestration/dags/lake_ingest_dag.py`, `dbt_batch_dag.py`, `retention_dag.py`, `orchestration/deploy/airflow-values.yaml` (`executor: KubernetesExecutor`), `orchestration/RUNS.md` | Retry, 7-day backfill, and quality-gate failure are written up with task logs under `docs/evidence/orchestration/`. |
| G3a | Flink at scale on Kubernetes | done | `stream-processing/job/` (Java, reason in `stream-processing/SCALE-TEST.md`), `stream-processing/k8s/payments-window-agg.yaml`, `stream-processing/SCALE-TEST.md` | Throughput 477,729 / 660,091 / 1,255,258 events/s at parallelism 1 / 2 / 4. TaskManager kill: 0 duplicates under `read_committed`. The merge defect is scored under A2, not here: the scale-test artifact the gap asks for exists. |
| G3b | Spark at scale on Kubernetes | done | `batch-processing/jobs/mart_daily_revenue.py`, `jobs/generate_dataset.py`, spark-operator values, `batch-processing/SCALE-REPORT.md` | 47,199,452 rows, 1,366.3 MiB. Two executor configurations (and a memory-overhead and shuffle-partition pass). Output matched dbt: 0 rows only-in-spark, only-in-dbt, or differing. |

## Architecture

| # | Requirement | Before | Evidence | Notes |
|---|---|---|---|---|
| A1 | Airflow on Kubernetes: three DAGs, retry, backfill, quality gate | done | DAGs above. `lake_ingest_dag` passes `--fail-on-try` and `--try-number`. `dbt_batch_dag` is `refresh_raw >> dbt_run >> dbt_test >> publish` with `retries=0` on `dbt_test`. `retention_dag` runs `python -m dataplatform.governance.retention`. Default retries 2 with exponential backoff in `orchestration/dags/rtdp_common.py`. `catchup=False` on all three. | Demonstrations are historical (2026-12-05 UTC). Not re-executed here. |
| A2 | Flink job: watermarks, allowed lateness, checkpoints on MinIO, exactly-once sink, savepoint, scale test | partial → **done** | `PaymentWindowJob.java`: bounded out-of-orderness 5 s, allowed lateness 30 s, side output for late events, `DeliveryGuarantee.EXACTLY_ONCE`, checkpoints in the scale-test report and `production-checkpoint-config.json`. Savepoint restore demonstrated (`savepoint-savepoint.json`). | Before: `Sum.merge` dropped `method` and `status` when the left accumulator was empty. After: it copies them from the right accumulator in that case, and `WindowAggregationTest` (4 tests, 0 failures) covers add, both merge orders, and two empty accumulators. |
| A3 | Spark `SparkApplication`, generated dataset, two executor configs, shuffle notes, cross-check against dbt | done | `batch-processing/SCALE-REPORT.md`, `scale-test/run_spark.py`, `scale-test/compare.py`, `scale-test/crosscheck_dbt.sh` | Dynamic allocation was not used. The design allows explicit executor scaling instead. That is what ran (1, 2, and 3 executors). Negative result kept: on this one node DuckDB built the same mart faster than Spark. |

## Build order

| # | Step | Before | Evidence | Notes |
|---|---|---|---|---|
| B1 | Substrate in place (Kafka, lake, dbt); do not fork it | done | Existing `dataplatform/`, `dbt/`, Debezium connector. Ingest reads `raw.<table>` views from `dataplatform/warehouse/duck.py`. | |
| B2 | Airflow KubernetesExecutor and `lake_ingest_dag` | done | `orchestration/RUNS.md` §1, `docs/evidence/orchestration/scheduled-green/` | Idempotent overwrite is implemented in `dataplatform/orchestration/lake_ingest.py`. No unit test of that ranking yet (see T1). |
| B3 | `dbt_batch_dag`, then retry, backfill, gate failure in `RUNS.md` | done | `orchestration/RUNS.md` §2–§4 | |
| B4 | `retention_dag` wired to the governance catalog | done | DAG command is `python -m dataplatform.governance.retention`, which reads `catalog/classification.yaml` | |
| B5 | Flink checkpoints, exactly-once, savepoint, scale test | partial → **done** | Same defect as A2, closed by the same fix. The operator manifests and the scale report were already present. | |
| B6 | Spark via spark-operator, two configs, dbt cross-check | done | `SCALE-REPORT.md` | |
| B7 | Airflow and Flink emit OpenLineage to the existing Marquez | done | `orchestration/deploy/airflow-values.yaml` (http transport to `marquez:5000`), `dataplatform/orchestration/lake_ingest.py` `emit_lineage`, `stream-processing/job/.../Lineage.java`, `docs/evidence/lineage/README.md` (Flink job in a 57-node graph next to CDC and dbt) | Live Marquez query gated. |
| B8 | GitOps: new components in the existing Argo CD app set | done | `infra/argocd/real-time-data-platform/processing-operators.yaml`, `processing-workloads.yaml`, `processing-project.yaml`, `real-time-data-platform-root.yaml` | |

## Acceptance criteria

| # | Criterion | Before | Evidence | Notes |
|---|---|---|---|---|
| AC1 | All three DAGs green on schedule on Kubernetes, not only standalone Airflow | done | `orchestration/RUNS.md` §1: `lake_ingest_dag` `scheduled__2026-12-05`, `dbt_batch_dag` `scheduled__2026-12-05T02:00:00`, `retention_dag` `scheduled__2026-12-05`, all success, KubernetesExecutor | Gated re-run. `dbt_batch_dag` is paused between demonstrations; the report says so. |
| AC2 | `RUNS.md` documents retry, multi-day backfill, and a quality-gate failure that blocked publish | done | §2 attempt 1 failed, attempt 2 success. §3 seven `backfill__` runs plus a byte-identical re-run of 2026-11-27. §4 `dbt_test` failed, `publish` `upstream_failed`, serving object ETags unchanged | Logs under `docs/evidence/orchestration/`. |
| AC3 | Flink: checkpoints on MinIO, savepoint restore, no duplicate windows after a TaskManager kill | done | `SCALE-TEST.md` sections "exactly-once with a TaskManager killed" and "savepoint taken and restored". `read_uncommitted` showed 9 aborted duplicates; `read_committed` showed 0. | The merge defect does not contradict those measurements. |
| AC4 | Scale test reports throughput and latency at two or more parallelism levels, with checkpoint duration and size | done | Parallelism 1, 2, and 4, plus live latency at p=1 and p=4 | |
| AC5 | Spark report: rows and bytes, two executor configs, tuning notes, output matches dbt | done | `SCALE-REPORT.md` | |
| AC6 | Marquez shows an Airflow run and the Flink job beside CDC/dbt lineage | done | `docs/evidence/lineage/README.md`, `marquez-jobs.json`, `marquez-lineage-graph-from-flink-job.json` | Gated re-query. |

## Behaviours with no automated test (not in the 20)

The design requires these behaviours. Before this branch they were evidenced
only by narrative and logs, or not at all. CI's processing step compiled the
DAGs and asserted `schedule=` and `catchup=False`. It did not check the
quality-gate edge, the ingest ranking, or the window aggregate.

| # | Behaviour | Before | After | Notes |
|---|---|---|---|---|
| T1 | Lake ingest ranking is idempotent per business day (latest LSN wins, delete drops the key, a replay does not change the checksum) | missing | **done** | `curate_select` is the SQL `curate()` runs. `test_ranking_is_idempotent_and_drops_deletes` uses in-memory DuckDB. No MinIO. |
| T2 | `--fail-on-try` exits non-zero before any storage call | missing | **done** | `test_fail_on_try_exits_before_storage` expects exit 75. |
| T3 | DAG contract: retries with backoff, `dbt_test` is not retried and sits in front of `publish`, retention task calls the governance module | missing | **done** | `tests/test_orchestration_contract.py`. Airflow is not imported; the DAG source is what is checked. |
| T4 | `WindowAggregation.Sum` add and merge | missing | **done** | `WindowAggregationTest`, 4 tests, 0 failures. |

## Gated — not faked

| Item | Why it did not run here | What already exists |
|---|---|---|
| Airflow on k3s (scheduled runs, retry, backfill, gate failure) | No cluster, no Airflow | `orchestration/RUNS.md`, `docs/evidence/orchestration/` |
| Flink scale test, savepoint, TaskManager kill | No Kubernetes, no Kafka, no MinIO | `stream-processing/SCALE-TEST.md`, `docs/evidence/stream-processing/` |
| Spark scale test and the 47.2M-row dbt cross-check | No spark-operator, dataset is on the lab MinIO | `batch-processing/SCALE-REPORT.md` |
| Live Marquez graph | Marquez is not running here | `docs/evidence/lineage/` |
| GHCR image push and the tag bump onto `main` | Pull requests must not push to `main`. The workflow already skips the image job on `pull_request`. | `.github/workflows/real-time-data-platform.yml` |

## Tests run for this audit

Local, 2026-12-05. Python 3.12, DuckDB via `dbt-duckdb` 1.11.1 / dbt 1.12.8, JDK 21, Maven 3.8.7, kubeconform 0.7.0, OpenTofu 1.13.11, Helm 3.22.1.

| Command | Result |
|---|---|
| `python3 -m pytest -q tests` | **24 passed, 0 failed**, 1 DeprecationWarning (`opentelemetry._logs` inside FastAPI). First collection failed before any test ran: this VM's system NumPy was 1.26.4 and pyarrow 26 requires NumPy 2. Upgrading NumPy in the user environment cleared it. That is not a repo change. A clean `pip install -r requirements-dev.txt` on GitHub-hosted runners resolves NumPy with pyarrow. |
| `dbt parse --project-dir dbt --profiles-dir dbt` | pass |
| `python -m dataplatform.governance.enforce snowflake` vs `snowflake/generated/governance.sql` | diff empty |
| `python -m py_compile` of DAGs, Spark jobs, scale-test harnesses, plus the CI `schedule=` / `catchup=False` assert | pass |
| `mvn -B -f stream-processing/job/pom.xml test` and `package` | **4 tests, 0 failures**, package succeeded |
| `kubectl kustomize` of `deploy/targets/*` and `processing/targets/*` through kubeconform | deploy targets 23 valid / 0 invalid. Processing targets 9 valid, 1 skipped (FlinkDeployment has no published schema; same `-ignore-missing-schemas` as CI). |
| Helm template of Airflow 1.22.0, Flink operator 1.16.1, spark-operator 2.6.0, then kubeconform | 20, 8, and 18 resources valid, 0 invalid |
| `tofu fmt -check` and `tofu validate` in `infra/tofu/snowflake` | pass |

## What changed

- `WindowAggregation.Sum.merge` copies `method` and `status` from the right accumulator when the left one is empty. Unit tests cover it.
- `curate_select` is the ranking SQL, called by `curate()`. Behaviour of the job is unchanged; it can be tested without MinIO.
- New tests: `tests/test_lake_ingest.py`, `tests/test_orchestration_contract.py`, `tests/test_mart_semantics.py`. The mart test runs the dbt model's SQL (jinja refs substituted) on a hand-checked change log and checks the Spark source still contains the same filters. It does **not** execute Spark and does **not** replace `SCALE-REPORT.md`.
- `stream-processing/job/pom.xml` pins `maven-compiler-plugin` 3.13.0 and Surefire 3.5.2, and adds JUnit 5. Maven 3.8.7's default compiler plugin 3.1 ignores `maven.compiler.release` and asks JDK 21 for source 1.5, so `mvn test` failed on this machine until the pin. The last successful GitHub run of this workflow (`76ccd49`) already compiled the module, so the hosted runner's Maven was new enough. The pin keeps both working.

Rows not listed as changed above stayed **done**. No design row moved to missing.

## Negative result kept

The merge bug was real and was not visible in the committed scale test, because that job's tumbling windows did not need `merge` to match 153/153 panes. Fixing it does not change those measured throughputs. They are not re-quoted here as a new run.
