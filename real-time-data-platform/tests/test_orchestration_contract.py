"""DAG contract the design requires, checked without importing Airflow.

Airflow 3 and the Kubernetes provider are not installed in the unit-test
environment. The DAG files are plain Python, so the wiring is asserted on
the source: retry policy, the quality gate in front of publish, the
fail-on-try hook, and the retention command.
"""
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]


def _text(rel: str) -> str:
    return (ROOT / rel).read_text()


def test_default_retries_backoff():
    src = _text("orchestration/dags/rtdp_common.py")
    assert '"retries": 2' in src
    assert '"retry_exponential_backoff": True' in src
    assert "retry_delay" in src


def test_lake_ingest_is_scheduled_and_can_fail_once():
    src = _text("orchestration/dags/lake_ingest_dag.py")
    assert 'schedule="@daily"' in src
    assert "catchup=False" in src
    assert "--fail-on-try" in src
    assert "--try-number" in src
    assert "dataplatform.orchestration.lake_ingest" in src


def test_quality_gate_blocks_publish():
    src = _text("orchestration/dags/dbt_batch_dag.py")
    assert "catchup=False" in src
    assert 'pod_task("dbt_test"' in src
    assert "retries=0" in src
    assert "refresh_raw >> dbt_run >> dbt_test >> publish" in src
    assert "dbt-ol test" in src
    assert "governance.enforce publish" in src


def test_retention_dag_runs_the_catalog_job():
    src = _text("orchestration/dags/retention_dag.py")
    assert 'schedule="@daily"' in src
    assert "catchup=False" in src
    assert "dataplatform.governance.retention" in src


def test_airflow_uses_the_kubernetes_executor():
    src = _text("orchestration/deploy/airflow-values.yaml")
    assert "executor: KubernetesExecutor" in src
