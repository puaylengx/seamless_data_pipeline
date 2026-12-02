"""ต้องมี Airflow (รันใน image apache/airflow ผ่าน tests/run_in_docker.sh) — ข้ามถ้าไม่มี"""
from __future__ import annotations

from types import SimpleNamespace
from unittest import mock

import pandas as pd
import pytest

pytest.importorskip("airflow")

from airflow.exceptions import AirflowFailException, AirflowSkipException  # noqa: E402

from conftest import ROOT  # noqa: E402

LOAD_RESULT = {"status": "success", "subject": "DGSI : Staging Student", "updated_samples": []}
ERR = {"column": "citizenId", "rule": "required", "bad_rows": 1, "severity": "error"}
WARN = {"column": "lastNameEn", "rule": "required_non_resident", "bad_rows": 102, "severity": "warn"}


@pytest.fixture(scope="module")
def dag():
    try:
        from airflow.dag_processing.dagbag import DagBag
    except ImportError:
        from airflow.models.dagbag import DagBag
    bag = DagBag(dag_folder=str(ROOT / "dags" / "staging_student_dag.py"), include_examples=False)
    assert bag.import_errors == {}
    return bag.get_dag("staging_student_pipeline")


def test_task_order(dag):
    assert dag.get_task("validate").upstream_task_ids == {"load"}
    assert dag.get_task("notify").upstream_task_ids == {"validate"}
    assert dag.get_task("notify").trigger_rule == "all_done"  # ส่งอีเมลแม้ validate แดง


def test_failure_callbacks(dag):
    """validate แดงได้โดยไม่ส่งอีเมล failure ซ้ำ (ผลอยู่ในอีเมลสรุปแล้ว); task อื่นยังแจ้งตามปกติ"""
    assert not dag.get_task("validate").on_failure_callback
    assert dag.get_task("load").on_failure_callback
    assert dag.get_task("notify").on_failure_callback


class FakeTI:
    def __init__(self, xcoms=None):
        self.xcoms = dict(xcoms or {})

    def xcom_push(self, key, value):
        self.xcoms[("validate", key)] = value

    def xcom_pull(self, task_ids, key="return_value"):
        return self.xcoms.get((task_ids, key))


def _call(dag, task_id, ti, fakes, *args):
    fn = dag.get_task(task_id).python_callable
    with mock.patch.dict(fn.__globals__, {"get_current_context": lambda: {"ti": ti}, **fakes}):
        return fn(*args)


def _validate_fakes(datadict_file, issues=None, error=None):
    def run(engine, schema, view, spec):
        if error:
            raise error
        return [dict(i) for i in issues]

    return {
        "get_staging_student_datadict_dir": lambda: "/nowhere",
        "latest_datadict": lambda folder: datadict_file,
        "get_conn": lambda conn_id: None,
        "build_engine_from_airflow_conn": lambda conn: None,
        "write_audit_line": lambda payload: None,
        "validate_against_datadict": run,
        "failure_samples": lambda *a, **k: None,
    }


def test_validate_fails_after_pushing_result(dag, datadict_file):
    ti = FakeTI()
    with pytest.raises(AirflowFailException, match="1 รายการ"):
        _call(dag, "validate", ti, _validate_fakes(datadict_file, [ERR, WARN]), LOAD_RESULT)

    pushed = ti.xcoms[("validate", "validation")]
    assert pushed["status"] == "failed" and pushed["fields"] == 14
    assert [i["label"] for i in pushed["issues"]] == ["ต้องมีค่า", "ต้องมีค่า · ยกเว้น: ต่างชาติ"]


def test_validate_passes_with_only_warnings(dag, datadict_file):
    ti = FakeTI()
    out = _call(dag, "validate", ti, _validate_fakes(datadict_file, [WARN]), LOAD_RESULT)
    assert out["status"] == "ok" and ti.xcoms[("validate", "validation")] == out


def test_validate_fails_when_check_could_not_run(dag, datadict_file):
    ti = FakeTI()
    with pytest.raises(AirflowFailException, match="ไม่สำเร็จ"):
        _call(dag, "validate", ti, _validate_fakes(datadict_file, error=ConnectionError("boom")), LOAD_RESULT)
    pushed = ti.xcoms[("validate", "validation")]
    assert pushed["status"] == "error" and "ConnectionError: boom" in pushed["message"]


def _notify(dag, xcoms):
    sent = []
    fakes = {
        "send_summary_email": lambda result, cfg, samples, validation=None: sent.append((result, validation)),
        "load_email_config_from_env": lambda: None,
    }
    _call(dag, "notify", FakeTI(xcoms), fakes)
    return sent


def test_notify_sends_load_and_validation(dag):
    v = {"status": "failed", "issues": [ERR]}
    sent = _notify(dag, {("load", "return_value"): LOAD_RESULT, ("validate", "validation"): v})
    assert sent == [(LOAD_RESULT, v)]  # ไม่ raise แม้มี error — validate แดงแทน


def test_notify_without_validation_result(dag):
    sent = _notify(dag, {("load", "return_value"): LOAD_RESULT})
    assert sent[0][1]["status"] == "error" and "validate" in sent[0][1]["message"]


def test_notify_skips_when_load_failed(dag):
    with pytest.raises(AirflowSkipException):
        _notify(dag, {})


def test_full_run_validate_red_notify_green(dag, datadict_file, tmp_path):
    """รัน DAG จริงด้วย dag.test() (mock DB/อีเมล): validate แดง, notify ได้ผลผ่าน XCom และส่งอีเมลฉบับเดียว"""
    df = pd.DataFrame({"studentcode": ["6000001"]})
    sent = []
    fakes = {
        "BaseHook": SimpleNamespace(get_connection=lambda conn_id: None),
        "DATA_DIR": tmp_path,
        "extract_staging_student": lambda conn: df,
        "get_staging_student_enrollment_conn_id": lambda: "x",
        "extract_enrollment_data": lambda conn: pd.DataFrame(),
        "transform_staging_student": lambda d, audit_writer=None, df_enrollment=None: (d, {}),
        "get_job_config_staging": lambda: SimpleNamespace(
            target_schema="dbo", target_table="T", key_col="studentcode", batch_size=1000),
        "upload_temp_table": lambda *a, **k: None,
        "ensure_target_table": lambda *a, **k: None,
        "ensure_target_columns": lambda *a, **k: None,
        "merge_all_in_batches": lambda **k: (1, 0, []),
        "drop_temp_table": lambda *a, **k: None,
        "build_engine_from_airflow_conn": lambda conn: mock.MagicMock(),
        "load_email_config_from_env": lambda: None,
        "send_summary_email": lambda result, cfg, samples, validation=None: sent.append(validation),
        **{k: v for k, v in _validate_fakes(datadict_file, [ERR, WARN]).items() if k != "build_engine_from_airflow_conn"},
    }
    # ใช้วิธีเดียวกับ `airflow dags test`: บันทึก DAG ลง metastore ก่อนรัน
    from airflow.utils.cli import get_bagged_dag

    real = get_bagged_dag(None, "staging_student_pipeline", dagfile_path=str(ROOT / "dags" / "staging_student_dag.py"))
    with mock.patch.dict(real.get_task("load").python_callable.__globals__, fakes):
        run = real.test()

    states = {ti.task_id: ti.state for ti in run.get_task_instances()}
    assert states["load"] == "success"
    assert states["validate"] == "failed"
    assert states["notify"] == "success"
    assert len(sent) == 1 and sent[0]["status"] == "failed"
    print("DAG run state:", run.state)
