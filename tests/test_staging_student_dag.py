"""ต้องมี Airflow (รันใน image apache/airflow ผ่าน tests/run_in_docker.sh) — ข้ามถ้าไม่มี"""
from __future__ import annotations

from unittest import mock

import pytest

pytest.importorskip("airflow")

from airflow.exceptions import AirflowFailException  # noqa: E402

from conftest import ROOT  # noqa: E402

LOAD_RESULT = {"status": "success", "subject": "DGSI : Staging Student", "updated_samples": []}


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
    assert dag.get_task("validate_datadict").upstream_task_ids == {"load"}
    assert dag.get_task("notify").upstream_task_ids == {"load", "validate_datadict"}


def test_notify_does_not_send_second_failure_email(dag):
    """อีเมลสรุปบอกผลแล้ว: notify ต้องไม่มี failure callback แต่ task อื่นยังมี"""
    assert not dag.get_task("notify").on_failure_callback
    assert dag.get_task("load").on_failure_callback


def _run_notify(dag, validation):
    fn = dag.get_task("notify").python_callable
    sent = []
    fake = {
        "send_summary_email": lambda result, cfg, samples, validation=None: sent.append(validation),
        "load_email_config_from_env": lambda: None,
    }
    with mock.patch.dict(fn.__globals__, fake):
        try:
            fn(LOAD_RESULT, validation)
            return sent, None
        except AirflowFailException as e:
            return sent, e


def test_notify_fails_after_sending_when_errors(dag):
    v = {"status": "failed", "view": "dbo.StagingStudent", "issues": [{"severity": "error"}, {"severity": "warn"}]}
    sent, err = _run_notify(dag, v)

    assert sent == [v]  # ส่งอีเมลก่อน
    assert err and "1 รายการ" in str(err)  # แล้วค่อยทำให้แดง


def test_notify_passes_with_only_warnings(dag):
    sent, err = _run_notify(dag, {"status": "ok", "issues": [{"severity": "warn"}]})
    assert len(sent) == 1 and err is None


def test_notify_fails_when_check_could_not_run(dag):
    sent, err = _run_notify(dag, {"status": "error", "message": "boom", "issues": []})
    assert len(sent) == 1 and err and "boom" in str(err)


def _run_validate(dag, **fakes):
    fn = dag.get_task("validate_datadict").python_callable
    base = {
        "get_staging_student_datadict_dir": lambda: "/nowhere",
        "get_conn": lambda conn_id: None,
        "build_engine_from_airflow_conn": lambda conn: None,
        "write_audit_line": lambda payload: None,
    }
    with mock.patch.dict(fn.__globals__, {**base, **fakes}):
        return fn(LOAD_RESULT)


def test_validate_returns_error_instead_of_failing(dag):
    def missing(folder):
        raise FileNotFoundError("ไม่พบไฟล์ .xlsx ใน /nowhere")

    out = _run_validate(dag, latest_datadict=missing)
    assert out["status"] == "error" and "FileNotFoundError" in out["message"]


def test_validate_adds_labels_and_status(dag, datadict_file):
    issues = [
        {"column": "citizenId", "rule": "required", "bad_rows": 45, "severity": "error"},
        {"column": "lastNameEn", "rule": "required_non_resident", "bad_rows": 102, "severity": "warn"},
    ]
    out = _run_validate(
        dag,
        latest_datadict=lambda folder: datadict_file,
        validate_against_datadict=lambda engine, schema, view, spec: [dict(i) for i in issues],
    )

    assert out["status"] == "failed" and out["file"] == datadict_file.name
    assert out["fields"] == 13 and out["rules"] > 0
    assert [i["label"] for i in out["issues"]] == ["ต้องมีค่า", "ต้องมีค่า · ยกเว้น: ต่างชาติ"]
