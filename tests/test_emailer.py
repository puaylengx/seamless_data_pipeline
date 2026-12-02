from __future__ import annotations

import pytest

from src.helpers import emailer

RESULT = {
    "status": "success", "subject": "DGSI : Staging Student", "inserted": 3, "updated": 41,
    "duration_sec": 212.4, "rows_total": 25130, "batches_total": 26,
    "target_table": "dbo.StagingStudent_20261201", "run_date": "2026-12-05 15:00:41",
}
BASE = {"view": "dbo.StagingStudent", "file": "DataDic_StagingStudent_25_11_2569.xlsx", "fields": 48, "rules": 83}


def issue(col, rule, n, sev, label=None):
    return {"column": col, "rule": rule, "label": label or rule, "bad_rows": n, "severity": sev}


class Cfg:
    def is_ready(self):
        return True


@pytest.fixture
def sent(monkeypatch):
    out = []
    monkeypatch.setattr(emailer, "_send_html", lambda subject, body, cfg: out.append((subject, body)))
    return out


def test_failed_validation(sent):
    v = {**BASE, "status": "failed", "issues": [
        issue("lastNameTh", "required_non_resident", 102, "warn", "ต้องมีค่า · ยกเว้น: ต่างชาติ"),
        issue("citizenId", "required", 45, "error", "ต้องมีค่า"),
        issue("citizenId", "required_non_resident", 8113, "warn"),
    ]}
    emailer.send_summary_email(RESULT, Cfg(), [], validation=v)
    subject, body = sent[0]

    assert subject.endswith("· ❌ datadict ไม่ผ่าน 1 รายการ")
    assert "LOAD: SUCCESS" in body and "DATADICT: ไม่ผ่าน" in body
    assert "8,113" in body and "ต้องมีค่า · ยกเว้น: ต่างชาติ" in body
    # error ต้องอยู่บนสุดของตาราง
    assert body.index("❌ error") < body.index("⚠️ warning")


def test_ok_validation_with_warnings(sent):
    v = {**BASE, "status": "ok", "issues": [issue("lastNameEn", "required_non_resident", 102, "warn")]}
    emailer.send_summary_email(RESULT, Cfg(), [], validation=v)
    subject, body = sent[0]

    assert subject.endswith("· ✅ datadict ผ่าน")
    assert "DATADICT: ผ่าน" in body and "warning 1 รายการ" in body


def test_validation_could_not_run(sent):
    v = {"status": "error", "view": "dbo.StagingStudent", "message": "FileNotFoundError: ไม่พบไฟล์", "issues": []}
    emailer.send_summary_email(RESULT, Cfg(), [], validation=v)
    subject, body = sent[0]

    assert subject.endswith("· ⚪ datadict ตรวจไม่สำเร็จ")
    assert "ตรวจไม่สำเร็จ: FileNotFoundError: ไม่พบไฟล์" in body
    assert "INSERT" in body  # ผลการโหลดยังอยู่ครบ


def test_other_pipelines_unchanged(sent):
    """finance invoice / printer / student_information ไม่ส่ง validation"""
    emailer.send_summary_email(RESULT, Cfg(), [])
    subject, body = sent[0]

    assert subject == "📊 สรุป DGSI : Staging Student — 2026-12-05 15:00:41"
    assert "DATADICT" not in body and "LOAD:" not in body and "Data Dictionary" not in body


def test_notes_shown_separately_and_not_counted(sent):
    v = {**BASE, "status": "ok", "issues": [
        issue("citizenId", "passport_as_citizen_id", 44, "info", "สัญชาติไทยที่ไม่มีเลขบัตร ใช้เลข Passport แทน"),
    ]}
    emailer.send_summary_email(RESULT, Cfg(), [], validation=v)
    subject, body = sent[0]

    assert subject.endswith("· ✅ datadict ผ่าน")
    assert "ℹ️ หมายเหตุ: กฎที่กำหนดเพิ่ม" in body
    assert "citizenId — สัญชาติไทยที่ไม่มีเลขบัตร ใช้เลข Passport แทน: <strong>44</strong> แถว" in body
    assert "warning" not in body  # ไม่นับเป็น warning และไม่อยู่ในตาราง


def test_failure_details_listed(sent):
    err = issue("citizenId", "required", 45, "error", "ต้องมีค่า")
    err["samples"] = [{"studentCode": "6100001", "value": "(ว่าง)"}, {"studentCode": "6200001", "value": "(ว่าง)"}]
    warn = issue("lastNameEn", "required_non_resident", 102, "warn")
    warn["samples"] = [{"studentCode": "WARNONLY", "value": "x"}]  # warning ไม่แสดงรายละเอียด
    emailer.send_summary_email(RESULT, Cfg(), [], validation={**BASE, "status": "failed", "issues": [err, warn]})
    _, body = sent[0]

    assert "🔍 รายละเอียดที่ไม่ผ่าน" in body
    assert "6100001" in body and "6200001" in body and "WARNONLY" not in body
    assert "แสดง 2 จาก 45 รายการ" in body


def test_no_details_when_passed(sent):
    v = {**BASE, "status": "ok", "issues": [issue("lastNameEn", "required_non_resident", 102, "warn")]}
    emailer.send_summary_email(RESULT, Cfg(), [], validation=v)
    assert "รายละเอียดที่ไม่ผ่าน" not in sent[0][1]


def test_values_are_escaped(sent):
    v = {**BASE, "status": "failed", "issues": [issue("<b>x</b>", "required", 1, "error", "<script>")]}
    emailer.send_summary_email(RESULT, Cfg(), [], validation=v)
    _, body = sent[0]

    assert "<script>" not in body and "&lt;script&gt;" in body
