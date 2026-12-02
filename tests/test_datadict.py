from __future__ import annotations

import os
import time
from pathlib import Path

import pytest

from conftest import ROOT, write_datadict
from src.dgsi.staging_student.validators.datadict import (
    EXCEPTIONS,
    build_rules,
    latest_datadict,
    load_datadict,
    describe_value,
    rule_label,
)


def test_load_datadict_reads_fields(datadict_file):
    spec = {f["name"]: f for f in load_datadict(datadict_file)}

    assert "ชื่อรายการ" not in spec  # ข้ามหัวตารางภาษาไทยแถวที่ 2
    assert len(spec) == 14
    assert spec["studentCode"]["required"] and not spec["residentType"]["required"]
    assert not spec["dateGraduation"]["required"]  # Conditional ไม่ใช่ Yes
    assert spec["studentStatusName"]["allowed"] == ["studying", "graduated"]
    assert spec["birthdate"]["date_format"] and spec["dateGraduation"]["date_format"]
    assert not spec["studentCode"]["date_format"]  # ตัวอย่างเป็นตัวเลข ไม่ใช่วันที่
    assert spec["citizenId"]["personal"] and not spec["studentStatusName"]["personal"]


@pytest.mark.parametrize(
    "value, length, personal, shown",
    [
        (None, None, False, "(ว่าง)"),
        ("  ", 0, True, "(ว่าง)"),
        ("deleted", 7, False, "deleted"),
        ("3100900471234", 13, True, "(ข้อมูลส่วนบุคคล · ยาว 13 ตัวอักษร)"),  # ไม่แสดงค่าจริง
        ("x" * 70, 70, False, "x" * 60 + "…"),
    ],
)
def test_describe_value(value, length, personal, shown):
    assert describe_value(value, length, personal) == shown


def _touch(path: Path, mtime: float) -> None:
    write_datadict(path)
    os.utime(path, (mtime, mtime))


def test_latest_datadict_prefers_date_in_name(tmp_path):
    now = time.time()
    _touch(tmp_path / "DataDic_StagingStudent_25_11_2569.xlsx", now)  # เก่าแต่เพิ่งคัดลอก
    _touch(tmp_path / "DataDic_StagingStudent_3_1_2570.xlsx", now - 86400)
    (tmp_path / "~$DataDic_StagingStudent_9_9_2570.xlsx").write_bytes(b"")  # ไฟล์ lock ของ Excel
    (tmp_path / "notes.txt").write_text("x")

    assert latest_datadict(tmp_path).name == "DataDic_StagingStudent_3_1_2570.xlsx"


def test_latest_datadict_falls_back_to_mtime(tmp_path):
    now = time.time()
    _touch(tmp_path / "old.xlsx", now - 86400)
    _touch(tmp_path / "new.xlsx", now)

    assert latest_datadict(tmp_path).name == "new.xlsx"


def test_latest_datadict_empty_folder(tmp_path):
    with pytest.raises(FileNotFoundError):
        latest_datadict(tmp_path)


@pytest.mark.parametrize(
    "rule, label",
    [
        ("required", "ต้องมีค่า"),
        ("required_non_resident", "ต้องมีค่า · ยกเว้น: ต่างชาติ"),
        ("required_cohort_50_56", "ต้องมีค่า · ยกเว้น: รุ่น 50–56"),
        ("max_length_10", "ยาวเกิน 10 ตัวอักษร"),
        ("format_yyyy/MM/dd", "รูปแบบไม่ใช่ yyyy/MM/dd"),
        ("missing_column", "ไม่มีคอลัมน์ใน view"),
        ("passport_as_citizen_id", "สัญชาติไทยที่ไม่มีเลขบัตร ใช้เลข Passport แทน"),
    ],
)
def test_rule_label(rule, label):
    assert rule_label(rule) == label


def test_every_rule_has_thai_label(datadict_file):
    for _, rule, _, _ in build_rules(load_datadict(datadict_file)):
        assert rule_label(rule) != rule, rule


REAL_DIR = ROOT / "dags" / "data" / "staging_student" / "data_dict"


@pytest.mark.skipif(not any(REAL_DIR.glob("*.xlsx")), reason="ไม่มีไฟล์ datadict จริงในเครื่อง")
def test_real_datadict_still_matches_exceptions():
    """ถ้า datadict ฉบับใหม่เปลี่ยนชื่อฟิลด์ ข้อยกเว้นจะใช้ไม่ได้โดยไม่มีใครรู้ — test นี้จับได้"""
    spec = load_datadict(latest_datadict(REAL_DIR))
    names = {f["name"] for f in spec}
    rules = {(c, r) for c, r, _, _ in build_rules(spec)}

    for col, rule in EXCEPTIONS:
        assert col in names, f"datadict ไม่มีฟิลด์ {col} แล้ว"
        assert (col, rule) in rules, f"{col} ไม่มีกฎ {rule} แล้ว"
    for col in ("residentType", "studentCode", "programName"):  # คอลัมน์ที่ข้อยกเว้นอ้างถึง
        assert col in names
