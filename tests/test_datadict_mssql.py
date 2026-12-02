"""
รัน SQL ที่ validator สร้างบน SQL Server จริง (ข้ามถ้าไม่ได้ตั้ง MSSQL_TEST_HOST)
ใช้ build_engine_from_airflow_conn ตัวเดียวกับ pipeline
"""
from __future__ import annotations

import os
from types import SimpleNamespace

import pytest
from sqlalchemy import text

from src.dgsi.staging_student.validators.datadict import failure_samples, load_datadict, validate_against_datadict

pytestmark = pytest.mark.skipif(not os.getenv("MSSQL_TEST_HOST"), reason="ไม่ได้ตั้ง MSSQL_TEST_HOST")

COLUMNS = [
    "studentCode", "lastNameTh", "lastNameEn", "residentType", "programCode", "programName",
    "studentStatusName", "birthdate", "citizenId", "passportId", "admitYear", "numberOfSiblings", "dateGraduation", "timestamp",
]
VALID = {
    "studentCode": "6000001", "lastNameTh": "ใจดี", "lastNameEn": "Jaidee", "residentType": "resident",
    "programCode": "ICBE-001-B", "programName": "Business Economics 2008", "studentStatusName": "studying",
    "birthdate": "2545/03/21", "citizenId": "3100900471234", "passportId": None, "admitYear": "2019", "numberOfSiblings": "2",
    "dateGraduation": None, "timestamp": "2026-12-02 10:00:00",
}
ROWS = [
    {},                                                                       # ผ่านทุกข้อ
    {"studentCode": "5100001", "programCode": None, "programName": "Inbound"},  # skip (ห้ามเป็น warning)
    {"studentCode": "5200001", "programCode": None, "programName": "Science Majors"},  # warn รุ่น 50-56
    {"studentCode": "6000002", "programCode": "  "},                          # error: ช่องว่างล้วน
    {"residentType": "non-resident", "lastNameTh": None, "lastNameEn": "", "citizenId": None},  # warn x3
    {"studentCode": "5300001", "citizenId": None},                            # skip: คนไทยรุ่น 50-56
    {"studentCode": "6100001", "citizenId": None},                            # error: คนไทยรุ่นใหม่
    {"studentCode": "6200001", "residentType": None, "citizenId": None},      # error: residentType เป็น NULL
    {"studentStatusName": "deleted"},                                         # error: ไม่อยู่ในรายการ
    {"birthdate": "2025-01-01"},                                              # error: รูปแบบผิด
    {"admitYear": "abc", "numberOfSiblings": "x", "timestamp": "not-a-date"},  # error: ชนิดข้อมูล
    {"studentCode": "12345678901"},                                           # error: ยาวเกิน 10
    {"dateGraduation": "2025-08-02"},                                         # ผ่าน (รูปแบบถูก)
    {"lastNameTh": "สมชาย", "lastNameEn": "Somchai", "studentCode": "5400001"},  # ผ่าน
    {"citizenId": "AA1234567", "passportId": "AA1234567"},                     # info: คนไทยใช้ Passport แทน
    {"residentType": "non-resident", "citizenId": "BB7654321", "passportId": "BB7654321"},  # ไม่นับ: ไม่ใช่คนไทย
]
EXPECTED = {
    ("missing_column", "programRegistName", "error"): None,
    ("required", "programCode", "error"): 1,
    ("required_cohort_50_56", "programCode", "warn"): 1,
    ("required_non_resident", "lastNameTh", "warn"): 1,
    ("required_non_resident", "lastNameEn", "warn"): 1,
    ("required_non_resident", "citizenId", "warn"): 1,
    ("required", "citizenId", "error"): 2,
    ("allowed_values", "studentStatusName", "error"): 1,
    ("format_yyyy/MM/dd", "birthdate", "error"): 1,
    ("int", "admitYear", "error"): 1,
    ("float", "numberOfSiblings", "error"): 1,
    ("datetime", "timestamp", "error"): 1,
    ("max_length_10", "studentCode", "error"): 1,
    ("passport_as_citizen_id", "citizenId", "info"): 1,
}


@pytest.fixture(scope="module")
def engine():
    from src.dgsi.staging_student.extractors.staging_student_sql_server import build_engine_from_airflow_conn

    def conn(db):
        return SimpleNamespace(
            host=os.environ["MSSQL_TEST_HOST"], port=int(os.getenv("MSSQL_TEST_PORT", "1433")),
            login=os.getenv("MSSQL_TEST_USER", "sa"), password=os.environ["MSSQL_TEST_PASSWORD"],
            schema=db, extra_dejson={"Connection Timeout": 30},
        )

    master = build_engine_from_airflow_conn(conn("master"))
    with master.connect().execution_options(isolation_level="AUTOCOMMIT") as c:
        c.execute(text("IF DB_ID('datadict_test') IS NULL CREATE DATABASE datadict_test"))
    eng = build_engine_from_airflow_conn(conn("datadict_test"))

    cols = ", ".join(f"[{c}] NVARCHAR(MAX) NULL" for c in COLUMNS)  # loader สร้างคอลัมน์เป็น NVARCHAR
    with eng.begin() as c:
        c.execute(text("DROP VIEW IF EXISTS dbo.StagingStudent; DROP TABLE IF EXISTS dbo.StagingStudent_test;"))
        c.execute(text(f"CREATE TABLE dbo.StagingStudent_test ({cols})"))
        c.execute(text("CREATE VIEW dbo.StagingStudent AS SELECT * FROM dbo.StagingStudent_test"))
        params = ", ".join(f":{c}" for c in COLUMNS)
        c.execute(
            text(f"INSERT INTO dbo.StagingStudent_test ({', '.join(f'[{x}]' for x in COLUMNS)}) VALUES ({params})"),
            [{**VALID, **r} for r in ROWS],
        )
    yield eng
    eng.dispose()
    master.dispose()


def test_validate_counts_on_sql_server(engine, tmp_path):
    from conftest import FIELDS, write_datadict

    # เพิ่ม programRegistName ใน datadict แต่ไม่มีใน view → ต้องได้ missing_column
    path = write_datadict(tmp_path / "dd.xlsx", FIELDS + [("programRegistName", "VARCHAR(150)", "-", "No", None)])
    issues = validate_against_datadict(engine, "dbo", "StagingStudent", load_datadict(path))

    got = {(i["rule"], i["column"], i["severity"]): i["bad_rows"] for i in issues}
    assert got == EXPECTED


def test_failure_samples_show_student_codes(engine, datadict_file):
    spec = load_datadict(datadict_file)
    issues = validate_against_datadict(engine, "dbo", "StagingStudent", spec)
    failure_samples(engine, "dbo", "StagingStudent", spec, issues, limit=1)
    got = {(i["column"], i["rule"]): i.get("samples") for i in issues}

    # error เท่านั้นที่มีตัวอย่าง เรียงตาม studentCode และจำกัดตาม limit
    assert got[("citizenId", "required")] == [{"studentCode": "6100001", "value": "(ว่าง)"}]
    assert got[("studentStatusName", "allowed_values")] == [{"studentCode": "6000001", "value": "deleted"}]
    # birthdate เป็นข้อมูลส่วนบุคคล: ไม่แสดงค่าจริง
    assert got[("birthdate", "format_yyyy/MM/dd")] == [
        {"studentCode": "6000001", "value": "(ข้อมูลส่วนบุคคล · ยาว 10 ตัวอักษร)"}
    ]
    assert got[("programCode", "required_cohort_50_56")] is None  # warning ไม่ต้องมีตัวอย่าง


def test_missing_view_raises(engine, datadict_file):
    with pytest.raises(ValueError, match="ไม่พบ"):
        validate_against_datadict(engine, "dbo", "NoSuchView", load_datadict(datadict_file))
