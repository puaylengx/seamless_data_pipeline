"""
รัน test:
- unit (ไม่ต้องมี DB/Airflow):   uv sync && uv run pytest
- ครบทุกชุด (SQL Server + Airflow จริงใน Docker):   tests/run_in_docker.sh
"""
from __future__ import annotations

import sys
from pathlib import Path

import openpyxl
import pytest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "dags"))

# (Name, DataType, Description, Required, Example) — โครงเดียวกับ sheet "DataDic" ของไฟล์จริง
FIELDS = [
    ("studentCode", "VARCHAR(10)", "รหัสนักศึกษา", "Yes", 4480001),
    ("lastNameTh", "VARCHAR(255)", "นามสกุลไทย", "Yes", "เอกซ์"),
    ("lastNameEn", "VARCHAR(255)", "นามสกุลอังกฤษ", "Yes", "X"),
    ("residentType", "VARCHAR(50)", "resident / non-resident", "No", "resident"),
    ("programCode", "VARCHAR(20)", "รหัสหลักสูตร", "Yes", "ICBE-001-B"),
    ("programName", "VARCHAR(255)", "ชื่อหลักสูตร", "Yes", "Business Economics 2008"),
    ("studentStatusName", "VARCHAR(50)", "สถานภาพ\n- studying\n- graduated", "Yes", "graduated"),
    ("birthdate", "VARCHAR(20)", "วันเกิด", "Yes", "2531/01/23"),
    ("citizenId", "VARCHAR(13)", "เลขบัตร", "Yes", "3100900471234"),
    ("passportId", "VARCHAR(20)", "เลข Passport", "Conditional", "AA1234567"),
    ("admitYear", "INT", "ปีที่เข้า", "Yes", 2007),
    ("numberOfSiblings", "float", "จำนวนพี่น้อง", "No", 2),
    ("dateGraduation", "VARCHAR(50)", "วันที่จบ", "Conditional", "2550-08-02"),
    ("timestamp", "DATETIME", "เวลาที่บันทึก", "Yes", None),
]


# ฟิลด์ที่เป็นข้อมูลส่วนบุคคล (Personal = Yes) — ไม่แสดงค่าจริงในอีเมล
PERSONAL = {"lastNameTh", "lastNameEn", "birthdate", "citizenId", "passportId"}


def write_datadict(path: Path, fields=FIELDS) -> Path:
    wb = openpyxl.Workbook()
    wb.active.title = "Intro"
    ws = wb.create_sheet("DataDic")
    ws.append(["No", "Name", "DataType", "Description", "Required", "Example", "Personal", "หมายเหตุ"])
    ws.append(["ลำดับ", "ชื่อรายการ", "ชนิดข้อมูล(ขนาด)", "คำอธิบาย", "เป็นรายการที่ต้องมี", "ตัวอย่าง", "ข้อมูลส่วนบุคคล ?", None])
    for no, (name, dtype, desc, req, example) in enumerate(fields, 1):
        ws.append([no, name, dtype, desc, req, example, "Yes" if name in PERSONAL else "No", None])
    path.parent.mkdir(parents=True, exist_ok=True)
    wb.save(path)
    return path


@pytest.fixture
def datadict_file(tmp_path) -> Path:
    return write_datadict(tmp_path / "data_dict" / "DataDic_StagingStudent_25_11_2569.xlsx")
