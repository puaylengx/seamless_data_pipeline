#!/usr/bin/env python3
"""
ตรวจ view dbo.StagingStudent เทียบกับ Data Dictionary — ใช้โค้ดเดียวกับ task validate
"ไม่ใช้ Airflow" รันจากเครื่องได้เลย และอ่านอย่างเดียว (SELECT) ไม่เขียน DB

    uv sync                                 # ต้องมี ODBC Driver 18 for SQL Server ด้วย

    # 1) ตั้งค่าการเชื่อมต่อ OP_DB (ก๊อปค่าจาก Airflow UI > Admin > Connections > mssql_data_op)
    cp scripts/op_db.env.example scripts/op_db.env
    #    แล้วแก้ค่าในไฟล์ (ไฟล์นี้อยู่ใน .gitignore แล้ว)

    # 2) ตรวจกับ DB จริง (exit code 1 ถ้ามี error)
    uv run scripts/check_datadict.py

    # หรือแค่พิมพ์ SQL ไปรันเองใน SSMS (ไม่ต่อ DB)
    uv run scripts/check_datadict.py --sql-only > datadict_check.sql
"""
from __future__ import annotations

import argparse
import os
import sys
from pathlib import Path
from types import SimpleNamespace

REPO_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(REPO_ROOT / "dags"))

from src.dgsi.staging_student.extractors.staging_student_sql_server import build_engine_from_airflow_conn  # noqa: E402
from src.dgsi.staging_student.validators.datadict import (  # noqa: E402
    NOTES,
    build_rules,
    failure_samples,
    latest_datadict,
    load_datadict,
    rule_label,
    validate_against_datadict,
)

DEFAULT_DIR = REPO_ROOT / "dags" / "data" / "staging_student" / "data_dict"
DEFAULT_ENV = Path(__file__).resolve().parent / "op_db.env"


def load_env_file(path: Path) -> None:
    """อ่านไฟล์ KEY=VALUE ใส่เข้า os.environ (ไม่ทับค่าที่ตั้งไว้แล้ว)"""
    if not path.exists():
        return
    for line in path.read_text(encoding="utf-8").splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            os.environ.setdefault(k.strip(), v.strip().strip('"').strip("'"))


def build_sql(spec: list[dict], schema: str, view: str) -> str:
    vals = ",\n    ".join(
        f"(N'{c}', N'{rule_label(r)}', '{sev}', CASE WHEN {cond} THEN 1 ELSE 0 END)"
        for c, r, cond, sev in build_rules(spec) + [(c, r, cond, "info") for c, r, _, cond in NOTES]
    )
    names = ", ".join(f"(N'{f['name']}')" for f in spec)
    return f"""-- 1) คอลัมน์ที่ datadict มีแต่ view ไม่มี (ต้องได้ 0 แถว ก่อนรันข้อ 2)
SELECT d.name AS missing_column
FROM (VALUES {names}) d(name)
WHERE NOT EXISTS (SELECT 1 FROM INFORMATION_SCHEMA.COLUMNS c
                  WHERE c.TABLE_SCHEMA = '{schema}' AND c.TABLE_NAME = '{view}' AND c.COLUMN_NAME = d.name);

-- 2) แถวที่ผิดกฎ (ไม่มีแถว severity = error = ผ่าน; info = หมายเหตุกฎที่กำหนดเพิ่ม)
SELECT v.severity, v.col, v.rule_name, SUM(v.bad) AS bad_rows
FROM [{schema}].[{view}] s
CROSS APPLY (VALUES
    {vals}
) v(col, rule_name, severity, bad)
GROUP BY v.severity, v.col, v.rule_name
HAVING SUM(v.bad) > 0
ORDER BY v.severity, v.col, v.rule_name;
"""


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--datadict-dir", type=Path, default=DEFAULT_DIR, help="ใช้ไฟล์ .xlsx ล่าสุดในโฟลเดอร์นี้")
    p.add_argument("--env-file", type=Path, default=DEFAULT_ENV)
    p.add_argument("--schema", default="dbo")
    p.add_argument("--view", default="StagingStudent")
    p.add_argument("--sql-only", action="store_true", help="พิมพ์ SQL ไปรันเองใน SSMS ไม่ต่อ DB")
    p.add_argument("--limit", type=int, default=20, help="จำนวน studentCode ที่แสดงต่อกฎที่ไม่ผ่าน (default 20)")
    args = p.parse_args()

    path = latest_datadict(args.datadict_dir)
    spec = load_datadict(path)

    if args.sql_only:
        print(f"-- datadict: {path.name}\n" + build_sql(spec, args.schema, args.view))
        return 0

    load_env_file(args.env_file)
    missing = [k for k in ("OP_DB_HOST", "OP_DB_NAME", "OP_DB_USER", "OP_DB_PASSWORD") if not os.getenv(k)]
    if missing:
        raise SystemExit(f"ยังไม่ได้ตั้งค่า {', '.join(missing)} — ดูวิธีตั้งค่าด้านบนของไฟล์นี้")

    conn = SimpleNamespace(
        host=os.environ["OP_DB_HOST"], port=os.getenv("OP_DB_PORT"), schema=os.environ["OP_DB_NAME"],
        login=os.environ["OP_DB_USER"], password=os.environ["OP_DB_PASSWORD"],
        extra_dejson={"Connection Timeout": 30, **({"Driver": os.environ["OP_DB_ODBC_DRIVER"]} if os.getenv("OP_DB_ODBC_DRIVER") else {})},
    )
    engine = build_engine_from_airflow_conn(conn)
    issues = validate_against_datadict(engine, args.schema, args.view, spec)
    failure_samples(engine, args.schema, args.view, spec, issues, limit=args.limit)

    errors = [i for i in issues if i["severity"] == "error"]
    warns = [i for i in issues if i["severity"] == "warn"]
    print(f"📘 datadict: {path.name} ({len(spec)} ฟิลด์, {len(build_rules(spec))} กฎ)")
    print(f"🔎 {args.schema}.{args.view}: ❌ error {len(errors)} · ⚠️ warning {len(warns)}\n")
    order = {"error": 0, "warn": 1, "info": 2}
    for i in sorted(issues, key=lambda i: (order[i["severity"]], i["column"], i["rule"])):
        icon = {"error": "❌", "warn": "⚠️ ", "info": "ℹ️ "}[i["severity"]]
        n = "-" if i["bad_rows"] is None else f"{i['bad_rows']:,}"
        print(f"  {icon} {i['column']:<22} {rule_label(i['rule']):<40} {n:>8}")
        for x in i.get("samples", []):
            print(f"       studentCode {x['studentCode']:<12} ค่าที่พบ: {x['value']}")
    print("\n✅ ผ่าน" if not errors else "\n❌ ไม่ผ่าน — ต้องแก้ข้อมูลหรือเพิ่มข้อยกเว้นก่อนขึ้นจริง")
    return 1 if errors else 0


if __name__ == "__main__":
    sys.exit(main())
