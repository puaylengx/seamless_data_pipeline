"""ตรวจข้อมูลใน view เทียบกับไฟล์ Data Dictionary (sheet "DataDic")."""
from __future__ import annotations

import re
from pathlib import Path

import pandas as pd
from sqlalchemy import text

DATE_EXAMPLE = re.compile(r"^\d{4}([/-])\d{2}\1\d{2}$")


def load_datadict(path: str | Path) -> list[dict]:
    # แถวที่ 2 ของ sheet เป็นหัวตารางภาษาไทย จึงข้าม
    df = pd.read_excel(path, sheet_name="DataDic", skiprows=[1], dtype=object)
    spec = []
    for r in df.dropna(subset=["Name"]).to_dict("records"):
        desc = str(r.get("Description") or "")
        example = r.get("Example")
        spec.append({
            "name": str(r["Name"]).strip(),
            "dtype": str(r["DataType"]).strip().upper(),
            "required": str(r.get("Required") or "").strip().lower() == "yes",
            # รายการค่าที่อนุญาต = บรรทัดในคำอธิบายที่ขึ้นต้นด้วย "- "
            "allowed": [l[2:].strip() for l in desc.splitlines() if l.startswith("- ")],
            "date_format": isinstance(example, str) and bool(DATE_EXAMPLE.match(example.strip())),
            "example": example,
        })
    return spec


def _q(name: str) -> str:
    return "[" + name.replace("]", "]]") + "]"


def _s(value: str) -> str:
    return "N'" + value.replace("'", "''") + "'"


def build_rules(spec: list[dict]) -> list[tuple[str, str, str]]:
    """คืน (column, rule, เงื่อนไข SQL ของแถวที่ผิด)"""
    rules = []
    for f in spec:
        col = _q(f["name"])
        s = f"CAST({col} AS nvarchar(max))"
        dtype = f["dtype"]
        if f["required"]:
            rules.append((f["name"], "required", f"NULLIF(LTRIM(RTRIM({s})), '') IS NULL"))
        if m := re.match(r"VARCHAR\((\d+)\)", dtype):
            rules.append((f["name"], f"max_length_{m[1]}", f"LEN({s}) > {m[1]}"))
        elif dtype == "INT":
            rules.append((f["name"], "int", f"{col} IS NOT NULL AND TRY_CAST({s} AS int) IS NULL"))
        elif dtype == "FLOAT":
            rules.append((f["name"], "float", f"{col} IS NOT NULL AND TRY_CAST({s} AS float) IS NULL"))
        elif dtype == "DATETIME":
            rules.append((f["name"], "datetime", f"{col} IS NOT NULL AND TRY_CAST({s} AS datetime2) IS NULL"))
        if f["allowed"]:
            values = ", ".join(_s(v) for v in f["allowed"])
            rules.append((f["name"], "allowed_values", f"{col} NOT IN ({values})"))
        if f["date_format"]:
            sep = f["example"].strip()[4]
            pattern = f"[0-9][0-9][0-9][0-9]{sep}[0-9][0-9]{sep}[0-9][0-9]"
            rules.append((f["name"], f"format_yyyy{sep}MM{sep}dd", f"{s} NOT LIKE '{pattern}'"))
    return rules


def validate_against_datadict(engine, schema: str, view: str, spec: list[dict]) -> list[dict]:
    """คืนรายการที่ไม่ตรง datadict: [{column, rule, bad_rows}] (ว่าง = ผ่าน)"""
    with engine.connect() as conn:
        cols = {
            r[0].lower()
            for r in conn.execute(
                text("SELECT COLUMN_NAME FROM INFORMATION_SCHEMA.COLUMNS WHERE TABLE_SCHEMA=:s AND TABLE_NAME=:t"),
                {"s": schema, "t": view},
            )
        }
        if not cols:
            raise ValueError(f"ไม่พบ {schema}.{view}")

        issues = [
            {"column": f["name"], "rule": "missing_column", "bad_rows": None}
            for f in spec if f["name"].lower() not in cols
        ]
        rules = [r for r in build_rules(spec) if r[0].lower() in cols]
        if rules:
            sums = ",\n".join(f"SUM(CASE WHEN {cond} THEN 1 ELSE 0 END)" for _, _, cond in rules)
            counts = conn.execute(text(f"SELECT {sums}\nFROM {_q(schema)}.{_q(view)}")).fetchone()
            issues += [
                {"column": c, "rule": rule, "bad_rows": int(n or 0)}
                for (c, rule, _), n in zip(rules, counts) if n
            ]
    return issues
