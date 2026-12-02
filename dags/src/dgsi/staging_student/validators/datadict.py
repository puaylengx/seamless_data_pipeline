"""ตรวจข้อมูลใน view เทียบกับไฟล์ Data Dictionary (sheet "DataDic")."""
from __future__ import annotations

import re
from datetime import date
from pathlib import Path

import pandas as pd
from sqlalchemy import text

DATE_EXAMPLE = re.compile(r"^\d{4}([/-])\d{2}\1\d{2}$")
# วันที่ท้ายชื่อไฟล์ DD_MM_YYYY(พ.ศ.) เช่น DataDic_StagingStudent_25_11_2569.xlsx
FILE_DATE = re.compile(r"_(\d{1,2})_(\d{1,2})_(\d{4})$")

# ข้อยกเว้นที่ตกลงแล้ว: (column, rule) -> [(ชื่อ, เงื่อนไข SQL ของแถวที่ยกเว้น, "warn" = แจ้งแต่ไม่ fail | "skip" = ไม่นับ)]
EXCEPTIONS: dict[tuple[str, str], list[tuple[str, str, str]]] = {
    # ต่างชาติที่มีชื่ออย่างเดียว
    ("lastNameTh", "required"): [("non_resident", "[residentType] = 'non-resident'", "warn")],
    ("lastNameEn", "required"): [("non_resident", "[residentType] = 'non-resident'", "warn")],
    # datadict: นักศึกษาแลกเปลี่ยนขาเข้า (programName = Inbound) ไม่มี programCode
    ("programCode", "required"): [
        ("inbound", "[programName] = 'Inbound'", "skip"),
        # รุ่น 50-56 ที่ยังอยู่ในหลักสูตรเก่า (Deprecated) ไม่มีรหัสหลักสูตร
        ("cohort_50_56", "LEFT([studentCode], 2) BETWEEN '50' AND '56'", "warn"),
    ],
    ("citizenId", "required"): [
        # คนไทยรุ่น 50-56 ระบบเก่าไม่ได้เก็บเลขบัตร; รุ่นหลังจากนี้ต้องมี
        ("thai_50_56", "[residentType] = 'resident' AND LEFT([studentCode], 2) BETWEEN '50' AND '56'", "skip"),
        # ต่างชาติยังไม่มี G-Code ในระบบต้นทาง
        ("non_resident", "[residentType] = 'non-resident'", "warn"),
    ],
}

# ชื่อภาษาไทยสำหรับอีเมล
EXCEPTION_LABELS = {"non_resident": "ต่างชาติ", "cohort_50_56": "รุ่น 50–56", "thai_50_56": "คนไทยรุ่น 50–56", "inbound": "Inbound"}
RULE_LABELS = {
    "missing_column": "ไม่มีคอลัมน์ใน view",
    "required": "ต้องมีค่า",
    "int": "ไม่ใช่จำนวนเต็ม",
    "float": "ไม่ใช่ตัวเลข",
    "datetime": "ไม่ใช่วันเวลา",
    "allowed_values": "ค่าไม่อยู่ในรายการของ datadict",
    "passport_as_citizen_id": "สัญชาติไทยที่ไม่มีเลขบัตร ใช้เลข Passport แทน",
}

# กฎที่กำหนดเพิ่มเอง (ไม่ใช่ข้อผิดพลาด) — นับจำนวนแถวไว้แจ้งในอีเมลเป็นหมายเหตุ (severity "info")
# (column, rule, คอลัมน์ที่ต้องมีใน view, เงื่อนไข SQL)
NOTES: list[tuple[str, str, tuple[str, ...], str]] = [
    # query ต้นทางใส่เลข Passport ใน citizenId ให้สัญชาติไทยที่ไม่มีเลขบัตร
    ("citizenId", "passport_as_citizen_id", ("citizenId", "passportId", "residentType"),
     "[residentType] = 'resident' AND NULLIF(LTRIM(RTRIM([passportId])), '') IS NOT NULL AND [citizenId] = [passportId]"),
]


def rule_label(rule: str) -> str:
    if rule in RULE_LABELS:
        return RULE_LABELS[rule]
    if rule.startswith("max_length_"):
        return f"ยาวเกิน {rule.rsplit('_', 1)[1]} ตัวอักษร"
    if rule.startswith("format_"):
        return f"รูปแบบไม่ใช่ {rule[len('format_'):]}"
    base, _, exc = rule.partition("_")
    if base in RULE_LABELS and exc:
        return f"{RULE_LABELS[base]} · ยกเว้น: {EXCEPTION_LABELS.get(exc, exc)}"
    return rule


def _file_date(p: Path) -> date:
    m = FILE_DATE.search(p.stem)
    if m:
        d, mth, y = map(int, m.groups())
        return date(y - 543 if y > 2400 else y, mth, d)
    return date.fromtimestamp(p.stat().st_mtime)


def latest_datadict(folder: str | Path) -> Path:
    """ไฟล์ .xlsx ล่าสุดในโฟลเดอร์: ดูวันที่ท้ายชื่อไฟล์ ถ้าไม่มีใช้วันที่แก้ไขไฟล์"""
    files = [p for p in Path(folder).glob("*.xlsx") if not p.name.startswith("~$")]
    if not files:
        raise FileNotFoundError(f"ไม่พบไฟล์ .xlsx ใน {folder}")
    return max(files, key=lambda p: (_file_date(p), p.stat().st_mtime))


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
            # Personal = Yes / Yes (Sensitive): ไม่แสดงค่าจริงในอีเมล
            "personal": str(r.get("Personal") or "").strip().lower().startswith("yes"),
        })
    return spec


def _q(name: str) -> str:
    return "[" + name.replace("]", "]]") + "]"


def _s(value: str) -> str:
    return "N'" + value.replace("'", "''") + "'"


def build_rules(spec: list[dict]) -> list[tuple[str, str, str, str]]:
    """คืน (column, rule, เงื่อนไข SQL ของแถวที่ผิด, severity "error" | "warn")"""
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
    return _apply_exceptions(rules)


def _apply_exceptions(rules: list[tuple[str, str, str]]) -> list[tuple[str, str, str, str]]:
    out = []
    for col, rule, cond in rules:
        excs = EXCEPTIONS.get((col, rule), [])
        if not excs:
            out.append((col, rule, cond, "error"))
            continue
        any_exc = " OR ".join(f"({where})" for _, where, _ in excs)
        # CASE แทน NOT(...) เพื่อให้แถวที่เงื่อนไขเป็น NULL ยังถูกนับว่าไม่ได้รับยกเว้น
        out.append((col, rule, f"({cond}) AND CASE WHEN {any_exc} THEN 1 ELSE 0 END = 0", "error"))
        # แถวที่เข้าข้อยกเว้น skip ไม่ถูกนับเป็น warning ด้วย
        skips = " OR ".join(f"({where})" for _, where, action in excs if action == "skip")
        not_skipped = f" AND CASE WHEN {skips} THEN 1 ELSE 0 END = 0" if skips else ""
        for name, where, action in excs:
            if action == "warn":
                out.append((col, f"{rule}_{name}", f"({cond}) AND {where}{not_skipped}", "warn"))
    return out


def validate_against_datadict(engine, schema: str, view: str, spec: list[dict]) -> list[dict]:
    """คืนรายการที่ไม่ตรง datadict: [{column, rule, bad_rows, severity: error | warn | info}] (ไม่มี error = ผ่าน)"""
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
            {"column": f["name"], "rule": "missing_column", "bad_rows": None, "severity": "error"}
            for f in spec if f["name"].lower() not in cols
        ]
        rules = [r for r in build_rules(spec) if r[0].lower() in cols]
        rules += [(c, r, cond, "info") for c, r, need, cond in NOTES if all(n.lower() in cols for n in need)]
        if rules:
            sums = ",\n".join(f"SUM(CASE WHEN {cond} THEN 1 ELSE 0 END)" for _, _, cond, _ in rules)
            counts = conn.execute(text(f"SELECT {sums}\nFROM {_q(schema)}.{_q(view)}")).fetchone()
            issues += [
                {"column": c, "rule": rule, "bad_rows": int(n or 0), "severity": sev}
                for (c, rule, _, sev), n in zip(rules, counts) if n
            ]
    return issues


def describe_value(value, length, personal: bool) -> str:
    """ค่าที่พบ สำหรับแสดงในอีเมล — ข้อมูลส่วนบุคคลไม่แสดงค่าจริง"""
    if value is None or str(value).strip() == "":
        return "(ว่าง)"
    if personal:
        return f"(ข้อมูลส่วนบุคคล · ยาว {length} ตัวอักษร)"
    v = str(value)
    return v if len(v) <= 60 else v[:60] + "…"


def failure_samples(
    engine, schema: str, view: str, spec: list[dict], issues: list[dict], key: str = "studentCode", limit: int = 20
) -> None:
    """ใส่ issue["samples"] = [{key, value}] ให้ทุก error (สูงสุด limit แถวต่อกฎ เรียงตาม key)"""
    conds = {(c, r): cond for c, r, cond, sev in build_rules(spec) if sev == "error"}
    personal = {f["name"]: f.get("personal", False) for f in spec}
    with engine.connect() as conn:
        for i in issues:
            cond = conds.get((i["column"], i["rule"]))
            if i["severity"] != "error" or cond is None:
                continue
            col = _q(i["column"])
            rows = conn.execute(text(
                f"SELECT TOP ({int(limit)}) CAST({_q(key)} AS nvarchar(50)), CAST({col} AS nvarchar(200)), "
                f"LEN(CAST({col} AS nvarchar(max))) FROM {_q(schema)}.{_q(view)} WHERE {cond} ORDER BY {_q(key)}"
            )).fetchall()
            i["samples"] = [
                {key: code, "value": describe_value(value, length, personal.get(i["column"], False))}
                for code, value, length in rows
            ]
