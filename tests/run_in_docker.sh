#!/usr/bin/env bash
# รัน test ครบทุกชุดก่อนขึ้นจริง: SQL Server 2022 + Airflow image เดียวกับ docker-compose.yaml
# ทุกอย่างอยู่ใน container ชั่วคราว ลบทิ้งเมื่อจบ ไม่แตะ DB จริง
set -euo pipefail
cd "$(dirname "$0")/.."

NET=datadict-test-net
DB=datadict-test-mssql
# สุ่มรหัสผ่านใหม่ทุกครั้ง (ใช้กับ SQL Server ชั่วคราวเท่านั้น); ขึ้นต้น Aa1! ให้ผ่านกฎความซับซ้อนของ SQL Server
PW="Aa1!$(openssl rand -hex 16)"
AIRFLOW_IMAGE="${AIRFLOW_IMAGE_NAME:-apache/airflow:3.1.8}"

cleanup() {
  docker rm -f "$DB" >/dev/null 2>&1 || true
  docker network rm "$NET" >/dev/null 2>&1 || true
}
trap cleanup EXIT
cleanup

docker network create "$NET" >/dev/null
docker run -d --name "$DB" --network "$NET" --platform linux/amd64 \
  -e ACCEPT_EULA=Y -e MSSQL_SA_PASSWORD="$PW" \
  mcr.microsoft.com/mssql/server:2022-latest >/dev/null

echo "⏳ รอ SQL Server พร้อม..."
for _ in $(seq 1 90); do
  if docker exec "$DB" /opt/mssql-tools18/bin/sqlcmd -C -S localhost -U sa -P "$PW" -Q "SELECT 1" >/dev/null 2>&1; then
    break
  fi
  sleep 2
done

docker run --rm --network "$NET" \
  -v "$PWD":/opt/airflow/repo:ro -w /opt/airflow/repo \
  -e MSSQL_TEST_HOST="$DB" -e MSSQL_TEST_PASSWORD="$PW" \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  -e AIRFLOW__CORE__DAGS_FOLDER=/opt/airflow/repo/dags \
  -e AIRFLOW_VAR_STUDENT_INFO_DATA_DIR=/tmp/student_information \
  -e PYTHONDONTWRITEBYTECODE=1 \
  --entrypoint bash "$AIRFLOW_IMAGE" -c '
    pip install -q pytest "apache-airflow-providers-microsoft-mssql>=4.4.0" "openpyxl>=3.1.0" \
    && airflow db migrate >/dev/null \
    && python -m pytest tests -v -p no:cacheprovider "$@"
  ' _ "$@"
