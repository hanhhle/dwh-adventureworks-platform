# AdventureWorks End-to-End DWH & BI Platform

Kiến trúc phân tán 4 máy qua **Tailscale VPN** theo mô hình **End-to-End Incremental ELT + SCD Type 2 + Data Quality Gate 3 cấp**:

```text
[Host 1: Hoàng Anh] source-db (AdventureWorks 3NF + Simulator) :15435  + telegram-api (FastAPI) :8000
        │
        ▼ (Extract 16 bảng qua dlt incremental merge, user el_reader)
[Host 3: Giang]     Airflow 3 + dbt Core + airflow-db (metadata nội bộ) :8080
        │        ▲ (Git PR / CI GitHub Actions / git-sync từ nhánh main)
        ▼ (Load raw_aw -> staging -> intermediate -> snapshots (SCD2) -> marts Star Schema + Analytics Marts)
[Host 2: Lan]       warehouse-db (PostgreSQL 17, 6 schemas, 3 least-privilege roles) :15436
        │
        ▼ (Chỉ đọc schema marts, user analyst)
[Host 4: Thúy]      Metabase BI + metabase-db (metadata nội bộ) :3000
```

## Phân công & Địa chỉ Tailscale

| Thành viên | Tailscale IPv4 | Dịch vụ host | Port mở | File compose |
|---|---|---|---|---|
| **Hoàng Anh** (Lead / DE Platform) | `100.121.246.29` | `source-db` + `telegram-api` (FastAPI) | `15435`, `8000` | `docker-compose.yml` |
| **Lan** (DE #1 - Storage & EL) | `100.89.19.62` | `warehouse-db` | `15436` | `docker/warehouse-db/docker-compose.yml` |
| **Giang** (DE #2 - Airflow & dbt) | `100.102.81.32` | `airflow` + `airflow-db` + `dbt` | `8080` | `airflow/docker-compose.yml` |
| **Thúy** (DA / BI) | `100.116.156.31` | `metabase` + `metabase-db` | `3000` | `docker/metabase/docker-compose.yml` |

> **Quy tắc bắt buộc:**
> - **Bật Tailscale (`Connected`) TRƯỚC khi chạy `docker compose up -d`** (vì compose bind trực tiếp lên IP Tailscale `100.x.x.x`).
> - Luôn kết nối giữa các máy bằng **IPv4 `100.x.x.x`**, không dùng hostname ngắn kiểu `source-db`.
> - **KHÔNG** commit file `.env` hoặc dữ liệu thô (`docker/source-db/adventureworks/data/` — 84MB, chia sẻ qua Google Drive).

---

## Kiến trúc Dữ liệu & Các lớp Kho dữ liệu (`warehouse-db`)

6 schema được tách biệt theo nguyên tắc **Least-Privilege (3 roles)**:

| Schema | Role sở hữu | Vai trò |
|---|---|---|
| `raw_aw` | `loader` | 16 bảng AdventureWorks 3NF nạp incremental `merge` theo `modifieddate` bằng `dlt` |
| `ops` | `loader` | Bảng `ops.pipeline_runs` lưu granular task-level audit log & lịch sử cảnh báo |
| `staging` | `transformer` | 16 view chuẩn hóa kiểu dữ liệu, đổi tên snake_case (`stg_aw__*`) |
| `intermediate` | `transformer` | 3 view làm giàu (`int_sales_order_lines` gộp giá vốn lịch sử + phân bổ thuế/ship + giao hàng đúng hạn; `int_products_enriched`; `int_geography_enriched`) |
| `snapshots` | `transformer` | SCD Type 2 `snap_products` lưu lịch sử thay đổi giá `listprice` & thuộc tính sản phẩm |
| `marts` | `transformer` (đọc: `analyst`) | **13 bảng chuẩn phân tích** (đánh B-Tree Index tối ưu OLAP, không ép physical FK cứng):<br>• **2 Core Facts:** `fact_sales_order_lines` (incremental `merge` Postgres 17), `fact_sales_quota`<br>• **8 Dimensions:** `dim_dates` (kèm Fiscal Calendar FY tháng 7), `dim_product` (SCD Type 2), `dim_customer`, `dim_salesperson`, `dim_territory`, `dim_geography`, `dim_promotion`, `dim_channel` (Junk Dim đầy đủ 12 tổ hợp + Unknown `-1`)<br>• **3 Analytics Marts:** `mart_quota_attainment` (BQ2 chống fan-out & Quadrant), `mart_customer_rfm` (phân khúc RFM B2C/B2B), `mart_monthly_kpi_growth` (MoM/YoY & On-Time Delivery) |

---

## Hướng dẫn nhanh cho từng thành viên

### 0. Cấu hình chung (cả 4 bạn)
```bash
git clone https://github.com/<your-username>/dwh-adventureworks-platform.git
cd dwh-adventureworks-platform
cp .env.example .env
# Mở file .env và điền đúng mật khẩu nhóm thống nhất (hoặc dùng file .env Hoàng Anh gửi riêng)
```

Mở Firewall cho phép kết nối trong dải Tailscale (`100.64.0.0/10`):
- **macOS:** *System Settings → Network → Firewall → Options* (nếu bật thì cho phép Docker nhận incoming connections).
- **Windows (PowerShell Admin):** thay `<PORT>` bằng port máy bạn host:
  ```powershell
  New-NetFirewallRule -DisplayName "DWH Tailscale <PORT>" -Direction Inbound -Protocol TCP -LocalPort <PORT> -Action Allow -RemoteAddress 100.64.0.0/10
  ```

### 1. Hoàng Anh — Host `source-db` + `telegram-api` (`100.121.246.29:15435`, `:8000`)
```bash
docker compose --env-file .env up -d --build
# Tạo tài khoản chỉ-đọc el_reader & nạp simulator (chạy 1 lần trên DB đã nạp sẵn):
docker exec -i aw-source-db psql -U postgres -d adventureworks \
  -v reader_password="change_me_el_reader" -f /opt/initdb/30-el-reader.sql
docker exec -i aw-source-db psql -v ON_ERROR_STOP=1 -U postgres -d adventureworks \
  -f /opt/initdb/40-simulator.sql
```
- FastAPI Ops endpoints: `GET /health`, `GET /api/v1/pipeline-health`, `POST /api/v1/records`, `POST /api/v1/daily-kpi` (hỗ trợ xác thực tùy chọn qua `ALERT_API_KEY` / header `X-API-Key`).

### 2. Lan — Host `warehouse-db` (`100.89.19.62:15436`)
```bash
cd docker/warehouse-db
docker compose --env-file ../../.env up -d
```
Tự động tạo 6 schema (`raw_aw`, `staging`, `intermediate`, `snapshots`, `marts`, `ops`), bảng `ops.pipeline_runs` và 3 role (`loader`, `transformer`, `analyst`).

### 3. Giang — Host `airflow` + `dbt` (`100.102.81.32:8080`)
```bash
cd airflow
docker compose --env-file ../.env up -d --build
```
- Mở `http://100.102.81.32:8080` (hoặc `http://localhost:8080`).
- **Luồng DAG `aw_elt_pipeline` (11 tasks):** `check_connections` → `extract_load_aw_incremental` → `dbt_deps` → `dbt_source_freshness` → `dbt_build_staging` → `dbt_build_intermediate` → `dbt_snapshot` → `dbt_build_marts` → `verify_data_quality_warnings` (Tier-2 ⚠️ Warning) → `dbt_docs_generate` → `notify_success_and_kpi` (Tier-1 ✅ + KPI Digest gồm cả `Net Revenue` & `Total Due`).
- **Reset sạch sau khi tập dượt demo (chống Zombie Rows):** Sau khi Hoàng Anh chạy `SELECT simulator.reset_simulated_data();`, trên Airflow UI bấm **Trigger DAG w/ config** với JSON:
  ```json
  {"full_refresh": true}
  ```
- Khi muốn bật tự động kéo code từ GitHub mỗi 60s: thêm `--profile git-sync` và trỏ volume `dags/` + `dbt/` vào `/opt/airflow/git/current/...`.

### 4. Thúy — Host `metabase` (`100.116.156.31:3000`)
```bash
cd docker/metabase
docker compose --env-file ../../.env up -d
```
- Mở `http://localhost:3000`, thêm Database:
  - Type: `PostgreSQL` | Host: `100.89.19.62` | Port: `15436` | DB: `warehouse` | User: `analyst`
  - Chỉ thấy schema `marts` gồm **13 bảng** (`2 fact + 8 dim + 3 analytics mart`).

---

## Kiểm tra thông mạng giữa các máy
```bash
# macOS / Linux
nc -zv 100.121.246.29 15435   # từ Lan/Giang -> Hoàng Anh (source-db)
nc -zv 100.89.19.62 15436     # từ Giang/Thúy -> Lan (warehouse-db)

# Windows PowerShell
Test-NetConnection 100.121.246.29 -Port 15435
Test-NetConnection 100.89.19.62 -Port 15436
```

## Quy trình Git, Testing & CI/CD
- Không sửa code trực tiếp trong container Airflow.
- Mọi thay đổi (`dlt`, `dbt`, `dags`, `api`) đều làm trên nhánh feature → mở **Pull Request** → GitHub Actions (`.github/workflows/ci.yml`) tự động chạy `pytest` & `dbt parse` → Hoàng Anh review & merge vào `main`.
- Chạy kiểm thử cục bộ trước khi mở PR:
  ```bash
  pytest -v
  ```
- Dev máy local cài đúng version dbt như Airflow: `pip install -r dbt/requirements.txt`.
