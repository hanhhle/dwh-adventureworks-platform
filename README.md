# AdventureWorks End-to-End DWH & BI Platform

Kiến trúc phân tán 4 máy qua **Tailscale VPN** theo đúng mô hình ELT chuẩn:

```text
[Host 1: Hoàng Anh] source-db (AdventureWorks 3NF) :15435  + api (Telegram) :8000
        │
        ▼ (Extract qua dlt, user el_reader)
[Host 3: Giang]     Airflow 3 + dbt Core + airflow-db (metadata nội bộ) :8080
        │        ▲ (Git PR / git-sync từ nhánh main)
        ▼ (Load raw_* -> Transform intermediate -> marts Star Schema)
[Host 2: Lan]    warehouse-db (Postgres 17) :15436
        │
        ▼ (Chỉ đọc schema marts, user analyst)
[Host 4: Thúy]   Metabase BI + metabase-db (metadata nội bộ) :3000
```

## Phân công & Địa chỉ Tailscale

| Thành viên | Tailscale IPv4 | Dịch vụ host | Port mở | File compose |
|---|---|---|---|---|
| **Hoàng Anh** (Lead / DE Platform) | `100.121.246.29` | `source-db` + `api` (Telegram) | `15435`, `8000` | `docker-compose.yml` |
| **Lan** (DE #1 - Storage & EL) | `100.89.19.62` | `warehouse-db` | `15436` | `docker/warehouse-db/docker-compose.yml` |
| **Giang** (DE #2 - Airflow & dbt) | `100.102.81.32` | `airflow` + `airflow-db` + `dbt` | `8080` | `airflow/docker-compose.yml` |
| **Thúy** (DA / BI) | `100.116.156.31` | `metabase` + `metabase-db` | `3000` | `docker/metabase/docker-compose.yml` |

> **Quy tắc bắt buộc:**
> - **Bật Tailscale (`Connected`) TRƯỚC khi chạy `docker compose up -d`** (vì compose bind trực tiếp lên IP Tailscale `100.x.x.x`).
> - Luôn kết nối giữa các máy bằng **IPv4 `100.x.x.x`**, không dùng hostname ngắn kiểu `source-db`.
> - **KHÔNG** commit file `.env` hoặc dữ liệu thô (`docker/source-db/adventureworks/data/` — 84MB, chia sẻ qua Google Drive).

---

## Hướng dẫn nhanh cho từng thành viên

### 0. Cấu hình chung (cả 4 bạn)
```bash
git clone https://github.com/<your-username>/dwh-adventureworks-platform.git
cd dwh-adventureworks-platform
cp .env.example .env
# Mở file .env và điền đúng mật khẩu nhóm thống nhất
```

Mở Firewall cho phép kết nối trong dải Tailscale (`100.64.0.0/10`):
- **macOS:** *System Settings → Network → Firewall → Options* (nếu bật thì cho phép Docker nhận incoming connections).
- **Windows (PowerShell Admin):** thay `<PORT>` bằng port máy bạn host:
  ```powershell
  New-NetFirewallRule -DisplayName "DWH Tailscale <PORT>" -Direction Inbound -Protocol TCP -LocalPort <PORT> -Action Allow -RemoteAddress 100.64.0.0/10
  ```

### 1. Hoàng Anh — Host `source-db` (`100.121.246.29:15435`)
```bash
docker compose up -d
# Tạo tài khoản chỉ-đọc el_reader cho Airflow/dlt (chạy 1 lần trên DB đã nạp sẵn):
docker exec -i aw-source-db psql -U postgres -d adventureworks \
  -v reader_password="change_me_el_reader" -f /opt/initdb/30-el-reader.sql
```

### 2. Lan — Host `warehouse-db` (`100.89.19.62:15436`)
```bash
cd docker/warehouse-db
docker compose --env-file ../../.env up -d
```
Tự động tạo 5 schema (`raw_aw`, `raw_external`, `intermediate`, `marts`, `ops`) và 3 role (`loader`, `transformer`, `analyst`).

### 3. Giang — Host `airflow` + `dbt` (`100.102.81.32:8080`)
```bash
cd airflow
docker compose --env-file ../.env up -d --build
```
- Mở `http://100.102.81.32:8080` (hoặc `http://localhost:8080`).
- Connections (`aw_source`, `aw_warehouse_loader`, `aw_warehouse_dbt`) đã được inject sẵn qua biến môi trường.
- Khi muốn bật tự động kéo code từ GitHub mỗi 60s: thêm `--profile git-sync` và trỏ volume `dags/` + `dbt/` vào `/opt/airflow/git/current/...`.

### 4. Thúy — Host `metabase` (`100.116.156.31:3000`)
```bash
cd docker/metabase
docker compose --env-file ../../.env up -d
```
- Mở `http://localhost:3000`, thêm Database:
  - Type: `PostgreSQL` | Host: `100.89.19.62` | Port: `15436` | DB: `warehouse` | User: `analyst`
  - Chỉ thấy schema `marts` (chứa các bảng `dim_*` và `fact_*`).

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

## Quy trình Git (CI/CD cho nhóm)
- Không sửa code trực tiếp trong container Airflow.
- Mọi thay đổi (`dlt`, `dbt`, `dags`, `api`) đều làm trên nhánh feature → mở **Pull Request** → Hoàng Anh review & merge vào `main`.
- Dev máy local cài đúng version dbt như Airflow: `pip install -r dbt/requirements.txt`.
