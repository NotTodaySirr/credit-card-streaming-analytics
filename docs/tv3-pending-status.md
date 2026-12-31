# Trạng thái công việc & Các điểm còn dang dở — TV3 (`S1-12`, `S1-18`, `S1-20`, `S2-06`, `S2-08`, `S2-09`)

- **Nhánh hiện tại:** `feature/S1-12-S1-18-S1-20-docs-handoff-extended-analytics` (đã đồng bộ `origin/main` tới `2f897a8` gồm PR #11 `S1-17`, PR #12 `S2-02`, PR #13 `S2-01`)
- **Nhánh Sprint 2 song song (đã push, sẵn sàng mở PR):** `feature/S2-06-S2-08-q2-q6-q8-analytics` (`SCRUM-30` Q2 & Q6, `SCRUM-32` Q8)
- **Cập nhật lần cuối:** `2026-12-31` (UTC+7)
- **Trạng thái chung:** **Bản nháp gần hoàn chỉnh (WIP)** — phần code & kiểm chứng offline cho toàn bộ Q1, Q2, Q3, Q4, Q6, Q8 đã hoàn tất và khớp 100% tập `S2-01`; các mục `[TODO]` còn lại phụ thuộc hoàn toàn vào bàn giao của TV1, TV2, TV4 (`SCRUM-14/17/18/19`, `SCRUM-27/28/29/31`).

---

## 1. Tổng hợp trạng thái toàn bộ task của TV3 (Sprint 1 + Sprint 2)

| Task / Jira | Trạng thái | Nhánh / Sản phẩm đã có | Ghi chú kiểm chứng |
| :--- | :---: | :--- | :--- |
| **`S1-03`** (`SCRUM-8`) | **Hoàn thành 100%** (PR #4) | `main`: `data/sample/*`, `tests/test_sample_data_s1_03.py` | 4/4 unit test pass; dùng làm mốc ở `S1-05`, `S1-13`, `S1-17` |
| **`S1-10`** (`SCRUM-13`) | **Hoàn thành 100%** (PR #4) | `main`: `spark/batch/{contracts.py, aggregate_merchant_totals.py, generate_sample_silver_parquet.py}`, `tests/test_spark_batch_s1_10.py` | Đã pass `test_spark_batch_s1_10.py --with-hdfs` (`tests/S1-17-run.md` ngày `30/12/2026`) và chạy idempotent trong Airflow (`tests/S1-13-run.md`) |
| **`S1-12`** (`SCRUM-15`) | **~75%** (pass mẫu & Airflow) | Nhánh hiện tại: `docs/handoff-S1-12-gold.md` | Còn thiếu lượt chạy chốt trên Silver thật đầy đủ trong buổi E2E (`SCRUM-19` / `S1-16`) & xác nhận WebHDFS `op=OPEN` từ Windows |
| **`S1-20`** (`SCRUM-23`) | **~90%** (xong code Q1/Q3/Q4 + Python/Spark) | Nhánh hiện tại: `spark/batch/extended_analytics.py`, `tests/test_s1_20_expected_math.py`, `tests/test_extended_analytics_s1_20.py` | 5/5 unit test offline pass trên cả `S1-03` và `S2-01` (`21/21` toàn bộ suite); chờ chạy trên cụm Docker Spark ở buổi E2E (`SCRUM-19`) |
| **`S2-06`** (`SCRUM-30` — Q2 & Q6) | **Xong code & test offline (100% phần độc lập)** | `feature/S2-06-S2-08-q2-q6-q8-analytics` (đã push): `spark/batch/q2_q6_city_large_analytics.py`, `data/sample/us_city_geography_reference.csv`, `tests/test_s2_06_q2_q6.py`, `docs/analytics-S2-06-q2-q6.md` | Khớp 100% `S2-01` (`Miami 63.375M`, `Seattle 4.75M`, `ONLINE 1.25M`; Q6 `2/46` giao dịch = `55M` lúc `19:00` cuối tuần, loại `-625k`); chờ mở PR & chạy Spark trên dữ liệu đầy đủ |
| **`S2-08`** (`SCRUM-32` — Q8) | **Xong code & test offline (100% phần độc lập)** | `feature/S2-06-S2-08-q2-q6-q8-analytics` (đã push): `spark/batch/q8_weekday_weekend_analytics.py`, `tests/test_s2_08_q8.py`, `tests/test_spark_s2_06_s2_08.py`, `docs/analytics-S2-08-q8.md` | Khớp 100% `S2-01` (`weekday`: `2` ngày, `21` tx, `6.625M`; `weekend`: `2` ngày, `26` tx, `62.75M`; `+23.81%` tx/ngày, `+847.17%` VND/ngày) |
| **`S2-09`** (`SCRUM-33` — Q1, Q3, Q4, Q10 & tổng hợp Q1–Q10) | **~70%** (xong Q1/Q3/Q4 & khung Q1–Q10) | Nhánh hiện tại: `spark/batch/extended_analytics.py` (nâng cấp baseline vs `min_tx_threshold=20` + `review_status`), `docs/report.md` mục 7 (điền sẵn Q1, Q2, Q3, Q4, Q6, Q8) | Còn chờ TV2 (`SCRUM-29` Q5, `SCRUM-31` Q7/Q9), TV1 (`SCRUM-27` realtime sink/latency), TV4 (`SCRUM-28` dashboard realtime) để hoàn thiện Q10 và đối chiếu tập dữ liệu thật |
| **`S1-18`** (`SCRUM-21` — Báo cáo cuối) | **Bản nháp (~90%)** | Nhánh hiện tại: `docs/report.md`, `docs/viva-script.md`, `docs/evidence-checklist.md` | Đã tích hợp `S1-17`, `S2-01`, `S2-02` và khung Q1–Q10; chờ Power BI (`S1-11/14/15`), E2E (`S1-16`), Q5/Q7/Q9/Q10 và MSSV 4 thành viên |

---

## 2. Các điểm còn dang dở cần hoàn tất trước khi chốt bản cuối

### 2.1. Thông tin hành chính
- Dòng 10 của `docs/report.md`: bổ sung **MSSV** (và họ tên đầy đủ) của 4 thành viên (`TV1: Tuan Vo`, `TV2: Võ Quốc Triệu`, `TV3: vothang4105`, `TV4: Vinh Khánh`).

### 2.2. Chờ bàn giao từ các thành viên khác
- **TV1 (`SCRUM-19` / `S1-16`, `SCRUM-27` / `S2-03`):**
  - Biên bản & bảng đối soát E2E trên Silver thật (`aggregate_merchant_totals.py` 2 lần idempotent + WebHDFS `op=OPEN`).
  - Log chạy realtime sink & đo độ trễ hiển thị từ Kafka timestamp tới dashboard (`Q10`).
- **TV2 (`SCRUM-29` / `S2-05`, `SCRUM-31` / `S2-07`):**
  - Kết quả Q5 (tần suất cao 3 giao dịch thành công trong cửa sổ 5 phút vs 3 phút, xét theo `User` không theo `Card`).
  - Kết quả Q7 (phân bố gian lận theo khung giờ & địa điểm — khung giờ 21 trên `S2-01`) và Q9 (phân bố fraud & POS error theo User, giữ cả 2 cờ).
- **TV4 (`SCRUM-14/17/18` / `S1-11`, `S1-14`, `S1-15`, `SCRUM-28` / `S2-04`):**
  - File `powerbi/*.pbix`, ảnh chụp trang Merchant (`day`/`month`/`year`) khớp số liệu Gold CSV thật và minh chứng `S1-15` (Refresh history hoặc Scheduled Refresh).
  - Ảnh chụp trước/sau của dashboard realtime Sprint 2 (`SCRUM-28`) để hoàn tất mục Q10 & bằng chứng trực quan hóa.

### 2.3. Chạy chốt các job Spark trên cụm Docker khi có dữ liệu E2E đầy đủ
*(Chạy trên máy có sẵn Docker stack Kafka/HDFS/Spark/Airflow trong buổi E2E)*:
1. Chạy `aggregate_merchant_totals.py` trên `/credit_card/silver` thật (2 lần liên tiếp) + kiểm tra `curl.exe` WebHDFS `op=OPEN`.
2. Chạy `tests/test_extended_analytics_s1_20.py` và `tests/test_spark_s2_06_s2_08.py` trên cụm Spark 3.5.4.
3. Chạy `extended_analytics.py --min-tx-threshold 20`, `q2_q6_city_large_analytics.py`, `q8_weekday_weekend_analytics.py` trên Silver/Quarantine thật (tập dữ liệu gốc) để điền cột số liệu dữ liệu gốc vào mục 7 `docs/report.md`.

---

## 3. Checklist gỡ WIP & chốt bản nộp cuối
- [x] `S1-03` & `S1-10` đã merge `main` và pass toàn bộ trên Docker Spark + HDFS + Airflow (`tests/S1-13-run.md`, `tests/S1-17-run.md`).
- [x] `SCRUM-30` (`S2-06` Q2/Q6) & `SCRUM-32` (`S2-08` Q8) đã hoàn tất và push trên nhánh `feature/S2-06-S2-08-q2-q6-q8-analytics`.
- [x] `SCRUM-23` (`S1-20`) & phần Q1/Q3/Q4 của `SCRUM-33` (`S2-09`) đã nâng cấp baseline vs `min_tx_threshold=20` và pass `21/21` unit test offline.
- [ ] Mở PR & merge nhánh `feature/S2-06-S2-08-q2-q6-q8-analytics` vào `main`.
- [ ] Điền MSSV 4 thành viên vào `docs/report.md`.
- [ ] Hoàn tất lượt chạy chốt `S1-12` & `S1-20`/`S2-06`/`S2-08` trên Silver/Quarantine thật trong buổi E2E (`SCRUM-19` / `SCRUM-34`).
- [ ] Ghép kết quả Q5/Q7/Q9 (TV2), realtime latency (TV1), Power BI & dashboard realtime (TV4) vào `docs/report.md`, hoàn tất Q10, xóa toàn bộ `[TODO]` và gỡ cảnh báo `BẢN NHÁP (WIP)`.
- [ ] Cả nhóm duyệt `docs/viva-script.md` trước khi bàn giao TV4 đóng gói Moodle (`S1-19`).
