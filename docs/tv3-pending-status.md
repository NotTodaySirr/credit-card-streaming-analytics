# Trạng thái công việc & Các điểm còn dang dở — TV3 (`S1-12`, `S1-18`, `S1-20`)

- **Nhánh hiện tại:** `feature/S1-12-S1-18-S1-20-docs-handoff-extended-analytics` (đã đồng bộ `origin/main` tới `9a95c63`)
- **Cập nhật lần cuối:** `2026-12-29` (UTC+7)
- **Trạng thái chung của nhánh:** **WIP (~92% — chờ Power BI từ TV4 và chạy chốt E2E `S1-16` để gỡ WIP)**

> Tài liệu này ghi nhận chi tiết những hạng mục TV3 đã hoàn tất và các điểm nhỏ còn lại trước khi gỡ WIP, chốt PR vào `main` và bàn giao TV4 đóng gói Moodle (`S1-19`).

---

## 1. Tổng hợp trạng thái 5 task của TV3

| Task | Trạng thái | Sản phẩm đã có | Ghi chú kiểm chứng |
| :--- | :---: | :--- | :--- |
| **`S1-03`** | **Hoàn thành 100%** (PR #4) | `data/sample/*`, `tests/test_sample_data_s1_03.py` | 4/4 unit test pass; TV1 đã dùng chạy thật ở `S1-05` & `S1-13` |
| **`S1-10`** | **Hoàn thành 100%** (PR #4 + xác minh `S1-13`) | `spark/batch/contracts.py`, `aggregate_merchant_totals.py`, `generate_sample_silver_parquet.py`, `tests/test_spark_batch_s1_10.py` | Đã chạy pass 2 lần liên tiếp trên Docker Spark 3.5.4 + HDFS 3.3.6 + Airflow 2.10.4 (`tests/S1-13-run.md`: 1 file `905`-byte CSV khớp 18/18 dòng, idempotent) |
| **`S1-12`** | **~70%** (đã tích hợp Airflow & pass mẫu) | `docs/handoff-S1-12-gold.md` (CLI đã gắn vào `credit_card_daily.py` + Power Query lọc `[Name] = "merchant_totals.csv"`) | Còn thiếu lượt chạy chốt trên Silver thật từ `S1-09` trong buổi E2E (`S1-16`) & xác nhận WebHDFS `op=OPEN` từ máy Windows |
| **`S1-18`** | **Bản nháp (~92%)** | `docs/report.md`, `docs/viva-script.md`, `docs/evidence-checklist.md` | Đã cập nhật đủ `S1-01`–`S1-10`, `S1-13` và bằng chứng thật; chỉ còn chờ Power BI (`S1-11`/`S1-14`/`S1-15`), kết quả E2E (`S1-16`/`S1-17`) và Họ tên/MSSV |
| **`S1-20`** | **~85%** (xong code khớp `S1-09` + test mẫu) | `spark/batch/extended_analytics.py` (Q1, Q3, Q4 đọc trực tiếp `raw_value: binary` + `reason: string`), `tests/test_extended_analytics_s1_20.py`, `tests/test_s1_20_expected_math.py` | 3/3 unit test toán học pass; còn thiếu lượt chạy trên cụm Docker Spark (trên Silver + Quarantine thật từ `S1-09`) để điền kết quả vào mục 7 báo cáo |

---

## 2. Các điểm còn dang dở cần hoàn tất trước khi chốt bản cuối

### 2.1. Thông tin hành chính (TV3 tự điền ngay khi có danh sách nhóm)
- Dòng 10 của `docs/report.md`: điền **Họ tên + MSSV** của 4 thành viên (`TV1`, `TV2`, `TV3`, `TV4`).

### 2.2. Chạy chốt `S1-12` & `S1-20` trên cụm Docker trong buổi E2E (`S1-16`)
*(Có thể chạy trực tiếp trên máy của TV1/TV4 nơi đã kéo sẵn toàn bộ Docker image `kafka`, `hdfs`, `spark`, `airflow`)*:
1. Chạy `aggregate_merchant_totals.py` trên Silver thật từ `S1-09` (2 lần liên tiếp xác nhận idempotent) + kiểm tra `curl.exe` WebHDFS `op=OPEN` → điền số liệu thật vào bảng mục 4 `docs/handoff-S1-12-gold.md` và mục 6.1 `docs/report.md`.
2. Chạy `tests/test_extended_analytics_s1_20.py` và chạy `extended_analytics.py --min-tx-threshold 20` trên Silver + Quarantine thật → điền kết quả Q1/Q3/Q4 vào mục 7 `docs/report.md`.

### 2.3. Chờ bàn giao từ TV4 (`S1-11`, `S1-14`, `S1-15`) & buổi chạy thử E2E (`S1-16`, `S1-17`)
- **TV4:** File `powerbi/*.pbix`, ảnh chụp trang Merchant (`day`/`month`/`year`) khớp số liệu Gold CSV thật, và minh chứng kết quả tích hợp `refresh_powerbi_dataset` (`S1-15`) hoặc xác nhận Scheduled Refresh.
- **Nhóm (`S1-16`, `S1-17`):** Trích đoạn ảnh UI (Airflow / Spark / NameNode) và bảng lỗi phát sinh & khắc phục sau buổi chạy thử E2E cuối cùng (nếu có).

---

## 3. Phạm vi ngoài sprint (để sau sprint theo bảng phân công)
- Các câu phân tích mở rộng `(*)` còn lại của đề HD10: **Q2**, **Q5–Q10**.

---

## 4. Checklist gỡ WIP & chốt PR vào `main`
- [x] `S1-03` & `S1-10` đã merge `main` và xác minh chạy thật trên Docker Spark + HDFS + Airflow (`tests/S1-13-run.md`).
- [x] Toàn bộ 18/18 unit test offline (`S1-03`, `S1-07`, `S1-08`, `S1-09`, `S1-20`) đều PASS.
- [ ] Điền Họ tên & MSSV 4 thành viên vào `docs/report.md`.
- [ ] Hoàn tất lượt chạy chốt `S1-12` & `S1-20` trên Silver/Quarantine thật trong buổi E2E (`S1-16`).
- [ ] Ghép ảnh/log Power BI & Refresh từ TV4 (`S1-11`, `S1-14`, `S1-15`), xóa toàn bộ thẻ `[TODO]` và gỡ cảnh báo `BẢN NHÁP (WIP)`.
- [ ] Cả nhóm duyệt `docs/viva-script.md` trước khi bàn giao TV4 đóng gói Moodle (`S1-19`).
