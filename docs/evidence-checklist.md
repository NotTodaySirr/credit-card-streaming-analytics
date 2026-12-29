# Checklist Minh chứng Cần Thu thập cho Báo cáo (`S1-18`) & Đóng gói Moodle (`S1-19`)

- **Đầu mối tổng hợp báo cáo:** TV3 (`S1-18`)
- **Đầu mối đóng gói Moodle:** TV4 (`S1-19`)
- **Thư mục đề xuất lưu ảnh/log:** `docs/evidence/` (chỉ commit ảnh PNG/JPG nhẹ và file `.txt`/`.log` đã rút gọn; **tuyệt đối không** commit `.env`, token, mật khẩu hay file CSV raw dung lượng lớn).

---

## 1. Minh chứng từ TV1 (`S1-01`, `S1-05`, `S1-06`, `S1-13`, `S1-16`)

- [x] **HDFS setup & Spark smoke test (`S1-06`):** Đã có trong `docs/handoff-S1-06-hdfs.md` (xác minh ngày `13/12/2026`).
- [ ] **Docker stack (`S1-01`):** Ảnh/log `docker compose ps` hiển thị đủ các service (`kafka`, `namenode`, `datanode`, `spark-master`, `spark-worker`, `airflow-*`) ở trạng thái `Up (healthy)`.
- [ ] **Kafka POS Producer (`S1-05` — code & runbook đã merge PR #6):**
  - [x] Lệnh tạo topic & lệnh chạy producer (`producer/README.md`, `producer/pos_producer.py`, `tests/verify_pos_topic.py`).
  - [ ] Đoạn log terminal (10–15 dòng) chạy thật thể hiện gửi JSON đúng 15 trường và khoảng nghỉ ngẫu nhiên `1–5s` giữa hai lần gửi.
  - [ ] Ảnh/log `verify_pos_topic.py` xác nhận nhận đủ số dòng thử (`13` bản ghi trên file mẫu).
- [x] **Airflow DAG (`S1-13` — đã merge PR #10):**
  - [x] Log chạy scheduled run (`06:00 Asia/Ho_Chi_Minh`), manual rerun và ca lỗi FX chặn downstream tại `tests/S1-13-run.md` (xác minh `29/12/2026`).
  - [ ] Ảnh chụp Airflow Web UI (`http://localhost:8081`) sau khi TV4 gắn `S1-15` để chèn vào báo cáo/slide demo.
- [ ] **Chạy thử đầu-cuối (`S1-16`):**
  - Biên bản chạy thử E2E đầy đủ (`CSV → Kafka → Streaming → HDFS → Batch → Airflow → Power BI`): số dòng phát vào Kafka, danh sách lỗi phát sinh (nếu có) và người xử lý.

---

## 2. Minh chứng từ TV2 (`S1-02`, `S1-07`, `S1-08`, `S1-09`, `S1-17`)

- [x] **Schema & ca đối soát (`S1-02`):** Đã có tại `schemas/README.md`, `schemas/*.schema.json`, `schemas/acceptance_cases.json`.
- [x] **Tỷ giá USD/VND Vietcombank (`S1-07` — đã merge PR #7):**
  - [x] `4/4` unit test pass (`tests/test_fx_rate.py`), cấu trúc JSON `$HDFS_FX_DIR/YYYY-MM-DD.json` (`spark/fx/README.md`), xác minh lấy tỷ giá VCB thật `25,790 VND/USD` và ca lỗi cả 2 nguồn + cache trống (`tests/S1-13-run.md`).
  - [ ] (Tùy chọn cho phụ lục) Ảnh/log minh họa riêng lượt fallback Web Scraping.
- [x] **Spark Structured Streaming (`S1-08` PR #8 & `S1-09` PR #9 — đã merge `main`):**
  - [x] Unit test `test_s108.py` (4/4) & `test_s109.py` (3/3) pass; `check_s109_restart.py` pass trên Docker Kafka + HDFS khớp `15/15` ca `acceptance_cases.json` (`7+1=8` Silver, `6+1=7` Quarantine sau restart checkpoint).
  - [ ] Ảnh chụp Spark UI (`http://localhost:8080`) / NameNode UI (`/credit_card/silver`, `/credit_card/quarantine`) trong buổi E2E `S1-16`.
- [ ] **Sửa lỗi & chạy lại (`S1-17`):** Log xác nhận các lỗi chặn từ `S1-16` (nếu có) đã được khắc phục.

---

## 3. Minh chứng từ TV3 (`S1-03`, `S1-10`, `S1-12`, `S1-18`, `S1-20`)

- [x] **Dữ liệu mẫu & unit test (`S1-03`):** Đã có `data/sample/*` và `tests/test_sample_data_s1_03.py` (4/4 pass).
- [x] **Spark Batch code & kiểm chứng thật trên Docker HDFS + Spark (`S1-10`):** Đã merge PR #4 và chạy xác minh 2 lần liên tiếp (idempotent, `905`-byte CSV, khớp 18/18 dòng) ngày `29/12/2026` trong `tests/S1-13-run.md`.
- [ ] **Gold CSV thật trên tập Silver đầy đủ từ `S1-09` (`S1-12` / `S1-16`):**
  - Log chạy `aggregate_merchant_totals.py` trên Silver thật (in rõ `silver_count`, `silver_sum_vnd`, `gold_rows` cho `day`/`month`/`year`).
  - Log chạy lại lần 2 xác nhận idempotent (cùng số dòng, cùng tổng).
  - Kết quả mở thử `/credit_card/gold/merchant_totals.csv` qua WebHDFS (`op=OPEN`).
- [ ] **Phân tích mở rộng `(*)` (`S1-20` — nếu chốt đưa vào báo cáo):**
  - Log chạy `spark/batch/extended_analytics.py` và trích kết quả bảng Q1 (`hourly_transactions.csv`), Q3 (`merchant_ranking.csv`), Q4 (`fraud_rate_by_city.csv`, `fraud_rate_by_merchant.csv`).

---

## 4. Minh chứng từ TV4 (`S1-04`, `S1-11`, `S1-14`, `S1-15`, `S1-19`)

- [x] **Kiểm tra đường đọc HDFS, Gateway & Refresh API (`S1-04`):** Đã có đầy đủ bảng log ngày `17–18/12/2026` tại `powerbi/S1-04-access-check.md`.
- [ ] **Báo cáo Power BI mẫu (`S1-11`) & thật (`S1-14`):**
  - File `.pbix` trong `powerbi/`.
  - Ảnh chụp màn hình Power BI hiển thị trang Merchant với bộ lọc `day` / `month` / `year` và tổng VNĐ / số giao dịch khớp với bảng đối soát Gold CSV của TV3.
  - Ảnh chụp phần tham số hóa nguồn dữ liệu (`Power Query`) và ép kiểu `merchant_name` là Text.
- [ ] **Tự động làm mới Power BI (`S1-15`):**
  - Ảnh chụp `Refresh history` trên Power BI Service hiển thị trạng thái `Completed` cùng dấu thời gian sau khi DAG Airflow chạy, **hoặc** ghi rõ trạng thái bị chặn quyền Service Principal kèm phương án Scheduled Refresh đã cấu hình.
- [ ] **Đóng gói Moodle (`S1-19`):**
  - Kiểm tra không còn secret / `.env` / `data/raw/*.csv` lớn trong gói nộp.
  - Tag release phiên bản chốt trên GitHub (TV1 hỗ trợ) và lưu link commit/tag vào báo cáo cuối.
