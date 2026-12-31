# Checklist Minh chứng Cần Thu thập cho Báo cáo (`S1-18`) & Đóng gói Moodle (`S1-19`)

- **Đầu mối tổng hợp báo cáo:** TV3 (`S1-18` / `SCRUM-21`, cập nhật Sprint 2 `SCRUM-33`)
- **Đầu mối đóng gói Moodle:** TV4 (`S1-19`)
- **Cập nhật lần cuối:** `2026-12-31` (UTC+7)
- **Thư mục đề xuất lưu ảnh/log:** `docs/evidence/` (chỉ commit ảnh PNG/JPG nhẹ và file `.txt`/`.log` đã rút gọn; **tuyệt đối không** commit `.env`, token, mật khẩu hay file CSV raw dung lượng lớn).

---

## 1. Minh chứng từ TV1 (`S1-01`, `S1-05`, `S1-06`, `S1-13`, `S1-16`, `S2-01`, `S2-03`)

- [x] **HDFS setup & Spark smoke test (`S1-06`):** Đã có trong `docs/handoff-S1-06-hdfs.md` (`13/12/2026`) và chạy lại pass ngày `30/12/2026` trong `tests/S1-17-run.md`.
- [x] **Docker stack (`S1-01`):** Log `docker compose` các service (`odap-kafka`, `odap-namenode`, `odap-datanode`, `odap-spark-master`, `odap-spark-worker`, `odap-airflow-*`) ở trạng thái `Up (healthy)` và `Safe mode is OFF` đã ghi nhận trong `tests/S1-17-run.md` (`30/12/2026`).
- [x] **Kafka POS Producer (`S1-05` — PR #6 & chạy lại `S1-17`):**
  - [x] Lệnh tạo topic, producer (`producer/pos_producer.py`) và unit test `9/9` pass (`tests/test_pos_producer.py`).
  - [x] Log chạy thật ngày `30/12/2026` (`tests/S1-17-run.md`): `acknowledged=13`, `PASS: 13 ordered UTF-8 JSON records match the source; partition=0 offsets=0..12`.
- [x] **Dữ liệu giả lập đa người dùng (`S2-01` / `SCRUM-25` — PR #13):**
  - [x] `data/sample/synthetic_pos_transactions.csv` (`54` dòng, `4` user), `synthetic_expected_results.json`, `S2-01-synthetic.md`, `tests/test_synthetic_data.py` (`4/4` pass), và replay Kafka 3.8.1 thật ngày `31/12/2026` (`PASS: 54 ordered UTF-8 JSON records match the source; partition=0 offsets=0..53`).
- [x] **Airflow DAG (`S1-13` — PR #10 & chạy lại `S1-17`):**
  - [x] Log chạy scheduled run (`06:00 Asia/Ho_Chi_Minh`), manual rerun và ca lỗi FX chặn downstream tại `tests/S1-13-run.md` (`29/12/2026`) và `tests/S1-17-run.md` (`30/12/2026`).
  - [ ] Ảnh chụp Airflow Web UI (`http://localhost:8081`) sau khi TV4 gắn `S1-15` để chèn vào báo cáo/slide demo.
- [ ] **Realtime Sink & Độ trễ hiển thị (`S2-03` / `SCRUM-27`):**
  - Log đo độ trễ end-to-end từ Kafka timestamp đến hiển thị dashboard realtime, cấu hình sink và biên bản chạy demo.
- [ ] **Chạy thử đầu-cuối (`S1-16` / `SCRUM-19` & `SCRUM-34`):**
  - Biên bản chạy thử E2E đầy đủ (`CSV → Kafka → Streaming → HDFS → Batch → Airflow → Power BI` + luồng realtime Sprint 2): số dòng phát vào Kafka, danh sách lỗi phát sinh (nếu có) và người xử lý.

---

## 2. Minh chứng từ TV2 (`S1-02`, `S1-07`, `S1-08`, `S1-09`, `S1-17`, `S2-02`, `S2-05`, `S2-07`)

- [x] **Schema & ca đối soát (`S1-02`, `S2-02` / `SCRUM-26`):** Đã có tại `schemas/README.md`, `schemas/*.schema.json` (gồm `transaction_results.schema.json` cho kết quả chi tiết từng giao dịch PR #12) và `schemas/acceptance_cases.json`.
- [x] **Tỷ giá USD/VND Vietcombank (`S1-07` — PR #7):**
  - [x] `4/4` unit test pass (`tests/test_fx_rate.py`), xác minh lấy tỷ giá VCB thật `25,790 VND/USD` (`29/12/2026`, `tests/S1-13-run.md`) và `25,780 VND/USD` (`30/12/2026`, `tests/S1-17-run.md`), ca lỗi cả 2 nguồn + cache trống chặn thành công downstream.
- [x] **Spark Structured Streaming (`S1-08` PR #8, `S1-09` PR #9, cập nhật `S2-02` PR #12):**
  - [x] Unit test `test_s108.py` (4/4) & `test_s109.py` (3/3) pass; chạy lại Docker ngày `30/12/2026` (`tests/S1-17-run.md`): S1-08 `15` message (`13 SCHEMA_OK`, `1 INVALID_RECORD`, `1 MALFORMED_JSON`), S1-09 restart checkpoint `7→8` Silver và `6→7` Quarantine.
  - [ ] Ảnh chụp Spark UI (`http://localhost:8080`) / NameNode UI (`/credit_card/silver`, `/credit_card/quarantine`) trong buổi E2E `S1-16`.
- [x] **Xử lý lỗi chặn & chạy lại kiểm thử (`S1-17` / `SCRUM-20` — PR #11):** Đã xử lý `4/4` lỗi môi trường (`E1–E4`) và chạy lại pass toàn bộ `29/29` unit test trên host + Spark/HDFS/Airflow trên cụm Docker (`tests/S1-17-run.md`).
- [ ] **Phân tích Q5 (`S2-05` / `SCRUM-29`) và Q7, Q9 (`S2-07` / `SCRUM-31`):**
  - Kết quả và bảng kiểm chứng Q5 (cửa sổ trượt 5 phút vs 3 phút trên `S2-01` & dữ liệu gốc), Q7 (khung giờ 21 có 5 fraud / 9 attempt) và Q9 (phân bố fraud & POS error theo User giữ cả hai cờ).

---

## 3. Minh chứng từ TV3 (`S1-03`, `S1-10`, `S1-12`, `S1-18`, `S1-20`, `S2-06`, `S2-08`, `S2-09`)

- [x] **Dữ liệu mẫu & unit test (`S1-03` — PR #4):** `data/sample/*` và `tests/test_sample_data_s1_03.py` (4/4 pass).
- [x] **Spark Batch & kiểm chứng Docker HDFS + Spark (`S1-10` — PR #4, `S1-13`, `S1-17`):**
  - [x] Chạy xác minh idempotent ngày `29/12/2026` (`tests/S1-13-run.md`: 1 file `905`-byte CSV khớp 18/18 dòng).
  - [x] `test_spark_batch_s1_10.py --with-hdfs` đạt `[S1-10] ALL TESTS PASSED` ngày `30/12/2026` (`tests/S1-17-run.md`).
- [x] **Phân tích Q2, Q6 (`S2-06` / `SCRUM-30`) & Q8 (`S2-08` / `SCRUM-32`):**
  - [x] Đã triển khai và push trên nhánh `feature/S2-06-S2-08-q2-q6-q8-analytics` (`spark/batch/q2_q6_city_large_analytics.py`, `spark/batch/q8_weekday_weekend_analytics.py`, `data/sample/us_city_geography_reference.csv`, `docs/analytics-S2-06-q2-q6.md`, `docs/analytics-S2-08-q8.md`, `27/27` unit test offline pass khớp `S2-01`).
- [x] **Phân tích Q1, Q3, Q4 nâng cấp (`S1-20` / `SCRUM-23`, `S2-09` / `SCRUM-33` AC #1 & #2):**
  - [x] `spark/batch/extended_analytics.py` bổ sung engine Python offline + phân tách `baseline_fraud_rate_pct` / `meets_min_tx_threshold` / `is_abnormal_fraud_rate` / `review_status`; xác minh trên `S2-01` (54 dòng) với `21/21` unit test pass.
- [ ] **Gold CSV thật trên tập Silver đầy đủ từ `S1-09` (`S1-12` / `S1-16`):**
  - Log chạy `aggregate_merchant_totals.py` 2 lần liên tiếp (idempotent) trên Silver thật và kết quả WebHDFS `op=OPEN`.
- [ ] **Q10 & tổng hợp Q1–Q10 cuối (`S2-09` / `SCRUM-33` AC #3–#5):**
  - Chạy `extended_analytics.py`, `q2_q6_city_large_analytics.py`, `q8_weekday_weekend_analytics.py` trên dữ liệu gốc/E2E (trong container Spark), ghép kết quả Q5/Q7/Q9 từ TV2 và ảnh dashboard realtime trước/sau từ TV1/TV4 để viết mục Q10 & gỡ `[TODO]` khỏi `docs/report.md`.

---

## 4. Minh chứng từ TV4 (`S1-04`, `S1-11`, `S1-14`, `S1-15`, `S1-19`, `S2-04`)

- [x] **Kiểm tra đường đọc HDFS, Gateway & Refresh API (`S1-04`):** Đã có đầy đủ bảng log ngày `17–18/12/2026` tại `powerbi/S1-04-access-check.md`.
- [ ] **Báo cáo Power BI mẫu (`S1-11`) & thật (`S1-14`):**
  - File `.pbix` trong `powerbi/`.
  - Ảnh chụp màn hình Power BI hiển thị trang Merchant với bộ lọc `day` / `month` / `year` và tổng VNĐ / số giao dịch khớp với bảng đối soát Gold CSV của TV3.
  - Ảnh chụp phần tham số hóa nguồn dữ liệu (`Power Query`) và ép kiểu `merchant_name` là Text.
- [ ] **Tự động làm mới Power BI (`S1-15`):**
  - Ảnh chụp `Refresh history` trên Power BI Service hiển thị trạng thái `Completed` cùng dấu thời gian sau khi DAG Airflow chạy, **hoặc** ghi rõ trạng thái bị chặn quyền Service Principal kèm phương án Scheduled Refresh đã cấu hình.
- [ ] **Dashboard Realtime Sprint 2 (`S2-04` / `SCRUM-28`):**
  - Ảnh chụp trước và sau khi phát sinh giao dịch mới từ luồng Kafka/Streaming (kèm dấu thời gian đo độ trễ phục vụ mục Q10 & đánh giá trực quan hóa).
- [ ] **Đóng gói Moodle (`S1-19`):**
  - Kiểm tra không còn secret / `.env` / `data/raw/*.csv` lớn trong gói nộp.
  - Tag release phiên bản chốt trên GitHub (TV1 hỗ trợ) và lưu link commit/tag vào báo cáo cuối.
