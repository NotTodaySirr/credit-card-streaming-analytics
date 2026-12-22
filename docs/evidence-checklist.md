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
- [ ] **Airflow DAG (`S1-13`):**
  - Ảnh chụp Airflow Web UI (`http://localhost:8081`) hiển thị DAG lịch ngày, múi giờ `Asia/Ho_Chi_Minh`, thứ tự task `FX → Batch → Refresh` đều xanh (`success`).
  - Log thực thi của từng task trong DAG.
- [ ] **Chạy thử đầu-cuối (`S1-16`):**
  - Biên bản chạy thử ngày 5: số dòng phát vào Kafka, danh sách lỗi phát sinh (nếu có) và người xử lý.

---

## 2. Minh chứng từ TV2 (`S1-02`, `S1-07`, `S1-08`, `S1-09`, `S1-17`)

- [x] **Schema & ca đối soát (`S1-02`):** Đã có tại `schemas/README.md`, `schemas/*.schema.json`, `schemas/acceptance_cases.json`.
- [ ] **Tỷ giá USD/VND Vietcombank (`S1-07` — PR #7 đang mở, 4/4 unit test pass):**
  - [x] Lệnh CLI chạy lấy tỷ giá & cấu trúc JSON mẫu `$HDFS_FX_DIR/YYYY-MM-DD.json` (`spark/fx/README.md`).
  - [ ] Merge PR #7 vào `main` và lưu trích đoạn log kiểm thử **luồng chính (API/XML)** thành công.
  - [ ] Lưu trích đoạn log kiểm thử **luồng dự phòng (Web Scraping)** khi giả lập API lỗi.
  - [ ] Lưu trích đoạn log kiểm thử **cả 2 nguồn lỗi** (`ERROR` + giữ `cached_last_valid`).
- [ ] **Spark Structured Streaming (`S1-08`, `S1-09`):**
  - Ảnh Spark UI (`http://localhost:8080` hoặc `4040`) khi Streaming đang chạy.
  - Log nhận message tức thì khi producer phát + đếm số bản ghi theo từng trạng thái (`Silver`, `FRAUD`, `POS_ERROR`, `INVALID_RECORD`, `MALFORMED_JSON`).
  - Ảnh/log nội dung mẫu trên HDFS (`/credit_card/silver` và `/credit_card/quarantine`).
  - Minh chứng **khởi động lại job với checkpoint** (`/credit_card/checkpoints`) không bị mất hay trùng dữ liệu (`S1-09` / `S1-17`).
- [ ] **Sửa lỗi & chạy lại (`S1-17`):** Log xác nhận các lỗi chặn từ `S1-16` đã được khắc phục.

---

## 3. Minh chứng từ TV3 (`S1-03`, `S1-10`, `S1-12`, `S1-18`, `S1-20`)

- [x] **Dữ liệu mẫu & unit test (`S1-03`):** Đã có `data/sample/*` và `tests/test_sample_data_s1_03.py` (4/4 pass).
- [x] **Spark Batch code & test (`S1-10`):** Đã có `spark/batch/*` và `tests/test_spark_batch_s1_10.py`.
- [ ] **Log chạy `test_spark_batch_s1_10.py --with-hdfs` trên Docker:** Xác nhận đọc `schemas/` thật và ghi/đọc HDFS thành công.
- [ ] **Gold CSV thật trên HDFS (`S1-12`):**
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
