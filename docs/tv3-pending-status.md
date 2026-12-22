# Trạng thái công việc & Các điểm còn dang dở — TV3 (`S1-12`, `S1-18`, `S1-20`)

- **Nhánh hiện tại:** `feature/S1-12-S1-18-S1-20-docs-handoff-extended-analytics`
- **Cập nhật lần cuối:** `2026-12-22` (UTC+7)
- **Trạng thái chung của nhánh:** **WIP (Đang hoàn thiện — chưa sẵn sàng chốt bản cuối nộp Moodle)**

> Tài liệu này ghi nhận chi tiết những hạng mục TV3 đã làm xong và toàn bộ các điểm còn dang dở (tự chạy trên Docker vs đang chờ bàn giao từ TV1, TV2, TV4) để cả nhóm theo dõi minh bạch và không merge nhầm bản nháp như bản chốt.

---

## 1. Phần đã hoàn thành (có code / tài liệu / unit test)

| Task | Trạng thái | Sản phẩm đã có | Ghi chú kiểm chứng |
| :--- | :---: | :--- | :--- |
| **`S1-03`** | Đã merge `main` (PR #4) | `data/sample/*`, `tests/test_sample_data_s1_03.py` | 4/4 unit test pass, khớp 100% `schemas/acceptance_cases.json` |
| **`S1-10`** | Đã merge `main` (PR #4) | `spark/batch/contracts.py`, `aggregate_merchant_totals.py`, `generate_sample_silver_parquet.py`, `tests/test_spark_batch_s1_10.py` | `py_compile` & đối chiếu schema `S1-02` đạt 100%; **còn thiếu lần chạy thật trên Docker Spark** |
| **`S1-12`** | Đang chuẩn bị (chờ Silver thật) | `docs/handoff-S1-12-gold.md` (lệnh CLI Airflow + Power Query chống nhầm `smoke_test_gold.csv`) | Chưa chạy trên Silver thật từ `S1-09` |
| **`S1-18`** | Bản nháp (~80%) | `docs/report.md`, `docs/viva-script.md`, `docs/evidence-checklist.md` | Đã cập nhật mô tả & lệnh chạy từ `S1-05` (PR #6) và `S1-07` (PR #7); còn `[TODO]` cho log/ảnh chạy thật và `S1-08/09`, `S1-11/14/15`, `S1-12`, `S1-13`, `S1-16/17` |
| **`S1-20`** | Xong code & test mẫu (~75%) | `spark/batch/extended_analytics.py` (Q1, Q3, Q4), `tests/test_extended_analytics_s1_20.py`, `tests/test_s1_20_expected_math.py` | 3/3 test toán học Python thuần pass; **còn thiếu lần chạy trên Docker Spark & dữ liệu thật** |

---

## 2. Các điểm còn dang dở TV3 có thể tự hoàn tất khi bật Docker Desktop (không phụ thuộc nhóm)

1. **Chạy kiểm thử PySpark thật cho `S1-10` + vòng đọc/ghi HDFS (`test_spark_batch_s1_10.py --with-hdfs`):**
   - Lý do chưa chạy: Docker Desktop đang tắt và máy host không cài `pyspark`.
   - Cần xác nhận: `contracts.py` nạp trực tiếp `schemas/silver.schema.json` và `schemas/gold.schema.json` thật từ `main`, xuất thành công 1 file đơn `/credit_card/gold/...csv` trên HDFS, chạy lặp 2 lần idempotent, và đọc thử được bằng `curl.exe` qua WebHDFS `op=OPEN`.
   - Cập nhật kết quả vào bảng mục 4 của `docs/handoff-S1-12-gold.md` và mục 6.2 của `docs/report.md`.

2. **Chạy kiểm thử PySpark thật cho `S1-20` (`test_extended_analytics_s1_20.py`):**
   - Cần xác nhận trên `apache/spark:3.5.4-python3`: Q1 (`hourly_transactions.csv`), Q3 (`merchant_ranking.csv`), Q4 (`fraud_rate_by_city.csv`, `fraud_rate_by_merchant.csv` với cả CSV và `raw_payload` JSON) và tính idempotent.

3. **Điền thông tin hành chính trong `docs/report.md`:**
   - Dòng 8 của `docs/report.md`: điền đầy đủ Họ tên + MSSV của 4 thành viên (`TV1`, `TV2`, `TV3`, `TV4`).

---

## 3. Các điểm còn dang dở đang BỊ CHẶN chờ bàn giao từ thành viên khác

### 3.1. Chờ TV2 (`S1-07`, `S1-08`, `S1-09`, `S1-17`)
- **Chặn `S1-12` (chưa chốt được Gold CSV thật):**
  - Chưa có dữ liệu Silver Parquet thật tại `hdfs://namenode:9000/credit_card/silver` do `spark/streaming/` (`S1-09`) chưa lên `main`.
  - Việc cần làm ngay sau khi TV2 bàn giao `S1-09`:
    1. Chạy `aggregate_merchant_totals.py` lần 1 trên `/credit_card/silver`, lưu log đối soát (`silver_count`, `silver_sum_vnd`, `gold_rows` cho `day`/`month`/`year`).
    2. Chạy lần 2 trên cùng snapshot Silver để xác nhận idempotent.
    3. Kiểm tra `curl.exe -fsSL "http://localhost:9870/webhdfs/v1/credit_card/gold/merchant_totals.csv?op=OPEN"` trả HTTP 200.
    4. Điền toàn bộ số liệu thật vào bảng mục 4 của `docs/handoff-S1-12-gold.md` và mục 4.3, 6.1, 6.2 của `docs/report.md`.
- **Chặn `S1-20` Q4 trên dữ liệu thật:**
  - Chưa có dữ liệu Quarantine thật tại `/credit_card/quarantine` và chưa xác nhận schema cột thực tế của Quarantine từ `S1-09` (dù `extended_analytics.py` đã hỗ trợ linh hoạt cột tách sẵn lẫn JSON `raw_payload`).
  - Việc cần làm sau khi có Silver + Quarantine thật: chạy `extended_analytics.py --min-tx-threshold 20`, xác minh số lượng `excluded_invalid_or_malformed`, rồi điền kết quả Q1/Q3/Q4 vào mục 7 của `docs/report.md`.
- **Chặn `S1-18` (phần mô tả & minh chứng Streaming/FX/Sửa lỗi):**
  - `S1-07` đã có code & mô tả trên PR #7 (đã cập nhật vào `docs/report.md`), còn chờ merge vào `main` và chèn trích đoạn log API/Scraping/cache thật.
  - Thiếu mô tả + ảnh Spark UI + log lọc fraud/lỗi + minh chứng restart với checkpoint (`S1-08`, `S1-09`).
  - Thiếu log chạy lại xác nhận sửa lỗi (`S1-17`).

### 3.2. Chờ TV1 (`S1-05`, `S1-13`, `S1-16`)
- **Chặn `S1-18` (phần Producer, Airflow DAG & chạy thử đầu-cuối):**
  - `S1-05` đã merge PR #6 (đã cập nhật mô tả & lệnh chạy vào `docs/report.md`), còn thiếu trích đoạn log terminal chạy thực tế (`1–5s` & `verify_pos_topic.py`).
  - Thiếu mô tả + ảnh Airflow Web UI + log DAG lịch ngày `Asia/Ho_Chi_Minh` (`FX → Batch → Refresh`) (`S1-13`).
  - Thiếu kết quả chạy thử đầu-cuối ngày 5 (`S1-16`): số dòng phát, bảng đối soát E2E (`@tỷ giá VCB`), danh sách lỗi phát sinh để điền vào mục 6.1 và 6.3 của `docs/report.md`.

### 3.3. Chờ TV4 (`S1-11`, `S1-14`, `S1-15`, `S1-19`)
- **Chặn `S1-18` (phần Power BI & Refresh tự động):**
  - Thiếu file `.pbix` và ảnh chụp trang Merchant trên Power BI cho cả 3 cấp `day`/`month`/`year` khớp số liệu Gold CSV thật (`S1-11`, `S1-14`).
  - Thiếu minh chứng kết quả tự động làm mới Power BI từ Airflow hoặc xác nhận chốt phương án Scheduled Refresh + log kiểm tra (`S1-15`).
  - Thiếu xác nhận đối soát số liệu giữa TV3 (`merchant_totals.csv`) và TV4 (Power BI) trong buổi chạy thử `S1-16`.

---

## 4. Phạm vi ngoài sprint (chủ động để lại sau sprint theo bảng phân công)

- Các câu phân tích mở rộng `(*)` còn lại của đề HD10: **Q2** (liên hệ dân số/vị trí địa lý — cần dữ liệu ngoài) và **Q5–Q10** (phân tích chuỗi giao dịch liên tiếp, giá trị lớn, xu hướng fraud, ngày thường vs cuối tuần, user bất thường, đề xuất chi tiết) được xếp ngoài phạm vi cam kết của sprint 1 tuần (chỉ làm thêm nếu nhóm hoàn tất toàn bộ phần cam kết và còn dư thời gian).

---

## 5. Điều kiện hoàn tất 100% để gỡ WIP và chốt PR vào `main`

- [ ] Chạy pass `test_spark_batch_s1_10.py --with-hdfs` và `test_extended_analytics_s1_20.py` trên Docker.
- [ ] Chạy `aggregate_merchant_totals.py` trên Silver thật (`S1-09`), xác nhận idempotent + WebHDFS, điền hết `[TODO]` trong `docs/handoff-S1-12-gold.md`.
- [ ] (Nếu đưa `S1-20` vào báo cáo) Chạy `extended_analytics.py` trên Silver + Quarantine thật và điền kết quả Q1/Q3/Q4.
- [ ] Ghép đầy đủ log, ảnh và bảng đối soát E2E từ TV1, TV2, TV4 vào `docs/report.md`, xóa toàn bộ thẻ `[TODO]` và gỡ cảnh báo `BẢN NHÁP (WIP)`.
- [ ] Cả nhóm duyệt qua `docs/viva-script.md` trước khi bàn giao TV4 đóng gói nộp Moodle (`S1-19`).
