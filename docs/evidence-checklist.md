# Checklist Minh chứng Cần Thu thập cho Báo cáo (`S1-18`) & Đóng gói Moodle (`S1-19`)

- **Đầu mối tổng hợp báo cáo:** TV3 (`S1-18` / `SCRUM-21`, cập nhật Sprint 2 `SCRUM-33`)
- **Đầu mối đóng gói Moodle:** TV4 (`S1-19`)
- **Cập nhật lần cuối:** `2027-01-01` (UTC+7)
- **Thư mục đề xuất lưu ảnh/log:** `docs/evidence/` (chỉ commit ảnh PNG/JPG nhẹ và file `.txt`/`.log` đã rút gọn; **tuyệt đối không** commit `.env`, token, mật khẩu hay file CSV raw dung lượng lớn).

---

## 1. Minh chứng từ TV1 (`S1-01`, `S1-05`, `S1-06`, `S1-13`, `S1-16`, `S2-01`, `S2-03`)

- [x] **HDFS setup & Spark smoke test (`S1-06`):** Đã có trong `docs/handoff-S1-06-hdfs.md` (`13/12/2026`) và chạy lại pass ngày `30/12/2026` trong `tests/S1-17-run.md`.
- [x] **Docker stack (`S1-01`):** Log `docker compose` các service ở trạng thái `Up (healthy)` và `Safe mode is OFF` đã ghi nhận trong `tests/S1-17-run.md` (`30/12/2026`).
- [x] **Kafka POS Producer (`S1-05` — PR #6 & chạy lại `S1-17`):**
  - [x] Lệnh tạo topic, producer (`producer/pos_producer.py`) và unit test `9/9` pass (`tests/test_pos_producer.py`).
  - [x] Log chạy thật ngày `30/12/2026` (`tests/S1-17-run.md`): `acknowledged=13`, `PASS: 13 ordered UTF-8 JSON records match the source; partition=0 offsets=0..12`.
- [x] **Dữ liệu giả lập đa người dùng (`S2-01` / `SCRUM-25` — PR #13):**
  - [x] `data/sample/synthetic_pos_transactions.csv` (`54` dòng, `4` user), `synthetic_expected_results.json`, `S2-01-synthetic.md`, `tests/test_synthetic_data.py` (`4/4` pass), và replay Kafka 3.8.1 thật ngày `31/12/2026` (`offsets=0..53`).
- [x] **Airflow DAG (`S1-13` — PR #10 & chạy lại `S1-17`):**
  - [x] Log chạy scheduled run (`06:00 Asia/Ho_Chi_Minh`), manual rerun và ca lỗi FX chặn downstream tại `tests/S1-13-run.md` (`29/12/2026`) và `tests/S1-17-run.md` (`30/12/2026`).
  - [ ] Ảnh chụp Airflow Web UI (`http://localhost:8081`) sau khi TV4 gắn `S1-15` để chèn vào báo cáo/slide demo.
- [x] **Realtime Feed & Độ trễ Kafka (`S2-03` / `SCRUM-27` — PR #14):**
  - [x] `spark/streaming/live_stream.py`, `infra/live/{server.py, store.py, README.md}`, `tests/S2-03-run.md`, `tests/S2-03-latency.csv` (xác minh `31/12/2026`: `54/54` offsets, `min 867 ms`, `median 1,857 ms`, `p95 2,688 ms`, `max 5,222 ms`, outage recovery & replay-safe khớp Gold `48` GD / `69,625,000 VND`).
- [ ] **Chạy thử đầu-cuối (`S1-16` / `SCRUM-19` & `SCRUM-34`):**
  - Biên bản chạy thử E2E đầy đủ trên tập dữ liệu thật ở `/credit_card` (`CSV → Kafka → Streaming → HDFS → Batch → Airflow → Power BI` + luồng realtime Sprint 2).

---

## 2. Minh chứng từ TV2 (`S1-02`, `S1-07`, `S1-08`, `S1-09`, `S1-17`, `S2-02`, `S2-05`, `S2-07`)

- [x] **Schema & ca đối soát (`S1-02`, `S2-02` / `SCRUM-26`):** `schemas/README.md`, `schemas/*.schema.json` (gồm `transaction_results.schema.json` PR #12) và `schemas/acceptance_cases.json`.
- [x] **Tỷ giá USD/VND Vietcombank (`S1-07` — PR #7):** `4/4` unit test pass; xác minh lấy tỷ giá VCB thật `25,790 VND/USD` (`29/12/2026`) và `25,780 VND/USD` (`30/12/2026`), ca lỗi cả 2 nguồn + cache trống chặn thành công downstream.
- [x] **Spark Structured Streaming (`S1-08` PR #8, `S1-09` PR #9, `S2-02` PR #12):**
  - [x] Unit test pass; chạy lại Docker ngày `30/12/2026` (`tests/S1-17-run.md`): S1-08 `15` message (`13 SCHEMA_OK`, `1 INVALID_RECORD`, `1 MALFORMED_JSON`), S1-09 restart checkpoint `7→8` Silver và `6→7` Quarantine.
  - [ ] Ảnh chụp Spark UI (`http://localhost:8080`) / NameNode UI (`/credit_card/silver`, `/credit_card/quarantine`) trong buổi E2E `S1-16`.
- [x] **Xử lý lỗi chặn & chạy lại kiểm thử (`S1-17` / `SCRUM-20` — PR #11):** `4/4` lỗi môi trường (`E1–E4`) đã xử lý và pass `29/29` host unit test + toàn bộ test Spark/HDFS/Airflow (`tests/S1-17-run.md`).
- [ ] **Phân tích Q5 (`S2-05` / `SCRUM-29`) và Q7, Q9 (`S2-07` / `SCRUM-31`):**
  - Kết quả và bảng kiểm chứng Q5 (cửa sổ trượt 5 phút vs 3 phút theo `User`), Q7 (giờ × địa điểm) và Q9 (phân bố fraud & POS error theo User giữ cả hai cờ) trên cả `S2-01` và dữ liệu gốc.

---

## 3. Minh chứng từ TV3 (`S1-03`, `S1-10`, `S1-12`, `S1-18`, `S1-20`, `S2-06`, `S2-08`, `S2-09`)

- [x] **Dữ liệu mẫu & unit test (`S1-03` — PR #4):** `data/sample/*` và `tests/test_sample_data_s1_03.py` (4/4 pass).
- [x] **Spark Batch & kiểm chứng Docker HDFS + Spark (`S1-10` — PR #4, `S1-13`, `S1-17`, `S2-03`):**
  - [x] Chạy xác minh idempotent (`tests/S1-13-run.md`: `905`-byte CSV khớp 18/18 dòng), `test_spark_batch_s1_10.py --with-hdfs` đạt `ALL TESTS PASSED` (`tests/S1-17-run.md`), và đối soát Gold `48` GD / `69,625,000 VND` khi `live-api` outage (`tests/S2-03-run.md`).
- [x] **Phân tích Q2, Q6 (`S2-06` / `SCRUM-30`) & Q8 (`S2-08` / `SCRUM-32`):**
  - [x] Đã triển khai & push trên nhánh `feature/S2-06-S2-08-q2-q6-q8-analytics` (`27/27` unit test pass khớp `S2-01`); đã chạy thực nghiệm đầy đủ trên tập dữ liệu gốc `19,963` dòng và điền bảng vào `docs/report.md`.
- [x] **Phân tích Q1, Q3, Q4 & khung Q10 (`S1-20` / `SCRUM-23`, `S2-09` / `SCRUM-33`):**
  - [x] `spark/batch/extended_analytics.py` nâng cấp engine Python offline + phân tách baseline/cỡ mẫu `review_status`; pass unit test trên `S1-03` và `S2-01`; đã chạy thực nghiệm đầy đủ trên tập dữ liệu gốc `19,963` dòng và tích hợp độ trễ thật `S2-03` vào mục 7.10 Q10 & `docs/viva-script.md`.
- [ ] **Gold CSV thật trên tập Silver đầy đủ `19,362` dòng từ `S1-09` (`S1-12` / `S1-16`):**
  - Log chạy `aggregate_merchant_totals.py` 2 lần liên tiếp (idempotent) trên Silver thật và kết quả WebHDFS `op=OPEN`.
- [ ] **Hoàn thiện cuối cùng cho Q5/Q7/Q9 & độ trễ UI trong `docs/report.md` (`SCRUM-21`, `SCRUM-33` AC #5):**
  - Ghép kết quả Q5/Q7/Q9 từ TV2 và ảnh trước/sau + độ trễ UI dashboard realtime từ TV4, điền MSSV 4 thành viên, xóa `[TODO]` và gỡ WIP.

---

## 4. Minh chứng từ TV4 (`S1-04`, `S1-11`, `S1-14`, `S1-15`, `S1-19`, `S2-04`)

- [x] **Kiểm tra đường đọc HDFS, Gateway & Refresh API (`S1-04`):** Đã có đầy đủ bảng log ngày `17–18/12/2026` tại `powerbi/S1-04-access-check.md`.
- [ ] **Báo cáo Power BI mẫu (`S1-11`) & thật (`S1-14`):**
  - File `.pbix` trong `powerbi/`, ảnh chụp trang Merchant (`day`/`month`/`year`) khớp Gold CSV thật, và ảnh Power Query ép kiểu `merchant_name` là Text.
- [ ] **Tự động làm mới Power BI (`S1-15`):**
  - Ảnh chụp `Refresh history` trên Power BI Service hiển thị `Completed` sau khi DAG Airflow chạy, hoặc xác nhận Scheduled Refresh kèm ghi nhận giới hạn Service Principal.
- [ ] **Dashboard Realtime Sprint 2 (`S2-04` / `SCRUM-28`):**
  - Ảnh chụp trước và sau khi phát sinh giao dịch mới từ `http://127.0.0.1:8090/api/v1/summary`, kèm đo tổng độ trễ tới lúc hiển thị trên màn hình (xác nhận mục tiêu `≤ 5s`).
- [ ] **Đóng gói Moodle (`S1-19`):**
  - Kiểm tra không còn secret / `.env` / `data/raw/*.csv` lớn trong gói nộp; gắn tag release phiên bản chốt trên GitHub.
