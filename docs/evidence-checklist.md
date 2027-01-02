# Checklist Minh chứng Cần Thu thập cho Báo cáo (`S1-18`) & Đóng gói Moodle (`S1-19`)

- **Đầu mối tổng hợp báo cáo:** TV3 (`S1-18` / `SCRUM-21`, cập nhật Sprint 2 `SCRUM-33`)
- **Đầu mối đóng gói Moodle:** TV4 (`S1-19`)
- **Cập nhật lần cuối:** `2027-01-02` (UTC+7)
- **Thư mục đề xuất lưu ảnh/log:** `docs/evidence/` (chỉ commit ảnh PNG/JPG nhẹ và file `.txt`/`.log` đã rút gọn; **tuyệt đối không** commit `.env`, token, mật khẩu hay file CSV raw dung lượng lớn).

---

## 1. Minh chứng từ TV1 (`S1-01`, `S1-05`, `S1-06`, `S1-13`, `S1-16`, `S2-01`, `S2-03`)

- [x] **HDFS setup & Spark smoke test (`S1-06`):** `docs/handoff-S1-06-hdfs.md` (`13/12/2026`) và chạy lại pass ngày `30/12/2026` (`tests/S1-17-run.md`).
- [x] **Docker stack (`S1-01`):** Log `docker compose` các service `Up (healthy)` và `Safe mode is OFF` (`tests/S1-17-run.md`).
- [x] **Kafka POS Producer (`S1-05` — PR #6 & `S1-17`):** `9/9` unit test pass + log thật `acknowledged=13`, `partition=0 offsets=0..12`.
- [x] **Dữ liệu giả lập đa người dùng (`S2-01` / `SCRUM-25` — PR #13):** `54` dòng / `4` user + replay Kafka 3.8.1 thật `offsets=0..53`.
- [x] **Airflow DAG (`S1-13` — PR #10 & `S1-17`):** Log scheduled (`06:00 +07`), manual rerun và ca lỗi FX chặn downstream (`tests/S1-13-run.md`, `tests/S1-17-run.md`).
- [x] **Realtime Feed & Độ trễ Kafka (`S2-03` / `SCRUM-27` — PR #14):** `tests/S2-03-run.md`, `tests/S2-03-latency.csv` (`54/54` offsets, `min 867 ms`, `median 1,857 ms`, `p95 2,688 ms`, `max 5,222 ms`, outage recovery & replay-safe khớp Gold `48` GD / `69,625,000 VND`).
- [ ] **Chạy thử đầu-cuối (`S1-16` / `SCRUM-19` & `SCRUM-34`):** Biên bản E2E đầy đủ trên dữ liệu thật ở `/credit_card` (và ảnh chụp Airflow UI sau khi TV4 gắn `S1-15`).

---

## 2. Minh chứng từ TV2 (`S1-02`, `S1-07`, `S1-08`, `S1-09`, `S1-17`, `S2-02`, `S2-05`, `S2-07`)

- [x] **Schema & ca đối soát (`S1-02`, `S2-02` PR #12 & #17):** `schemas/README.md`, `schemas/*.schema.json` (gồm `transaction_results.schema.json` 18 cột) và `schemas/acceptance_cases.json`.
- [x] **Tỷ giá USD/VND Vietcombank (`S1-07` — PR #7):** `4/4` unit test pass; tỷ giá VCB thật `25,790 VND/USD` (`29/12/2026`) và `25,780 VND/USD` (`30/12/2026`); ca mất cả 2 nguồn + cache trống chặn downstream.
- [x] **Spark Structured Streaming (`S1-08` PR #8, `S1-09` PR #9, `S2-02` PR #12 & #17):** Unit test pass; `S1-08` `15` message; `S1-09` restart checkpoint `7→8` Silver và `6→7` Quarantine (`tests/S1-17-run.md` và `check_s109_restart.py` pass với schema 18 cột ngày `02/01/2027`).
- [x] **Xử lý lỗi chặn & chạy lại kiểm thử (`S1-17` — PR #11):** `4/4` lỗi môi trường (`E1–E4`) đã xử lý, `29/29` host unit test + Spark/HDFS/Airflow pass.
- [x] **Phân tích Q5 (`S2-05` / `SCRUM-29`) và Q7, Q9 (`S2-07` / `SCRUM-31` — PR #16 & #17):** `8/8` test Spark 3.5.4 pass (`tests/test_spark_s205_s207.py`), đầy đủ bảng kiểm chứng `S2-01` và kết quả tập gốc `19,963` dòng tại `docs/analytics-S2-05-S2-07.md` (đã ghép vào `docs/report.md`).

---

## 3. Minh chứng từ TV3 (`S1-03`, `S1-10`, `S1-12`, `S1-18`, `S1-20`, `S2-06`, `S2-08`, `S2-09`)

- [x] **Dữ liệu mẫu & unit test (`S1-03` — PR #4):** `data/sample/*` và `tests/test_sample_data_s1_03.py` (4/4 pass).
- [x] **Spark Batch & kiểm chứng Docker HDFS + Spark (`S1-10` — PR #4, `S1-13`, `S1-17`, `S2-03`):** Pass idempotent (`905`-byte CSV khớp 18/18 dòng), `test_spark_batch_s1_10.py --with-hdfs` (`ALL TESTS PASSED`), và đối soát Gold `48` GD / `69,625,000 VND` khi `live-api` outage.
- [x] **Phân tích Q2, Q6 (`S2-06` / `SCRUM-30`) & Q8 (`S2-08` / `SCRUM-32`):** Nhánh `feature/S2-06-S2-08-q2-q6-q8-analytics` đã đồng bộ `origin/main` (gỡ conflict `spark/batch/README.md`, `39/39` unit test pass), sẵn sàng mở PR merge `main`; đã chạy thực nghiệm tập gốc `19,963` dòng.
- [x] **Phân tích Q1, Q3, Q4 & tổng hợp trọn bộ Q1–Q10 (`S1-20` / `SCRUM-23`, `S2-09` / `SCRUM-33`):** Đủ **10/10 câu Q1–Q10** trên cả `S2-01` lẫn tập gốc `19,963` dòng trong `docs/report.md`, tích hợp độ trễ thật `S2-03`, `S1-11` Power BI, khung điền 4 thành viên & `docs/viva-script.md` Sprint 2.
- [ ] **Gold CSV thật trên tập Silver đầy đủ `19,362` dòng từ `S1-09` (`S1-12` / `S1-16`):** Log chạy `aggregate_merchant_totals.py` 2 lần liên tiếp (idempotent) trên Silver thật và WebHDFS `op=OPEN`.
- [ ] **Hoàn thiện chốt bản nộp cuối (`S1-18`):** Điền Họ tên & MSSV 4 thành viên, ghép kết quả cuối từ TV4 (`S1-14`, `S1-15`, `S2-04`) và TV1 (`S1-16`), xóa `[TODO]` và gỡ WIP.

---

## 4. Minh chứng từ TV4 (`S1-04`, `S1-11`, `S1-14`, `S1-15`, `S1-19`, `S2-04`)

- [x] **Kiểm tra đường đọc HDFS, Gateway & Refresh API (`S1-04`):** `powerbi/S1-04-access-check.md` (`17–18/12/2026`).
- [x] **Báo cáo Power BI mẫu (`S1-11` — PR #15):** `powerbi/S1-11-merchant-gold-report.pbix`, `powerbi/S1-11-report-build.md`, 3 ảnh `S1-11-{day,month,year}.png` khớp `10,084,500 VND` & `8` GD.
- [ ] **Kết nối HDFS Gold thật (`S1-14`):** Nhánh `feature/S1-14-powerbi-hdfs-gold` đã push (Web connector + WebHDFS + gateway `odap-gw-laptop`, ảnh `S1-14-refresh-history.png` & `S1-14-refresh-test-report.png`); chờ merge PR & đối soát trên Gold thật từ `S1-12`.
- [ ] **Tự động làm mới Power BI (`S1-15`):** Gắn vào Airflow DAG `refresh_powerbi_dataset` (hoặc ghi nhận Scheduled Refresh chính thức kèm ảnh `Refresh history`).
- [ ] **Dashboard Realtime Sprint 2 (`S2-04` / `SCRUM-28`):** Ảnh trước/sau khi phát sinh giao dịch mới từ `127.0.0.1:8090/api/v1/summary`, kèm đo tổng độ trễ tới màn hình UI (`≤ 5s`).
- [ ] **Đóng gói Moodle (`S1-19`):** Kiểm tra sạch secret / `.env` / `data/raw/*.csv`, gắn tag release trên GitHub.
