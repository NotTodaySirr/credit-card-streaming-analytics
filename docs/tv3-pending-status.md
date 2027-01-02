# Trạng thái công việc & Các điểm còn dang dở — TV3 (`S1-12`, `S1-18`, `S1-20`, `S2-06`, `S2-08`, `S2-09`)

- **Nhánh hiện tại:** `feature/S1-12-S1-18-S1-20-docs-handoff-extended-analytics` (đã đồng bộ `origin/main` tới `f084207` gồm PR #11–#17: `S1-17`, `S2-02`, `S2-01`, `S2-03`, `S1-11`, `S2-05` Q5, `S2-07` Q7/Q9)
- **Nhánh Sprint 2 song song (đã sync `origin/main`, gỡ conflict `spark/batch/README.md`, sẵn sàng mở PR):** `feature/S2-06-S2-08-q2-q6-q8-analytics` (`SCRUM-30` Q2 & Q6, `SCRUM-32` Q8)
- **Cập nhật lần cuối:** `2027-01-02` (UTC+7)
- **Trạng thái chung:** **Hoàn tất 100% phần độc lập của TV3 + đã ghép đủ 10/10 câu Q1–Q10 và `S1-11` Power BI vào báo cáo.** Chỉ còn chờ các bàn giao cuối của TV4 (`S1-14` merge, `S1-15`, `S2-04`) và TV1 (`S1-16` E2E trên HDFS thật) cùng Họ tên/MSSV 4 thành viên để gỡ `WIP`.

---

## 1. Tổng hợp trạng thái toàn bộ task của TV3 (Sprint 1 + Sprint 2)

| Task / Jira | Trạng thái | Nhánh / Sản phẩm đã có | Ghi chú kiểm chứng |
| :--- | :---: | :--- | :--- |
| **`S1-03`** (`SCRUM-8`) | **Hoàn thành 100%** (PR #4) | `main`: `data/sample/*`, `tests/test_sample_data_s1_03.py` | 4/4 unit test pass; dùng làm mốc ở `S1-05`, `S1-11`, `S1-13`, `S1-17` |
| **`S1-10`** (`SCRUM-13`) | **Hoàn thành 100%** (PR #4) | `main`: `spark/batch/{contracts.py, aggregate_merchant_totals.py, generate_sample_silver_parquet.py}`, `tests/test_spark_batch_s1_10.py` | Pass `test_spark_batch_s1_10.py --with-hdfs` (`S1-17`), Airflow idempotent (`S1-13`), và đối soát Gold `48` GD khi `live-api` outage (`S2-03`) |
| **`S1-12`** (`SCRUM-15`) | **~85%** (pass mẫu, Airflow & `S2-03`) | Nhánh hiện tại: `docs/handoff-S1-12-gold.md` (đã cập nhật Option B Web connector WebHDFS theo `S1-14`) | Còn thiếu lượt chạy chốt trên Silver thật `19,362` dòng qua HDFS trong buổi E2E (`SCRUM-19`) & xác nhận WebHDFS `op=OPEN` từ Windows |
| **`S1-20`** (`SCRUM-23`) | **~95%** (xong code Q1/Q3/Q4 + kết quả tập gốc) | Nhánh hiện tại: `spark/batch/extended_analytics.py`, `tests/test_s1_20_expected_math.py`, `tests/test_extended_analytics_s1_20.py` | Pass toàn bộ unit test offline + đã chạy trên tập gốc `19,963` dòng; chờ chạy `test_extended_analytics_s1_20.py` trên cụm Spark trong buổi E2E (`SCRUM-19`) |
| **`S2-06`** (`SCRUM-30` — Q2 & Q6) | **Xong 100% (sẵn sàng mở PR sạch conflict)** | `feature/S2-06-S2-08-q2-q6-q8-analytics`: `q2_q6_city_large_analytics.py`, `us_city_geography_reference.csv`, `test_s2_06_q2_q6.py`, `docs/analytics-S2-06-q2-q6.md` | Đã sync `origin/main` (`f084207`), `39/39` unit test pass, đã điền số liệu tập gốc `19,963` dòng vào `docs/report.md` |
| **`S2-08`** (`SCRUM-32` — Q8) | **Xong 100% (sẵn sàng mở PR sạch conflict)** | `feature/S2-06-S2-08-q2-q6-q8-analytics`: `q8_weekday_weekend_analytics.py`, `test_s2_08_q8.py`, `test_spark_s2_06_s2_08.py`, `docs/analytics-S2-08-q8.md` | Đã sync `origin/main` (`f084207`), `39/39` unit test pass, đã điền số liệu tập gốc `19,963` dòng vào `docs/report.md` |
| **`S2-09`** (`SCRUM-33` — Q1/Q3/Q4/Q10 & tổng hợp Q1–Q10) | **~92%** (đủ 10/10 câu Q1–Q10 trên `S2-01` & tập gốc) | Nhánh hiện tại: `extended_analytics.py`, `docs/report.md` mục 7 (đã ghép Q5/Q7/Q9 của TV2 & độ trễ `S2-03` của TV1) | Chỉ còn chờ TV4 (`SCRUM-28` / `S2-04`) bổ sung ảnh trước/sau & độ trễ render UI của dashboard realtime vào Q10 |
| **`S1-18`** (`SCRUM-21` — Báo cáo cuối & Vấn đáp) | **Bản nháp (~96%)** | Nhánh hiện tại: `docs/report.md` (có bảng điền 4 thành viên), `docs/viva-script.md` (Sprint 1 + Sprint 2), `docs/evidence-checklist.md` | Đã ghép `S1-11` Power BI, `S1-17`, `S2-01`–`S2-03`, `S2-05`–`S2-08`; chỉ còn chờ `S1-14`/`S1-15`/`S2-04` (TV4), `S1-16` (TV1) và Họ tên/MSSV 4 thành viên |

---

## 2. Việc TV3 làm ngay & phần còn chờ cuối cùng trước hạn `21:00 03/01/2027`

1. **TV3 tự làm ngay:**
   - Mở PR merge nhánh `feature/S2-06-S2-08-q2-q6-q8-analytics` vào `main` (đã xử lý xong conflict `spark/batch/README.md`) để đóng **`SCRUM-30`** & **`SCRUM-32`**.
   - Điền **Họ tên + MSSV** 4 thành viên vào bảng đầu `docs/report.md`.
2. **Chờ đồng đội chốt nốt 2 đầu mục cuối:**
   - **TV4:** Merge PR `S1-14`, chốt `S1-15` (Airflow refresh / Scheduled refresh) và bàn giao ảnh trước/sau + độ trễ UI của `SCRUM-28` (`S2-04`).
   - **TV1:** Biên bản & bảng đối soát E2E trên Silver thật `19,362` dòng (`SCRUM-19` / `S1-16` & `SCRUM-34`).
3. **Bước chốt nộp (`S1-18` → `S1-19`):**
   - Ghép 2 đầu mục cuối trên vào `docs/report.md`, xóa toàn bộ `[TODO]`, gỡ cảnh báo `WIP`, mở PR merge `feature/S1-12-S1-18-S1-20-docs-handoff-extended-analytics` vào `main` và bàn giao TV4 đóng gói Moodle.
