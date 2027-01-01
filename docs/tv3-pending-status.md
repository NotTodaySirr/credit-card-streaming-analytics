# Trạng thái công việc & Các điểm còn dang dở — TV3 (`S1-12`, `S1-18`, `S1-20`, `S2-06`, `S2-08`, `S2-09`)

- **Nhánh hiện tại:** `feature/S1-12-S1-18-S1-20-docs-handoff-extended-analytics` (đã đồng bộ `origin/main` tới `f7bfea5` gồm PR #11 `S1-17`, PR #12 `S2-02`, PR #13 `S2-01`, PR #14 `S2-03`)
- **Nhánh Sprint 2 song song (đã push, sẵn sàng mở PR):** `feature/S2-06-S2-08-q2-q6-q8-analytics` (`SCRUM-30` Q2 & Q6, `SCRUM-32` Q8)
- **Cập nhật lần cuối:** `2027-01-01` (UTC+7)
- **Trạng thái chung:** **Hoàn tất 100% phần độc lập của TV3** — đã kiểm chứng offline trên cả `S2-01` (54 dòng) lẫn **tập dữ liệu gốc `19,963` dòng** cho toàn bộ Q1, Q2, Q3, Q4, Q6, Q8, tích hợp số liệu độ trễ thật `S2-03` vào Q10 và cập nhật kịch bản vấn đáp Sprint 2. Các mục `[TODO]` còn lại chỉ chờ bàn giao của đồng đội (`SCRUM-14/17/18/19`, `SCRUM-28/29/31`) và MSSV 4 thành viên.

---

## 1. Tổng hợp trạng thái toàn bộ task của TV3 (Sprint 1 + Sprint 2)

| Task / Jira | Trạng thái | Nhánh / Sản phẩm đã có | Ghi chú kiểm chứng |
| :--- | :---: | :--- | :--- |
| **`S1-03`** (`SCRUM-8`) | **Hoàn thành 100%** (PR #4) | `main`: `data/sample/*`, `tests/test_sample_data_s1_03.py` | 4/4 unit test pass; dùng làm mốc ở `S1-05`, `S1-13`, `S1-17` |
| **`S1-10`** (`SCRUM-13`) | **Hoàn thành 100%** (PR #4) | `main`: `spark/batch/{contracts.py, aggregate_merchant_totals.py, generate_sample_silver_parquet.py}`, `tests/test_spark_batch_s1_10.py` | Pass `test_spark_batch_s1_10.py --with-hdfs` (`S1-17`), Airflow idempotent (`S1-13`), và đối soát Gold `48` GD khi `live-api` outage (`S2-03`) |
| **`S1-12`** (`SCRUM-15`) | **~80%** (pass mẫu, Airflow & `S2-03`) | Nhánh hiện tại: `docs/handoff-S1-12-gold.md` | Còn thiếu lượt chạy chốt trên Silver thật `19,362` dòng qua HDFS trong buổi E2E (`SCRUM-19`) & xác nhận WebHDFS `op=OPEN` từ Windows |
| **`S1-20`** (`SCRUM-23`) | **~95%** (xong code Q1/Q3/Q4 + kết quả tập gốc) | Nhánh hiện tại: `spark/batch/extended_analytics.py`, `tests/test_s1_20_expected_math.py`, `tests/test_extended_analytics_s1_20.py` | Pass toàn bộ unit test offline + đã chạy trên tập gốc `19,963` dòng; chờ chạy `test_extended_analytics_s1_20.py` & job trên HDFS trong buổi E2E (`SCRUM-19`) |
| **`S2-06`** (`SCRUM-30` — Q2 & Q6) | **Xong 100% phần độc lập (chờ mở PR)** | `feature/S2-06-S2-08-q2-q6-q8-analytics`: `spark/batch/q2_q6_city_large_analytics.py`, `data/sample/us_city_geography_reference.csv`, `tests/test_s2_06_q2_q6.py`, `docs/analytics-S2-06-q2-q6.md` | Khớp 100% `S2-01` & đã chạy thực nghiệm tập gốc `19,963` dòng (`La Verne` #1 `54.68%`, `ONLINE` `9.11%`; `P95 = 4.36M` / `17.79%`, `P99 = 10.66M` / `7.75%`) |
| **`S2-08`** (`SCRUM-32` — Q8) | **Xong 100% phần độc lập (chờ mở PR)** | `feature/S2-06-S2-08-q2-q6-q8-analytics`: `spark/batch/q8_weekday_weekend_analytics.py`, `tests/test_s2_08_q8.py`, `tests/test_spark_s2_06_s2_08.py`, `docs/analytics-S2-08-q8.md` | Khớp 100% `S2-01` & đã chạy thực nghiệm tập gốc (`4,446` vs `1,780` ngày quan sát: `+1.94%` GD/ngày, `+0.76%` VNĐ/ngày cuối tuần) |
| **`S2-09`** (`SCRUM-33` — Q1, Q3, Q4, Q10 & tổng hợp Q1–Q10) | **~85%** (xong Q1/Q2/Q3/Q4/Q6/Q8 tập gốc + Q10 với `S2-03`) | Nhánh hiện tại: `spark/batch/extended_analytics.py`, `docs/report.md` mục 7 | Còn chờ TV2 (`SCRUM-29` Q5, `SCRUM-31` Q7/Q9) và TV4 (`SCRUM-28` ảnh trước/sau & độ trễ render dashboard realtime) |
| **`S1-18`** (`SCRUM-21` — Báo cáo cuối & Vấn đáp) | **Bản nháp (~95%)** | Nhánh hiện tại: `docs/report.md`, `docs/viva-script.md`, `docs/evidence-checklist.md` | Đã tích hợp `S1-17`, `S2-01`, `S2-02`, `S2-03`, toàn bộ kết quả tập gốc Q1/Q2/Q3/Q4/Q6/Q8 và vấn đáp Sprint 2; chỉ còn chờ Power BI (`S1-11/14/15`), E2E (`S1-16`), Q5/Q7/Q9, Dashboard Realtime (`S2-04`) và MSSV |

---

## 2. Các điểm còn dang dở cần hoàn tất trước khi chốt bản cuối

### 2.1. Thao tác TV3 làm ngay trên GitHub & thông tin hành chính
- Mở PR merge nhánh `feature/S2-06-S2-08-q2-q6-q8-analytics` vào `main` để đóng `SCRUM-30` & `SCRUM-32`.
- Dòng 10 của `docs/report.md`: điền **MSSV** (và họ tên đầy đủ) của 4 thành viên (`TV1: Tuan Vo`, `TV2: Võ Quốc Triệu`, `TV3: vothang4105`, `TV4: Vinh Khánh`).

### 2.2. Chờ bàn giao từ các thành viên khác
- **TV1 (`SCRUM-19` / `S1-16`):** Biên bản & log đối soát E2E trên Silver thật `19,362` dòng qua HDFS (`aggregate_merchant_totals.py` 2 lần idempotent + WebHDFS `op=OPEN`).
- **TV2 (`SCRUM-29` / `S2-05`, `SCRUM-31` / `S2-07`):** Kết quả & bảng kiểm chứng Q5, Q7, Q9 trên `S2-01` và tập dữ liệu gốc.
- **TV4 (`SCRUM-14/17/18` / `S1-11`, `S1-14`, `S1-15`, `SCRUM-28` / `S2-04`):** File `powerbi/*.pbix`, ảnh Power BI khớp Gold thật, minh chứng `S1-15` (Refresh history / Scheduled Refresh), và ảnh trước/sau + đo độ trễ UI của dashboard realtime (`SCRUM-28`).

---

## 3. Checklist gỡ WIP & chốt bản nộp cuối
- [x] `S1-03` & `S1-10` đã merge `main` và pass toàn bộ trên Docker Spark + HDFS + Airflow (`S1-13`, `S1-17`, `S2-03`).
- [x] `SCRUM-30` (`S2-06` Q2/Q6) & `SCRUM-32` (`S2-08` Q8) đã hoàn tất, push trên nhánh riêng và chạy thực nghiệm trên tập gốc `19,963` dòng.
- [x] `SCRUM-23` (`S1-20`) & phần Q1/Q3/Q4/Q10 (`S2-03`) của `SCRUM-33` đã hoàn tất trên cả `S2-01` lẫn tập gốc `19,963` dòng.
- [x] `docs/viva-script.md` đã nâng cấp đầy đủ kịch bản demo & vấn đáp cho cả Sprint 1 và Sprint 2.
- [ ] Mở PR & merge nhánh `feature/S2-06-S2-08-q2-q6-q8-analytics` vào `main`.
- [ ] Điền MSSV 4 thành viên vào `docs/report.md`.
- [ ] Ghép log E2E thật (`SCRUM-19`), kết quả Q5/Q7/Q9 (TV2), Power BI & dashboard realtime (TV4) vào `docs/report.md`, xóa toàn bộ `[TODO]` và gỡ `WIP`.
- [ ] Cả nhóm duyệt `docs/viva-script.md` trước khi bàn giao TV4 đóng gói Moodle (`S1-19`).
