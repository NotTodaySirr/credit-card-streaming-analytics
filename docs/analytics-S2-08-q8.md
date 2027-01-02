# SCRUM-32 (`[S2-08]`) — Q8: So sánh Giao dịch Ngày thường và Cuối tuần

- **Phụ trách:** TV3 (`vothang4105`)
- **Đầu vào:** Silver Parquet/CSV (`schemas/silver.schema.json`), bộ mẫu `SCRUM-25` (`data/sample/synthetic_pos_transactions.csv` — 4 ngày liên tiếp từ Thứ Sáu `01/01/2027` đến Thứ Hai `04/01/2027`).
- **Mã nguồn:** `spark/batch/q8_weekday_weekend_analytics.py`
- **Kiểm thử:** `tests/test_s2_08_q8.py` (6/6 pass offline) & `tests/test_spark_s2_06_s2_08.py` (kiểm tra đồng nhất PySpark 3.5.4).
- **Bàn giao cho:** `SCRUM-33` (Q10), `SCRUM-21` (báo cáo `S1-18`) và kịch bản demo cuối.

---

## 1. Phương pháp phân nhóm & Quy tắc xử lý biên

- **Phân loại theo ngày giao dịch gốc (`transaction_date`, `dd/MM/yyyy`):**
  - **`weekday` (Ngày thường):** Thứ Hai đến Thứ Sáu (`ISO weekday 1..5`).
  - **`weekend` (Cuối tuần):** Thứ Bảy và Chủ nhật (`ISO weekday 6..7`).
  - Đã kiểm thử ranh giới `01/01/2027 23:59:59` (Thứ Sáu → `weekday`), `02/01/2027 00:00:00` (Thứ Bảy → `weekend`), `03/01/2027 23:59:59` (Chủ nhật → `weekend`), `04/01/2027 00:00:00` (Thứ Hai → `weekday`).
- **Xử lý hoàn trả, fraud & lỗi POS:**
  - Giao dịch hoàn trả hợp lệ trong Silver (số âm, vd. `$-25.00 = -625,000 VND` ngày Thứ Hai) được **giữ nguyên dấu** khi cộng tổng VND ròng và tính là `1` giao dịch thành công.
  - Giao dịch `FRAUD` và `POS_ERROR` đã bị loại khỏi Silver.
- **Quy tắc xử lý ngày thiếu dữ liệu (`missing_day_policy`):**
  - `observed_days = COUNT(DISTINCT transaction_date)` là số ngày **thực sự có dữ liệu quan sát** trong từng nhóm.
  - `calendar_days_in_span` và `missing_calendar_days` được xuất song song để minh bạch độ phủ lịch trong kỳ `[period_start_date, period_end_date]`.
  - **Không bao giờ tự coi ngày thiếu dữ liệu là ngày có `0` giao dịch:** `avg_tx_per_observed_day` và `avg_vnd_per_observed_day` luôn chia cho `observed_days` để tránh làm méo trung bình khi có ngày hệ thống chưa phát/chưa thu thập dữ liệu.
- **Chống chia cho `0` & kỳ chỉ có 1 nhóm:**
  - Nếu một nhóm có `observed_days = 0`, cột trung bình trả về rỗng (`None`) và `comparison_status` ghi rõ `MISSING_WEEKDAY` / `MISSING_WEEKEND` / `EMPTY_PERIOD`.
  - Tỷ lệ chênh lệch `%` (`(weekend − weekday) / weekday × 100`) chỉ tính khi cả 2 nhóm đều có dữ liệu **và** mốc `weekday > 0`; nếu mốc `<= 0` thì chỉ giữ chênh lệch tuyệt đối và để trống tỷ lệ `%`.

---

## 2. Kết quả đối chiếu trên bộ `S2-01` (`2027-01-01` → `2027-01-04`, @ `25,000 VND/USD`)

### 2.1. Bảng chỉ số 2 nhóm (`q8_weekday_vs_weekend.csv`)

| Nhóm ngày | Số ngày quan sát | Số ngày lịch trong kỳ | Ngày thiếu | Tổng lượt thành công | Tổng VND ròng | TB lượt / ngày | TB VND / ngày | TB VND / giao dịch | Tỷ trọng lượt | Tỷ trọng VND |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`weekday`** (T6 `01/01` + T2 `04/01`) | 2 | 2 | 0 | **21** | **6,625,000** | 10.50 | 3,312,500.00 | 315,476.19 | 44.68% | 9.55% |
| **`weekend`** (T7 `02/01` + CN `03/01`) | 2 | 2 | 0 | **26** | **62,750,000** | 13.00 | 31,375,000.00 | 2,413,461.54 | 55.32% | 90.45% |
| **Tổng đối soát Silver** | **4** | **4** | **0** | **47** | **69,375,000** | — | — | — | **100.00%** | **100.00%** |

### 2.2. Chênh lệch Cuối tuần so với Ngày thường (`q8_comparison_summary.csv`)

| Chỉ số | Ngày thường (`weekday`) | Cuối tuần (`weekend`) | Chênh lệch tuyệt đối (`weekend − weekday`) | Tỷ lệ chênh lệch (`%`) |
| :--- | ---: | ---: | ---: | ---: |
| Tổng lượt thành công | 21 | 26 | **+5** | **+23.81%** |
| Trung bình lượt / ngày | 10.50 | 13.00 | **+2.50** | **+23.81%** |
| Tổng giá trị ròng (VND) | 6,625,000 | 62,750,000 | **+56,125,000** | **+847.17%** |
| Trung bình VND / ngày | 3,312,500.00 | 31,375,000.00 | **+28,062,500.00** | **+847.17%** |
| Trung bình VND / giao dịch | 315,476.19 | 2,413,461.54 | **+2,097,985.35** | **+665.02%** |

```mermaid
xychart-beta
    title "Q8 — Trung bình giá trị giao dịch mỗi ngày quan sát (triệu VND, S2-01)"
    x-axis ["Ngày thường (T6, T2)", "Cuối tuần (T7, CN)"]
    y-axis "Triệu VND / ngày" 0 --> 35
    bar [3.31, 31.38]
```

- **Đối chiếu Silver:** `21 + 26 = 47` lượt và `6,625,000 + 62,750,000 = 69,375,000 VND` — khớp **100%** với `data/sample/synthetic_expected_results.json` (`265 USD` ngày thường và `2,510 USD` cuối tuần).

---

## 3. Nhận xét, Giới hạn & Bằng chứng cập nhật khi có giao dịch mới

- **Nhận xét (trên mẫu `S2-01`):**
  - Về **tần suất**, cuối tuần cao hơn ngày thường `+23.81%` (`13.00` vs `10.50` lượt/ngày).
  - Về **giá trị**, cuối tuần cao gấp gần **9.5 lần** ngày thường (`+847.17%`), chủ yếu do 2 giao dịch mua giá trị lớn (`$1,000` Thứ Bảy & `$1,200` Chủ nhật, tổng `55,000,000 VND`) rơi vào cuối tuần, trong khi ngày Thứ Hai có thêm 1 giao dịch hoàn trả (`-625,000 VND`). Nếu bỏ 2 giao dịch lớn đó, giá trị cuối tuần còn `7,750,000 VND` (`3,875,000 VND/ngày`), chỉ cao hơn ngày thường khoảng `17%`.
- **Giới hạn mẫu:** Kỳ quan sát `S2-01` chỉ gồm `4` ngày giả lập (`2` ngày thường, `2` ngày cuối tuần), chưa đủ đại diện cho chu kỳ tháng/năm hoặc mùa vụ thực tế; không nên ngoại suy hành vi tiêu dùng chung nếu chưa chạy lại trên dữ liệu dài ngày hơn.
- **Kiểm chứng các ca biên & cập nhật tăng dần (`tests/test_s2_08_q8.py` — 6/6 PASS):**
  - `test_friday_saturday_sunday_monday_boundary_and_refund`: kiểm đúng 4 mốc ranh giới T6/T7/CN/T2 + hoàn trả âm.
  - `test_missing_calendar_days_are_not_counted_as_zero_tx_days`: với dữ liệu ngày `01/01` và `08/01` (4 ngày thường trống ở giữa), `avg_tx_per_observed_day` chia đúng cho `2` ngày quan sát (`1.50`), **không** chia cho `6`.
  - `test_single_group_period_and_zero_baseline_never_divide_by_zero`: kiểm kỳ chỉ có `weekday`, kỳ `weekday = 0 VND` (mua + hoàn trả bằng nhau) và kỳ rỗng — không phát sinh lỗi chia cho `0`.
  - `test_incremental_update_and_idempotent_csv_export`: thêm `1` giao dịch Chủ nhật `+10,000,000 VND` và `1` giao dịch Thứ Ba `05/01/2027` `+3,375,000 VND` → `weekday` tự tăng lên `3` ngày quan sát (`22` lượt, `10,000,000 VND`), `weekend` giữ `2` ngày (`27` lượt, `72,750,000 VND`), tổng khớp Silver `49` lượt (`82,750,000 VND`), xuất CSV 2 lần giống hệt nhau.

```powershell
# Chạy kiểm thử tự động SCRUM-32 (offline, không cần Docker)
python -m unittest tests/test_s2_08_q8.py -v

# Chạy xuất 2 file CSV trên S2-01
python spark/batch/q8_weekday_weekend_analytics.py --engine python --silver-path data/sample/synthetic_pos_transactions.csv --input-format pos_csv --fx-rate 25000 --output-dir tmp/s2_08_out

# Chạy trên cụm Docker Spark + HDFS
docker exec odap-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/batch/q8_weekday_weekend_analytics.py --engine spark
```
