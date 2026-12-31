# SCRUM-30 (`[S2-06]`) — Q2 (Xếp hạng thành phố & Địa lý) & Q6 (Giao dịch giá trị lớn)

- **Phụ trách:** TV3 (`vothang4105`)
- **Đầu vào:** Silver Parquet/CSV (`schemas/silver.schema.json`), bộ mẫu nhiều người dùng `SCRUM-25` (`data/sample/synthetic_pos_transactions.csv` — 54 bản ghi, 47 Silver ở tỷ giá kiểm thử `25,000 VND/USD`), bảng tham chiếu địa lý `data/sample/us_city_geography_reference.csv`.
- **Mã nguồn:** `spark/batch/q2_q6_city_large_analytics.py`
- **Kiểm thử:** `tests/test_s2_06_q2_q6.py` (5/5 pass offline) & `tests/test_spark_s2_06_s2_08.py` (kiểm tra đồng nhất PySpark 3.5.4).
- **Bàn giao cho:** `SCRUM-33` (tổng hợp Q10) và `SCRUM-21` (báo cáo cuối kỳ `S1-18`).

---

## 1. Q2 — Thành phố có tổng giá trị giao dịch cao nhất & Liên hệ dân số / vị trí

### 1.1. Quy tắc tính toán & xử lý đồng hạng
- **Nguồn & kỳ phân tích:** Dùng giao dịch thành công trong Silver (`Is Fraud? = No`, `Errors?` rỗng), ngày giờ gốc `transaction_date` (`dd/MM/yyyy`). Kỳ kiểm thử mẫu `S2-01`: `2027-01-01` đến `2027-01-04` (đơn vị tiền tệ: **VND**, tỷ giá kiểm thử `25,000 VND/USD`).
- **Tổng VND ròng:** `SUM(amount_vnd)`, **giữ nguyên số âm** của giao dịch hoàn trả (refund).
- **Tách kênh `ONLINE`:** Các giao dịch có `Merchant City = ONLINE` được tách sang `channel_type = ONLINE`, **không cấp `city_rank`** và không tính vào bảng xếp hạng thành phố vật lý.
- **Xử lý đồng hạng (`tie_policy`):** Dùng `DENSE_RANK()` theo `total_amount_vnd DESC` (các thành phố cùng tổng VND nhận cùng hạng, hạng kế tiếp không bị nhảy số; khi sắp xếp hiển thị, ưu tiên phụ theo `transaction_count DESC`, sau đó `merchant_city ASC`).

### 1.2. Kết quả trên bộ kiểm thử `S2-01` (`synthetic_pos_transactions.csv` @ `25,000 VND/USD`)

| Kênh | Hạng | Thành phố | Tổng VND ròng | Số GD | Tỷ trọng toàn Silver | Tỷ trọng vật lý | Bang / Vùng Census | Dân số (2020) | VND / người | Khớp địa lý |
| :---: | :---: | :--- | ---: | ---: | ---: | ---: | :--- | ---: | ---: | :---: |
| `PHYSICAL` | **1** | **Miami** | **63,375,000** | 21 | 91.35% | 93.03% | FL · South | 442,241 | 143.30 | `true` |
| `PHYSICAL` | **2** | **Seattle** | **4,750,000** | 22 | 6.85% | 6.97% | WA · West | 737,015 | 6.44 | `true` |
| `ONLINE` | — | **ONLINE** | **1,250,000** | 4 | 1.80% | — | — | — | — | `false` |
| **Đối soát** | | **Tổng cộng** | **69,375,000** | **47** | **100.00%** | **100.00%** | **2/2 TP vật lý khớp** | | | **100.00%** |

```mermaid
xychart-beta
    title "Q2 — Tổng giá trị giao dịch ròng theo thành phố/kênh (triệu VND, S2-01 @25,000)"
    x-axis ["Miami (FL)", "Seattle (WA)", "ONLINE"]
    y-axis "Triệu VND" 0 --> 70
    bar [63.38, 4.75, 1.25]
```

- **Đối chiếu Silver:** `63,375,000 + 4,750,000 + 1,250,000 = 69,375,000 VND` và `21 + 22 + 4 = 47` giao dịch — khớp **100%** với `data/sample/synthetic_expected_results.json`.
- **Lưu ý về `Austin`:** Thành phố `Austin` có 1 giao dịch duy nhất trong CSV nhưng là `FRAUD`, nên bị loại khỏi Silver và **không** xuất hiện trong xếp hạng giao dịch thành công Q2.

### 1.3. Liên hệ dân số / vị trí, tỷ lệ ghép & giới hạn
- **Nguồn địa lý:** `data/sample/us_city_geography_reference.csv` lấy từ **U.S. Census Bureau — 2020 Decennial Census** (riêng `Mira Loma, CA` trong mẫu `S1-03` ghi rõ mốc `2010 Census CDP` vì đã sáp nhập vào Jurupa Valley năm 2011) kết hợp phân vùng chuẩn **U.S. Census Regions/Divisions**.
- **Tỷ lệ ghép được (Match Rate):**
  - Trên tập `S2-01`: **2/2 thành phố vật lý (`100.00%`)** và **68,125,000 / 68,125,000 VND (`100.00%`)** khớp bảng tham chiếu.
  - Trường hợp chạy trên tập lớn có thành phố mới ngoài bảng tham chiếu: hệ thống vẫn giữ nguyên thành phố đó trong bảng xếp hạng với `geo_matched = false` và tự tính lại `geo_city_match_rate_pct` / `geo_vnd_match_rate_pct` trong `q2_geo_coverage.csv`.
- **Nhận xét & giới hạn (tránh suy luận nhân quả):**
  - Trên mẫu giả lập `S2-01`, **Miami** (dân số `442,241`, vùng South) dẫn đầu về tổng giá trị (`63.375M VND`, chiếm `93.03%` giá trị vật lý) dù dân số nhỏ hơn **Seattle** (`737,015`, vùng West, `4.75M VND`, `22` giao dịch — nhiều hơn về số lượt!).
  - **Cảnh báo:** Chênh lệch này phát sinh do kịch bản sinh dữ liệu giả lập chủ đích đặt 2 giao dịch mua lớn (`$1,000` và `$1,200`) tại Miami và 1 hoàn trả (`-$25`) tại Miami, **không được suy luận nhân quả** rằng dân số nhỏ hơn hoặc vùng South dẫn đến chi tiêu thẻ cao hơn ngoài đời thực.

---

## 2. Q6 — Giao dịch giá trị lớn xảy ra vào thời điểm nào và ở đâu?

### 2.1. Ngưỡng giá trị lớn & quy tắc biên
- **Tập tính ngưỡng:** Chỉ xét **khoản mua dương hợp lệ trong Silver** (`amount_vnd > 0`).
  - Giao dịch hoàn trả/không dương (`amount_vnd <= 0`, vd. `$-25.00 = -625,000 VND`) được tách riêng sang `refund_or_nonpositive_count` / `refund_or_nonpositive_vnd`, **tuyệt đối không** tính là giao dịch giá trị lớn (kể cả khi trị tuyệt đối rất lớn như `-50,000,000 VND`).
  - Giao dịch `FRAUD` và `POS_ERROR` đã bị loại ở tầng Silver.
- **Chế độ ngưỡng hỗ trợ:**
  1. **Mặc định trên dữ liệu thật (`--q6-threshold-mode p95`):** `PERCENTILE_CONT(0.95)` trên `amount_vnd > 0` (làm tròn `HALF_UP` đến đồng; khớp hàm `percentile(col, 0.95)` của Spark SQL).
     - *Kiểm tra tay trên `sample_silver.csv` (7 khoản mua dương: `25k, 772.5k, 962k, 1,347.75k, 3,008.5k, 3,091.5k, 3,352.25k`):* `pos = 0.95 × 6 = 5.7` → `3,091,500 + 0.7 × (3,352,250 − 3,091,500) = 3,274,025 VND` → đúng `1` giao dịch đạt (`3,352,250 VND` tại `La Verne`, giờ `06`).
     - *Lưu ý đồng hạng trên tập giả lập rời rạc:* Trên `S2-01` có 46 khoản mua dương nhưng `$20` (`500,000 VND`) lặp lại tới 21 lần nên `P95 = 500,000 VND`. Vì vậy khi kiểm chứng kịch bản `S2-01`, dùng thêm chế độ ngưỡng cố định khớp `S2-01-synthetic.md`.
  2. **Ngưỡng cố định theo bài toán/kiểm thử (`--q6-threshold-mode fixed --q6-threshold-vnd 12500000`):** tương ứng mốc `500 USD @ 25,000 VND/USD` của `S2-01-synthetic.md`.
- **Quy tắc bằng ngưỡng:** `amount_vnd >= threshold_vnd` (**bao gồm dấu bằng**). Đã viết unit test riêng (`test_q6_threshold_boundaries_below_equal_above_and_refund_exclusion`) kiểm chứng đủ 3 biên: `threshold - 1` (loại), `threshold` (nhận), `threshold + 1` (nhận) và hoàn trả `-50,000,000 VND` (loại).

### 2.2. Kết quả trên bộ `S2-01` (ngưỡng `12,500,000 VND` = `500 USD`)

- **Tóm tắt (`q6_large_summary.csv`):**
  - Tổng Silver: `47` giao dịch = **`46` khoản mua dương (`70,000,000 VND`)** + **`1` hoàn trả (`-625,000 VND`, Thứ Hai `04/01/2027 14:00:00`)**.
  - Số giao dịch lớn (`>= 12,500,000 VND`): **`2` giao dịch** (`4.35%` số khoản mua dương), tổng giá trị **`55,000,000 VND`** (`78.57%` tổng giá trị mua dương!):
    1. `02/01/2027 19:00:00` (Thứ Bảy) — Miami (`9002`): `$1,000.00 = 25,000,000 VND`
    2. `03/01/2027 19:00:00` (Chủ nhật) — Miami (`9002`): `$1,200.00 = 30,000,000 VND`

| Khung giờ (`hour_of_day`) | Kênh | Thành phố | Số GD lớn | Tổng VND GD lớn | Tỷ trọng số GD lớn | Tỷ trọng giá trị GD lớn |
| :---: | :---: | :--- | ---: | ---: | ---: | ---: |
| **19** (`19:00–19:59`) | `PHYSICAL` | **Miami** | **2** | **55,000,000** | **100.00%** | **100.00%** |

- **Kết luận Q6 (trên mẫu `S2-01`):** 100% giao dịch giá trị lớn (`2/2`, tổng `55,000,000 VND`) xảy ra vào **khung giờ 19:00 (cuối tuần)** tại **Miami**. Dù chỉ chiếm `4.35%` số lượt mua dương, nhóm giao dịch lớn đóng góp tới **`78.57%`** tổng giá trị mua dương — đây là đầu vào trực tiếp để đề xuất quy tắc kiểm duyệt/xác thực tăng cường (step-up auth) cho Q10.

---

## 3. Cách cập nhật khi có sự kiện mới & Lệnh chạy kiểm chứng

- **Cập nhật khi có sự kiện mới:**
  - *Chế độ Batch (HDFS):* Mỗi khi `silver_stream.py` (`S1-09`) công bố thêm Parquet vào `${HDFS_SILVER_DIR}`, chạy lại `q2_q6_city_large_analytics.py` sẽ đọc toàn bộ snapshot Silver mới nhất, tính lại ngưỡng (`P95` hoặc `fixed`) và thay thế nguyên tử (idempotent) 6 file CSV trong `${HDFS_GOLD_DIR}/analytics/`.
  - *Kiểm chứng cập nhật tăng dần:* `test_incremental_update_and_idempotent_csv_export` đã chứng minh khi thêm `1` giao dịch lớn `20,000,000 VND` tại `Seattle` lúc `22:15:00`, tổng Silver tăng `47 → 48` (`89,375,000 VND`), số GD lớn tăng `2 → 3` (`75,000,000 VND`), tỷ trọng số GD lớn tự cập nhật thành `Miami 66.67%` / `Seattle 33.33%`.
  - *Chuẩn bị cho luồng theo giây (`SCRUM-27`/`SCRUM-28`/`SCRUM-33`):* Các công thức Q2 & Q6 chỉ dùng cột chuẩn của Silver (`merchant_city`, `transaction_time`, `amount_vnd`) nên có thể ánh xạ trực tiếp sang truy vấn/view trực tiếp khi tích hợp dashboard.

```powershell
# Chạy kiểm thử tự động SCRUM-30 (offline, không cần Docker)
python -m unittest tests/test_s2_06_q2_q6.py -v

# Chạy xuất 6 file CSV mẫu trên S2-01 (54 dòng @ 25,000 VND/USD, cutoff 500 USD)
python spark/batch/q2_q6_city_large_analytics.py --engine python --silver-path data/sample/synthetic_pos_transactions.csv --input-format pos_csv --fx-rate 25000 --q6-threshold-mode fixed --q6-threshold-vnd 12500000 --output-dir tmp/s2_06_out

# Chạy trên cụm Docker Spark + HDFS (ngưỡng mặc định P95)
docker exec odap-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/batch/q2_q6_city_large_analytics.py --engine spark
```
