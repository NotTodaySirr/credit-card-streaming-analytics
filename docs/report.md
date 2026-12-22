# BÁO CÁO ĐỒ ÁN MÔN HỌC — CSC17106 (HD10)
## Hệ thống Xử lý & Phân tích Dữ liệu Giao dịch Thẻ Tín dụng Thời gian thực

> **Trạng thái: BẢN NHÁP (WIP — Chưa hoàn thiện 100%).** Đã cập nhật mô tả và lệnh chạy cho `S1-05` (đã merge `main`) và `S1-07` (PR #7 đang mở). Các mục đánh dấu `[TODO]` đang chờ kết quả chạy thật và minh chứng từ `S1-08/09`, `S1-11/14/15`, `S1-12`, `S1-13`, `S1-16/17`. Xem danh sách chi tiết các điểm còn dang dở tại [`docs/tv3-pending-status.md`](./tv3-pending-status.md).

- **Môn học:** CSC17106 – Xử lý phân tích dữ liệu trực tuyến
- **Mã đề:** HD10 (`TH #9 – #10`)
- **Giảng viên phụ trách:** Phạm Minh Tú (`pmtu@fit.hcmus.edu.vn`)
- **Kho mã nguồn:** `https://github.com/NotTodaySirr/credit-card-streaming-analytics`
- **Thành viên thực hiện:** `[TODO: Điền họ tên & MSSV cho TV1, TV2, TV3, TV4]`
  - **TV1:** Hạ tầng Docker, Kafka POS Producer, HDFS, Airflow DAG, chạy thử E2E (`S1-01`, `S1-05`, `S1-06`, `S1-13`, `S1-16`)
  - **TV2:** Hợp đồng dữ liệu, tỷ giá USD/VND Vietcombank, Spark Structured Streaming, sửa lỗi (`S1-02`, `S1-07`, `S1-08`, `S1-09`, `S1-17`)
  - **TV3:** Dữ liệu mẫu & ca tính tay, Spark Batch Gold CSV, phân tích mở rộng `(*)`, tổng hợp báo cáo & kịch bản vấn đáp (`S1-03`, `S1-10`, `S1-12`, `S1-18`, `S1-20`)
  - **TV4:** Kiểm tra kết nối HDFS/Power BI, báo cáo Power BI, tích hợp refresh, đóng gói Moodle (`S1-04`, `S1-11`, `S1-14`, `S1-15`, `S1-19`)

---

## 1. Mô tả bài toán & Phạm vi đáp ứng yêu cầu HD10

Công ty tài chính cần xây dựng hệ thống xử lý và phân tích giao dịch thẻ tín dụng phát sinh từ các máy POS theo thời gian thực:

1. **Giả lập nguồn POS thời gian thực (Kafka):** Đọc từng dòng CSV giao dịch gốc (15 cột) và phát lên Kafka topic với chu kỳ nghỉ ngẫu nhiên `1–5 giây`.
2. **Xử lý luồng thời gian thực (PySpark Structured Streaming + Tỷ giá USD/VND):**
   - Đọc tức thì từng message từ Kafka, kiểm tra cấu trúc và tính hợp lệ nghiệp vụ.
   - Loại bỏ giao dịch gian lận (`Is Fraud? = Yes`), lỗi POS (`Errors?` không rỗng) và bản ghi sai cấu trúc vào vùng cách ly (`Quarantine`), **không** đưa vào số liệu giao dịch thành công.
   - Chuẩn hóa giao dịch thành công (`Silver`): `Card`, ngày giao dịch `dd/MM/yyyy` (theo thời gian giao dịch gốc), giờ `HH:mm:ss`, `Merchant Name`, `Merchant City`, và số tiền quy đổi sang **VNĐ** theo tỷ giá ngân hàng chính thống (Vietcombank API/XML làm nguồn chính, Web Scraping làm phương án dự phòng).
3. **Lưu trữ phân tán (Hadoop HDFS):** Lưu trữ tách biệt các tầng dữ liệu `Silver`, `Quarantine`, `FX Rates`, `Gold CSV` và `Checkpoints`.
4. **Thống kê cuối ngày & Trực quan hóa (PySpark Batch + Power BI):**
   - Tổng hợp theo từng `Merchant Name`: **tổng giá trị giao dịch (`SUM` VNĐ)** và **số lượng giao dịch thành công (`COUNT`)** ở cả 3 cấp **ngày, tháng, năm**.
   - Xuất file CSV UTF-8 trên HDFS để Power BI đọc trực tiếp và hiển thị trực quan.
5. **Điều phối tự động hằng ngày (Apache Airflow):** Lên lịch chạy hằng ngày (múi giờ `Asia/Ho_Chi_Minh`, UTC+7) cập nhật tỷ giá, chạy Spark Batch xuất Gold CSV và kích hoạt/đồng bộ làm mới Power BI.
6. **Phân tích mở rộng `(*)` (tùy chọn trong sprint):** Thống kê theo khung giờ (Q1), xếp hạng merchant (Q3) và tỷ lệ fraud theo thành phố/merchant (Q4) tách riêng khỏi bảng Gold lõi.

---

## 2. Kiến trúc hệ thống & Công nghệ

### 2.1. Sơ đồ luồng dữ liệu

```mermaid
flowchart LR
    CSV["POS CSV (15 cột)"] -->|"1–5s random delay"| PRODUCER["Kafka Producer (TV1)"]
    PRODUCER -->|"JSON UTF-8 (pos_transactions)"| KAFKA["Apache Kafka 3.8.1 KRaft"]
    KAFKA --> STREAM["PySpark Structured Streaming 3.5.4 (TV2)"]
    FX["VCB FX Fetcher: API/XML + Scrape Fallback (TV2)"] -->|"/credit_card/fx_rates"| HDFS_FX[("HDFS FX")]
    HDFS_FX --> STREAM
    STREAM -->|"Hợp lệ (dd/MM/yyyy, HH:mm:ss, VND)"| HDFS_SILVER[("HDFS Silver Parquet")]
    STREAM -->|"FRAUD / POS_ERROR / INVALID / MALFORMED"| HDFS_QUAR[("HDFS Quarantine")]
    STREAM -.->|"Fault tolerance"| HDFS_CKPT[("HDFS Checkpoints")]
    HDFS_SILVER --> BATCH["PySpark Batch SUM/COUNT (TV3)"]
    BATCH -->|"Atomic single UTF-8 CSV"| HDFS_GOLD[("HDFS Gold CSV")]
    HDFS_GOLD -->|"Hadoop File / WebHDFS + Gateway"| PBI["Power BI Desktop & Service (TV4)"]
    AIRFLOW["Apache Airflow 2.10.4 (UTC+7)"] -->|"Daily DAG"| FX
    AIRFLOW -->|"Daily DAG"| BATCH
    AIRFLOW -->|"Refresh / Sync Hook"| PBI
```

### 2.2. Phiên bản công nghệ đã chốt (`docker-compose.yml`)

| Thành phần | Image / Phiên bản | Vai trò | Cổng Host / Nội bộ Docker |
| :--- | :--- | :--- | :--- |
| **Kafka (KRaft)** | `apache/kafka:3.8.1` | Broker streaming (không cần ZooKeeper) | `localhost:9092` / `kafka:29092` |
| **Hadoop HDFS** | `apache/hadoop:3.3.6` | NameNode + DataNode lưu trữ phân tán | `localhost:9870`, `9000`, `9864` / `namenode:9000` |
| **Apache Spark** | `apache/spark:3.5.4-python3` | Structured Streaming + Batch (`spark-sql-kafka-0-10_2.12:3.5.4`) | `localhost:8080`, `7077`, `8082`, `4040` |
| **Apache Airflow** | `apache/airflow:2.10.4-python3.11` | Điều phối lịch ngày (`LocalExecutor`, `Asia/Ho_Chi_Minh`) | `localhost:8081` / `airflow-webserver:8080` |
| **PostgreSQL** | `postgres:16-alpine` | Metadata DB cho Airflow | Nội bộ `airflow-postgres:5432` |
| **Power BI** | Desktop + Service + Personal Gateway | Trực quan hóa và làm mới báo cáo | Chạy trên máy host TV4 |

### 2.3. Cấu trúc thư mục HDFS chuẩn (`HDFS_BASE_DIR=/credit_card`)

| Đường dẫn HDFS | Nội dung | Bên ghi | Bên đọc |
| :--- | :--- | :--- | :--- |
| `/credit_card/silver` | Giao dịch thành công dạng Parquet (đã quy đổi VNĐ) | TV2 (`S1-09`) | TV3 (`S1-12`, `S1-20`) |
| `/credit_card/quarantine` | Giao dịch bị loại (`FRAUD`, `POS_ERROR`, `INVALID_RECORD`, `MALFORMED_JSON`) | TV2 (`S1-08`, `S1-09`) | TV2, TV3 (đối soát & Q4) |
| `/credit_card/fx_rates` | Tỷ giá USD/VND theo ngày (giá trị, ngày, nguồn) | TV2 (`S1-07`) | TV2 (`S1-09`), TV1 (`S1-13`) |
| `/credit_card/gold/merchant_totals.csv` | File CSV UTF-8 đơn có header cho Power BI (`day`, `month`, `year`) | TV3 (`S1-12`) | TV4 (`S1-14`), TV1 (`S1-13`) |
| `/credit_card/gold/analytics/` | Các bảng CSV mở rộng `(*)` (`Q1`, `Q3`, `Q4`), tách biệt khỏi Gold lõi | TV3 (`S1-20`) | Nhóm / Báo cáo |
| `/credit_card/checkpoints` | Checkpoint của Spark Structured Streaming | TV2 (`S1-09`) | Spark khôi phục sau restart |

---

## 3. Hợp đồng dữ liệu (`S1-02`) & Quy tắc nghiệp vụ

Chi tiết đầy đủ nằm tại `schemas/README.md`, `schemas/*.schema.json` và `schemas/acceptance_cases.json`:

1. **Kafka Input (`kafka.schema.json`):** Mỗi dòng CSV gửi 1 JSON UTF-8 đúng 15 key giữ nguyên header gốc (`User`, `Card`, `Year`, `Month`, `Day`, `Time`, `Amount`, `Use Chip`, `Merchant Name`, `Merchant City`, `Merchant State`, `Zip`, `MCC`, `Errors?`, `Is Fraud?`).
2. **Thứ tự ưu tiên phân loại (lấy nhánh khớp đầu tiên):**
   1. `MALFORMED_JSON` — value rỗng, lỗi UTF-8 hoặc JSON sai cú pháp.
   2. `INVALID_RECORD` — thiếu/dư key, sai ngày lịch Gregory (vd. `31/09/2002`), sai định dạng `Time`/`Amount`, thiếu `Card`/`Merchant Name`/`Merchant City`, cờ `Is Fraud?` không phải `Yes`/`No`.
   3. `FRAUD` — `Is Fraud?` bằng `Yes` (không phân biệt hoa thường; ưu tiên cao hơn `POS_ERROR`).
   4. `POS_ERROR` — `Errors?` còn nội dung sau trim (vd. `"Bad PIN,Insufficient Balance"`).
   5. **Silver (hợp lệ)** — `Is Fraud? = No`, `Errors?` rỗng, qua toàn bộ kiểm tra. Số tiền âm (`$-99.00`) và `0` được giữ nguyên dấu khi tính `SUM` và tính là `1` giao dịch trong `COUNT`.
3. **Silver (`silver.schema.json` — Parquet):**
   - `card` (`string`), `transaction_date` (`string`, `dd/MM/yyyy`), `transaction_time` (`string`, `HH:mm:ss`), `merchant_name` (`string`), `merchant_city` (`string`), `amount_vnd` (`decimal(28,0)`, làm tròn `HALF_UP` đến đồng).
4. **Gold (`gold.schema.json` — 1 file CSV UTF-8 tại `/credit_card/gold/merchant_totals.csv`):**
   - Khóa dòng: `(period_grain, period_start, merchant_name)` với `period_grain ∈ {day, month, year}`, `period_start` dạng `yyyy-MM-dd` (ngày giao dịch / đầu tháng / đầu năm).
   - Chỉ số: `total_amount_vnd` (`decimal(38,0)`), `transaction_count` (`long`). Không sinh dòng cho nhóm rỗng; báo lỗi nếu tràn kiểu số.

---

## 4. Triển khai chi tiết từng phân hệ

### 4.1. Hạ tầng Docker, HDFS & Kafka POS Producer (TV1 — `S1-01`, `S1-05`, `S1-06`)
- **Đã hoàn thành (`S1-01`, `S1-06`):**
  - `docker-compose.yml` phân profile (`kafka`, `hdfs`, `spark`, `airflow`, `all`), lưu bền vững dữ liệu qua volume (`kafka_data`, `namenode_data`, `datanode_data`, `airflow_postgres_data`), và bổ sung service `kafka-init` (`chown -R 1000:1000 /tmp/kraft-combined-logs`) trước khi khởi chạy broker non-root.
  - `infra/hadoop/init-hdfs.sh` khởi tạo đủ 5 thư mục chuẩn dưới `/credit_card` (`777`) và kiểm thử thành công đọc/ghi Parquet & CSV bằng `tests/test_spark_hdfs.py` (`2026-12-13`, chi tiết tại `docs/handoff-S1-06-hdfs.md`).
- **Kafka POS Producer (`S1-05` — đã merge `main` PR #6):**
  - `producer/pos_producer.py` + `producer/kafka_sink.py` (`confluent-kafka`, `csv.reader(..., strict=True)`) đọc từng dòng CSV gốc, giữ nguyên đúng 15 key dạng chuỗi UTF-8 theo `schemas/kafka.schema.json` (kể cả ô trống, chuỗi chứa dấu phẩy trong ngoặc kép, số 0 đầu, số âm, cờ fraud/lỗi).
  - Tự bảo đảm topic tồn tại (`1` partition, replication factor `1`), gửi tuần tự vào partition `0`, đợi broker ACK trước khi sang dòng kế tiếp và nghỉ ngẫu nhiên `random.uniform(min_delay, max_delay)` trong `[1, 5]` giây kèm log `next_record=... wait_seconds=...`.
  - Hỗ trợ ưu tiên cấu hình `CLI → biến môi trường → .env → .env.example`; đi kèm bộ test `tests/test_pos_producer.py`, `tests/test_verify_pos_topic.py` và công cụ đối soát topic `tests/verify_pos_topic.py` (kỳ vọng trên `data/sample/sample_pos_transactions.csv`: `13` ACK, `12` dòng log khoảng nghỉ `[1, 5]` giây, `13` bản ghi khớp hoàn toàn).
  - *Minh chứng log thực tế:* `[TODO: Chèn trích đoạn log terminal & ảnh chạy thực tế từ TV1]`

### 4.2. Tỷ giá USD/VND & Spark Structured Streaming (TV2 — `S1-07`, `S1-08`, `S1-09`)
- **Tỷ giá Vietcombank (`S1-07` — PR #7 đang mở chờ merge):**
  - `spark/fx/fetch_fx_rate.py` lấy **giá mua chuyển khoản (`Transfer`) USD/VND** của Vietcombank mỗi ngày (múi giờ Việt Nam `UTC+7`):
    - **Nguồn chính (`api`):** Tải và parse XML từ `VCB_FX_API_URL` (`./Exrate[@CurrencyCode='USD']`, thuộc tính `Transfer`, ngày niêm yết từ `DateTime`).
    - **Nguồn dự phòng (`scrape`):** Khi XML lỗi hoặc thiếu USD, tải HTML từ `VCB_FX_SCRAPE_URL` và parse `<input id="currentDataExchange">` (`currencyCode == "USD"`, trường `transfer`).
    - **Lưu trữ & chịu lỗi:** Kiểm tra tỷ giá hợp lệ dương, ghi nguyên tử (temp file + rename) thành JSON tại `${HDFS_FX_DIR}/YYYY-MM-DD.json` gồm `currency`, `processing_date`, `effective_date`, `rate`, `source` (`api` / `scrape` / `cached_last_valid`). Nếu cả hai nguồn đều lỗi, job ghi log `ERROR` và giữ tỷ giá hợp lệ gần nhất (`cached_last_valid`); nếu chưa từng có tỷ giá hợp lệ nào thì thoát khác `0` để dừng tác vụ phụ thuộc.
  - Kiểm thử: `4/4` unit test đạt (`python -m unittest discover -s tests -p test_fx_rate.py -v`), đã kiểm tra luồng API, Web Scraping và đọc cache trên Spark 3.5.4 + HDFS 3.3.6 (`spark/fx/README.md`).
  - *Minh chứng log thực tế:* `[TODO: Chèn bản ghi JSON mẫu & trích đoạn log API/fallback từ TV2 sau khi PR #7 merge]`
- **Spark Structured Streaming (`S1-08`, `S1-09`):** `[TODO: Bổ sung mô tả job spark/streaming/, lọc FRAUD/POS_ERROR/INVALID, quy đổi VND, ghi Silver/Quarantine và kết quả test restart với checkpoint]`

### 4.3. Dữ liệu mẫu, Spark Batch & Xuất Gold CSV (TV3 — `S1-03`, `S1-10`, `S1-12`)
- **Dữ liệu mẫu & ca tính tay (`S1-03`):**
  - Lưu tại `data/sample/` (`sample_pos_transactions.csv`, `sample_silver.csv`, `sample_quarantine_expected.csv`, `sample_gold_merchant_totals.csv`, `data/sample/README.md`) bám sát 15 ca trong `schemas/acceptance_cases.json` ở tỷ giá kiểm thử `25.000 VND/USD`.
  - Unit test độc lập `tests/test_sample_data_s1_03.py` kiểm chứng 4/4 ca (khớp `8` dòng Silver, `18` dòng Gold, tổng mỗi cấp = `10.084.500 VND` và `8` giao dịch).
- **Spark Batch (`S1-10` & `S1-12`):**
  - `spark/batch/contracts.py` nạp trực tiếp `schemas/silver.schema.json` và `schemas/gold.schema.json` làm nguồn sự thật duy nhất.
  - `spark/batch/aggregate_merchant_totals.py`:
    - Kiểm tra định dạng `dd/MM/yyyy` bằng `try_to_timestamp` dưới `spark.sql.legacy.timeParserPolicy=CORRECTED` và `spark.sql.ansi.enabled=true` (từ chối ngày không tồn tại và tràn kiểu `decimal(38,0)`).
    - Tổng hợp `SUM(amount_vnd)` và `COUNT(*)` cho cả 3 cấp `day`, `month`, `year` theo ngày giao dịch gốc; tự động đối soát tổng `SUM`/`COUNT` của từng cấp với Silver trước khi xuất.
    - Xuất **1 file CSV UTF-8 đơn** tại `/credit_card/gold/merchant_totals.csv` thông qua thư mục tạm và `FileSystem.rename` nguyên tử — đảm bảo **idempotent** khi chạy lại nhiều lần và Power BI/WebHDFS đọc trực tiếp không gặp thư mục `part-*`.
  - Bộ test tự động `tests/test_spark_batch_s1_10.py` kiểm tra Parquet → Gold CSV, chạy lặp 2 lần (idempotent), Silver rỗng, ngày sai lịch và vòng đọc/ghi HDFS (`--with-hdfs`).
- **Kết quả chạy thật trên HDFS (`S1-12`):** `[TODO: Chèn log chạy spark-submit trên Silver thật từ S1-09 và bảng đối soát số liệu thật]`

### 4.4. Power BI & Điều phối hằng ngày bằng Airflow (TV4 & TV1 — `S1-04`, `S1-11`, `S1-13`, `S1-14`, `S1-15`)
- **Kết quả kiểm tra kết nối HDFS & quyền Power BI (`S1-04`, đã xác minh 17–18/12/2026 tại `powerbi/S1-04-access-check.md`):**
  - Phương án chính: Connector **Hadoop File (HDFS)** trỏ `http://localhost:9870` (yêu cầu khai báo `127.0.0.1 namenode datanode` trong `hosts` Windows do WebHDFS redirect từ `namenode:9870` sang `datanode:9864`).
  - Làm mới trên Power BI Service: sử dụng **On-premises Data Gateway (Personal mode)** trên máy TV4 — đã kiểm chứng thành công cả **On-demand refresh**, **Scheduled refresh** (07:00 UTC+7) và **Refresh API** qua `MicrosoftPowerBIMgmt` (tài khoản người dùng trường).
  - Ràng buộc quyền tenant trường: không tạo được Service Principal/App Registration để Airflow gọi Refresh API hoàn toàn không cần tương tác → phương án đề xuất ở `S1-15` là kết hợp **Scheduled refresh** ngay sau khung giờ DAG Airflow và tác vụ kiểm tra/ghi log trong DAG (hoặc gọi API nếu được cấp quyền).
- **Báo cáo Power BI (`S1-11`, `S1-14`):** `[TODO: Bổ sung mô tả trang Merchant, các slicer day/month/year, lưu ý lọc 1 period_grain và ép merchant_name kiểu Text, kèm ảnh chụp màn hình báo cáo thật]`
- **Airflow DAG (`S1-13`, `S1-15`):** `[TODO: Bổ sung ảnh Airflow UI, lịch chạy hằng ngày Asia/Ho_Chi_Minh và log chạy thành công các task FX -> Batch -> Refresh]`

---

## 5. Hướng dẫn cài đặt & tái lập (Runbook)

```bash
# 1. Clone repo và tạo .env cục bộ (không commit .env)
git clone https://github.com/NotTodaySirr/credit-card-streaming-analytics.git
cd credit-card-streaming-analytics
cp .env.example .env

# 2. Khởi động hạ tầng Docker (chọn full hoặc từng profile)
docker compose --profile all up -d

# 3. Khởi tạo cấu trúc thư mục HDFS chuẩn
docker exec odap-namenode bash /opt/hadoop-scripts/init-hdfs.sh

# 4. Chạy kiểm thử nền tảng (HDFS + Sample S1-03 + Batch S1-10)
python -m unittest tests/test_sample_data_s1_03.py -v
docker exec odap-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/tests/test_spark_hdfs.py
docker exec odap-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/tests/test_spark_batch_s1_10.py --with-hdfs

# 5. Chạy luồng thời gian thực & Batch thật
# 5a. Cập nhật tỷ giá USD/VND hằng ngày (S1-07)
docker compose exec spark-master /opt/spark/bin/spark-submit --master "local[1]" /opt/spark-apps/fx/fetch_fx_rate.py

# 5b. Chạy POS Kafka Producer (S1-05, trên host sau khi cài producer/requirements.txt)
python -m producer.pos_producer --csv data/sample/sample_pos_transactions.csv

# 5c. Chạy Spark Structured Streaming (S1-08/09)
# [TODO: Điền lệnh spark-submit cho spark/streaming/ sau khi TV2 bàn giao S1-08/09]

# 5d. Chạy Spark Batch xuất Gold CSV (S1-12)
docker exec odap-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/batch/aggregate_merchant_totals.py
```

---

## 6. Kết quả kiểm thử, đối soát & xử lý lỗi (`S1-16`, `S1-17`)

### 6.1. Bảng đối soát mốc chuẩn (`acceptance_cases.json` & toàn bộ CSV đính kèm ở tỷ giá 25.000)

| Bộ dữ liệu | Input | Silver hợp lệ | `FRAUD` | `POS_ERROR` | `INVALID` / `MALFORMED` | Gold (`day` / `month` / `year`) | Tổng `COUNT` mỗi cấp | Tổng `SUM` VNĐ mỗi cấp |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| **Mẫu `S1-03` / `S1-02`** | 15 | 8 | 2 | 1 | 3 / 1 | `7 / 6 / 5` | `8` | `10,084,500` |
| **Toàn bộ CSV đính kèm (mốc `S1-02` @25.000)** | 19,963 | 19,362 | 27 | 574 | 0 / 0 | `17,299 / 6,735 / 2,067` | `19,362` | `39,038,851,500` |
| **Chạy thật E2E (`S1-16` @tỷ giá VCB)** | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` |

### 6.2. Minh chứng kiểm thử bắt buộc
- [x] **HDFS đọc/ghi Parquet & CSV bằng Spark (`S1-06`):** Pass ngày `13/12/2026` (`docs/handoff-S1-06-hdfs.md`).
- [x] **Power BI đọc HDFS, Gateway & Refresh (`S1-04`):** Pass ngày `17–18/12/2026` (`powerbi/S1-04-access-check.md`).
- [x] **Đối soát mẫu `S1-03`:** 4/4 unit test pass (`tests/test_sample_data_s1_03.py`).
- [x] **Producer chu kỳ ngẫu nhiên 1–5s (`S1-05`):** Đã merge PR #6 (`producer/pos_producer.py`, `tests/verify_pos_topic.py` kiểm chứng `13` ACK / `12` khoảng nghỉ `[1, 5]`s trên `sample_pos_transactions.csv`); `[TODO: đính kèm log terminal chạy thật]`.
- [ ] **Tỷ giá VCB chính & dự phòng Web Scraping (`S1-07`):** PR #7 đã đạt `4/4` unit test và test API/scraping/cache trên Spark 3.5.4 + HDFS 3.3.6 (chờ merge `main` & `[TODO: chèn trích đoạn log]`).
- [ ] **Lọc fraud/lỗi & khởi động lại với checkpoint (`S1-09`, `S1-17`):** `[TODO: chèn log]`
- [ ] **Spark Batch idempotent trên HDFS thật (`S1-12`):** `[TODO: chèn log chạy 2 lần & kết quả WebHDFS]`
- [ ] **Airflow DAG + Power BI hiển thị số liệu mới khớp Gold (`S1-13`, `S1-15`, `S1-16`):** `[TODO: chèn ảnh & log]`

### 6.3. Danh sách lỗi phát sinh & khắc phục (`S1-17`)
| STT | Khâu | Mô tả sự cố | Nguyên nhân & Cách khắc phục | Trạng thái |
| :-: | :--- | :--- | :--- | :---: |
| 1 | HDFS / Windows | WebHDFS `op=OPEN` lỗi `Could not resolve host: datanode` | Redirect sang hostname container; thêm `127.0.0.1 namenode datanode` vào `hosts` Windows | Đã xử lý |
| 2 | Docker Desktop | Port proxy kẹt `Empty reply from server` sau restart container | Chạy `docker compose ... up -d --force-recreate` | Đã xử lý |
| 3 | Power BI Gateway | `RelayNotFoundException` khi mở lại configurator nhiều lần | Không mở lại configurator, giữ gateway chạy ổn định 3–5 phút để Service nhận trạng thái `Running on` | Đã xử lý |
| 4 | Kafka Docker Volume | Broker non-root không ghi được `/tmp/kraft-combined-logs` trên volume mới | Bổ sung service `kafka-init` (`chown -R 1000:1000`) chạy trước `kafka` trong `docker-compose.yml` (`S1-05`) | Đã xử lý |
| 5 | `[TODO: S1-16/17]` | `[TODO: Bổ sung các lỗi E2E nếu phát sinh]` | `[TODO]` | `[TODO]` |

---

## 7. Phân tích mở rộng `(*)` (`S1-20` — Tùy chọn)

Triển khai tách biệt trong `spark/batch/extended_analytics.py` (xuất tại `${HDFS_GOLD_DIR}/analytics/`, không ảnh hưởng contract Gold lõi):

- **Q1 (Khung giờ nhiều giao dịch & giờ bất thường):** Tổng hợp theo `hour_of_day` (`00–23`) từ `transaction_time` của Silver; gắn cờ khung giờ cao điểm (`is_peak_hour`) và khung giờ bất thường khi `|z_score_count| >= 2.0` (mặc định, cấu hình qua `--anomaly-z-threshold`).
  - *Kết quả chạy thật:* `[TODO: Chèn top khung giờ & nhận xét sau khi chạy trên Silver thật]`
- **Q3 (Xếp hạng Merchant theo số lượng & giá trị giao dịch):** Xếp hạng `rank_by_amount` và `rank_by_count` kèm tỷ trọng `%` từ Silver/Gold.
  - *Kết quả chạy thật:* `[TODO: Chèn Top 5–10 Merchant sau khi chạy trên Silver thật]`
- **Q4 (Tỷ lệ fraud theo `Merchant City` và `Merchant Name`):**
  - **Công thức:** `fraud_rate_pct = 100 * fraud_count / total_pre_filter_tx`, trong đó mẫu số `total_pre_filter_tx = silver_count + fraud_count + pos_error_count` (toàn bộ giao dịch hợp lệ cấu trúc trước khi lọc, không tính `MALFORMED_JSON`/`INVALID_RECORD` thiếu khóa nghiệp vụ).
  - **Ngưỡng lọc nhiễu:** Gắn cờ `meets_min_tx_threshold` (khuyến nghị `--min-tx-threshold 20` trên tập dữ liệu đầy đủ) để tránh ảo giác `100%` ở các city/merchant chỉ có 1–2 giao dịch.
  - *Kết quả chạy thật:* `[TODO: Chèn kết quả sau khi chạy trên Silver + Quarantine thật]`
- **Phạm vi sau sprint:** Các câu Q2 (liên hệ dân số/vị trí cần dữ liệu ngoài), Q5–Q10 để phát triển mở rộng sau sprint.

---

## 8. Giới hạn dữ liệu & Hạn chế vận hành

1. **Dữ liệu nguồn lịch sử (2002–2015+):** Ngày giao dịch gốc trong CSV thuộc quá khứ, trong khi tỷ giá USD/VND được lấy theo ngày xử lý hiện tại (`Asia/Ho_Chi_Minh`) theo yêu cầu bài toán — do đó số tiền VNĐ phản ánh quy đổi theo tỷ giá hiện hành, không phải tỷ giá lịch sử tại năm 2002.
2. **Giao dịch âm (hoàn tiền/đảo giao dịch):** Dữ liệu gốc có giao dịch số tiền âm (vd. `$-99.00`); theo `S1-02`, các giao dịch hợp lệ này vẫn được giữ nguyên dấu khi cộng `SUM` và tính `1` trong `COUNT`, nên tổng một số kỳ/merchant có thể âm hoặc bằng `0`.
3. **Môi trường Power BI Gateway cục bộ:** Do HDFS chạy trên Docker `localhost` và tài khoản trường không cấp Service Principal cho Power BI API, quá trình tự động làm mới trên Power BI Service phụ thuộc vào máy host TV4 đang bật, Docker containers hoạt động và Personal Gateway đang online.
4. **Dữ liệu định danh ẩn danh:** `Merchant Name` trong tập CSV là mã số dạng chuỗi 64-bit có dấu âm (vd. `-727612092139916043`), cần luôn nạp kiểu **Text** trên Power BI để không bị làm tròn/mất độ chính xác.
