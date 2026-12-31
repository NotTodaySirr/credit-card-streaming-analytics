# BÁO CÁO ĐỒ ÁN MÔN HỌC — CSC17106 (HD10)
## Hệ thống Xử lý & Phân tích Dữ liệu Giao dịch Thẻ Tín dụng Thời gian thực

> **Trạng thái: BẢN NHÁP (WIP — cập nhật 31/12/2026).** Đã tích hợp đầy đủ kiến trúc, triển khai, runbook, biên bản kiểm thử `S1-01`–`S1-10`, `S1-13`, `S1-17` (4/4 lỗi môi trường đã xử lý, `29/29` unit test host & toàn bộ test Spark/HDFS/Airflow đạt), cùng dữ liệu giả lập `S2-01` (`SCRUM-25`), schema chi tiết giao dịch `S2-02` (`SCRUM-26`) và kết quả xác minh offline cho **Q1, Q2, Q3, Q4, Q6, Q8**. Các thẻ `[TODO]` còn lại chỉ chờ: Power BI & Refresh (`S1-11`, `S1-14`, `S1-15`), E2E trên dữ liệu thật (`S1-16` / `SCRUM-19`), Q5/Q7/Q9 (`SCRUM-29`, `SCRUM-31`), realtime sink & dashboard (`SCRUM-27`, `SCRUM-28`) và MSSV 4 thành viên. Xem danh sách chi tiết tại [`docs/tv3-pending-status.md`](./tv3-pending-status.md).

- **Môn học:** CSC17106 – Xử lý phân tích dữ liệu trực tuyến
- **Mã đề:** HD10 (`TH #9 – #10`)
- **Giảng viên phụ trách:** Phạm Minh Tú (`pmtu@fit.hcmus.edu.vn`)
- **Kho mã nguồn:** `https://github.com/NotTodaySirr/credit-card-streaming-analytics`
- **Thành viên thực hiện:** `[TODO: Bổ sung MSSV và họ tên đầy đủ cho 4 thành viên]`
  - **TV1 — Tuan Vo:** Hạ tầng Docker, Kafka POS Producer, HDFS, Airflow DAG, dữ liệu giả lập `S2-01`, realtime sink `S2-03`, chạy thử E2E (`S1-01`, `S1-05`, `S1-06`, `S1-13`, `S1-16`, `S2-01`, `S2-03`)
  - **TV2 — Võ Quốc Triệu:** Hợp đồng dữ liệu, tỷ giá USD/VND Vietcombank, Spark Structured Streaming, sửa lỗi `S1-17`, schema `S2-02`, phân tích Q5/Q7/Q9 (`S1-02`, `S1-07`, `S1-08`, `S1-09`, `S1-17`, `S2-02`, `S2-05`, `S2-07`)
  - **TV3 — vothang4105:** Dữ liệu mẫu & ca tính tay, Spark Batch Gold CSV, phân tích mở rộng Q1/Q2/Q3/Q4/Q6/Q8/Q10, tổng hợp báo cáo & kịch bản vấn đáp (`S1-03`, `S1-10`, `S1-12`, `S1-18`, `S1-20`, `S2-06`, `S2-08`, `S2-09`)
  - **TV4 — Vinh Khánh:** Kiểm tra kết nối HDFS/Power BI, báo cáo Power BI, tích hợp refresh, dashboard realtime `S2-04`, đóng gói Moodle (`S1-04`, `S1-11`, `S1-14`, `S1-15`, `S1-19`, `S2-04`)

---

## 1. Mô tả bài toán & Phạm vi đáp ứng yêu cầu HD10

Công ty tài chính cần xây dựng hệ thống xử lý và phân tích giao dịch thẻ tín dụng phát sinh từ các máy POS theo thời gian thực:

1. **Giả lập nguồn POS thời gian thực (Kafka):** Đọc từng dòng CSV giao dịch gốc (15 cột) và phát lên Kafka topic với chu kỳ nghỉ ngẫu nhiên `1–5 giây`.
2. **Xử lý luồng thời gian thực (PySpark Structured Streaming + Tỷ giá USD/VND):**
   - Đọc tức thì từng message từ Kafka, kiểm tra cấu trúc và tính hợp lệ nghiệp vụ.
   - Loại bỏ giao dịch gian lận (`Is Fraud? = Yes`), lỗi POS (`Errors?` không rỗng) và bản ghi sai cấu trúc vào vùng cách ly (`Quarantine`), **không** đưa vào số liệu giao dịch thành công.
   - Chuẩn hóa giao dịch thành công (`Silver`): `Card`, ngày giao dịch `dd/MM/yyyy` (theo thời gian giao dịch gốc), giờ `HH:mm:ss`, `Merchant Name`, `Merchant City`, và số tiền quy đổi sang **VNĐ** theo tỷ giá ngân hàng chính thống (Vietcombank API/XML làm nguồn chính, Web Scraping làm phương án dự phòng).
3. **Lưu trữ phân tán (Hadoop HDFS):** Lưu trữ tách biệt các tầng dữ liệu `Silver`, `Quarantine`, `Transaction Results`, `FX Rates`, `Gold CSV` và `Checkpoints`.
4. **Thống kê cuối ngày & Trực quan hóa (PySpark Batch + Power BI):**
   - Tổng hợp theo từng `Merchant Name`: **tổng giá trị giao dịch (`SUM` VNĐ)** và **số lượng giao dịch thành công (`COUNT`)** ở cả 3 cấp **ngày, tháng, năm**.
   - Xuất file CSV UTF-8 trên HDFS để Power BI đọc trực tiếp và hiển thị trực quan.
5. **Điều phối tự động hằng ngày (Apache Airflow):** Lên lịch chạy hằng ngày (múi giờ `Asia/Ho_Chi_Minh`, UTC+7) cập nhật tỷ giá, chạy Spark Batch xuất Gold CSV và kích hoạt/đồng bộ làm mới Power BI.
6. **Phân tích mở rộng `(*)` & Theo dõi thời gian thực (Sprint 2):** Triển khai trọn bộ **Q1–Q10** tách riêng khỏi bảng Gold lõi, kèm luồng hiển thị thời gian thực và đối soát trên tập giả lập đa người dùng `S2-01` lẫn tập dữ liệu gốc.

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
    STREAM -->|"Chi tiết kết quả theo User (S2-02)"| HDFS_RES[("HDFS Transaction Results")]
    STREAM -.->|"Fault tolerance"| HDFS_CKPT[("HDFS Checkpoints")]
    HDFS_SILVER --> BATCH["PySpark Batch SUM/COUNT & Analytics (TV3)"]
    HDFS_QUAR --> BATCH
    BATCH -->|"Atomic single UTF-8 CSV"| HDFS_GOLD[("HDFS Gold CSV + Analytics")]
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
| **Apache Airflow** | `apache/airflow:2.10.4-python3.11` + `infra/airflow/Dockerfile` | Điều phối lịch ngày (`LocalExecutor`, `Asia/Ho_Chi_Minh`, đóng gói sẵn Spark 3.5.4 + Java + `procps`) | `localhost:8081` / `airflow-webserver:8080` |
| **PostgreSQL** | `postgres:16-alpine` | Metadata DB cho Airflow | Nội bộ `airflow-postgres:5432` |
| **Power BI** | Desktop + Service + Personal Gateway | Trực quan hóa và làm mới báo cáo | Chạy trên máy host TV4 |

### 2.3. Cấu trúc thư mục HDFS chuẩn (`HDFS_BASE_DIR=/credit_card`)

| Đường dẫn HDFS | Nội dung | Bên ghi | Bên đọc |
| :--- | :--- | :--- | :--- |
| `/credit_card/silver` | Giao dịch thành công dạng Parquet (đã quy đổi VNĐ) | TV2 (`S1-09`) | TV3 (`S1-12`, `S1-20`, `S2-06`, `S2-08`) |
| `/credit_card/quarantine` | Giao dịch bị loại (`FRAUD`, `POS_ERROR`, `INVALID_RECORD`, `MALFORMED_JSON`) | TV2 (`S1-08`, `S1-09`) | TV2 (`Q7`/`Q9`), TV3 (`Q4`) |
| `/credit_card/transaction_results` | Bảng kết quả từng giao dịch giữ `user_id` & trạng thái `result` (`S2-02`) | TV2 (`S2-02`) | TV2 (`Q5`, `Q7`, `Q9`) |
| `/credit_card/fx_rates` | Tỷ giá USD/VND theo ngày (giá trị, ngày, nguồn) | TV2 (`S1-07`) | TV2 (`S1-09`), TV1 (`S1-13`) |
| `/credit_card/gold/merchant_totals.csv` | File CSV UTF-8 đơn có header cho Power BI (`day`, `month`, `year`) | TV3 (`S1-12`) | TV4 (`S1-14`), TV1 (`S1-13`) |
| `/credit_card/gold/analytics/` | Các bảng CSV phân tích mở rộng `(*)` (`Q1`–`Q9`), tách biệt khỏi Gold lõi | TV3 & TV2 | Nhóm / Báo cáo |
| `/credit_card/checkpoints` | Checkpoint của Spark Structured Streaming | TV2 (`S1-09`) | Spark khôi phục sau restart |

---

## 3. Hợp đồng dữ liệu (`S1-02`, `S2-02`) & Quy tắc nghiệp vụ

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
4. **Transaction Results (`transaction_results.schema.json` — `S2-02` / PR #12):**
   - Giữ 8 cột `topic`, `partition`, `offset`, `user_id`, `card`, `transaction_date`, `transaction_time`, `result` phục vụ các bài toán theo `User` (như Q5, Q7, Q9) mà không làm phá vỡ schema 6 cột của Silver.
5. **Gold (`gold.schema.json` — 1 file CSV UTF-8 tại `/credit_card/gold/merchant_totals.csv`):**
   - Khóa dòng: `(period_grain, period_start, merchant_name)` với `period_grain ∈ {day, month, year}`, `period_start` dạng `yyyy-MM-dd` (ngày giao dịch / đầu tháng / đầu năm).
   - Chỉ số: `total_amount_vnd` (`decimal(38,0)`), `transaction_count` (`long`). Không sinh dòng cho nhóm rỗng; báo lỗi nếu tràn kiểu số.

---

## 4. Triển khai chi tiết từng phân hệ

### 4.1. Hạ tầng Docker, HDFS, Kafka POS Producer & Dữ liệu giả lập `S2-01` (TV1 — `S1-01`, `S1-05`, `S1-06`, `S2-01`, `S2-03`)
- **Hạ tầng Docker & HDFS (`S1-01`, `S1-06`):**
  - `docker-compose.yml` phân profile (`kafka`, `hdfs`, `spark`, `airflow`, `all`), lưu bền vững dữ liệu qua volume (`kafka_data`, `namenode_data`, `datanode_data`, `airflow_postgres_data`), và bổ sung service `kafka-init` (`chown -R 1000:1000 /tmp/kraft-combined-logs`) trước khi khởi chạy broker non-root.
  - `infra/hadoop/init-hdfs.sh` khởi tạo đủ 5 thư mục chuẩn dưới `/credit_card` (`777`) và kiểm thử thành công đọc/ghi Parquet & CSV bằng `tests/test_spark_hdfs.py` (`13/12/2026` tại `docs/handoff-S1-06-hdfs.md` và chạy lại pass ngày `30/12/2026` tại `tests/S1-17-run.md`: `Safe mode is OFF`, các service `Up (healthy)`).
- **Kafka POS Producer (`S1-05` — PR #6 & xác minh thật `30/12/2026`):**
  - `producer/pos_producer.py` + `producer/kafka_sink.py` (`confluent-kafka`, `csv.reader(..., strict=True)`) đọc từng dòng CSV gốc, giữ nguyên đúng 15 key dạng chuỗi UTF-8 theo `schemas/kafka.schema.json`, gửi tuần tự vào partition `0`, đợi broker ACK trước khi nghỉ ngẫu nhiên trong `[1, 5]` giây.
  - **Minh chứng chạy thật (`tests/S1-17-run.md`, `30/12/2026`):** `9/9` unit test pass (`tests/test_pos_producer.py`), và producer thật đã gửi file mẫu `sample_pos_transactions.csv` lên Kafka (`1–5s` delay): `complete topic=pos_check_1798619722 acknowledged=13` và `PASS: 13 ordered UTF-8 JSON records match the source; partition=0 offsets=0..12`.
- **Dữ liệu giả lập đa người dùng (`S2-01` / `SCRUM-25` — PR #13):**
  - `producer/generate_synthetic_data.py` sinh tập giả lập `54` dòng cho `4` user (`101`–`104`) trên `4` ngày (`01–04/01/2026`, gồm 2 ngày trong tuần và 2 ngày cuối tuần) tại `data/sample/synthetic_pos_transactions.csv` cùng bảng đáp án tính tay `data/sample/synthetic_expected_results.json` (`47` hợp lệ = `69,375,000 VND` ở `25,000 VND/USD`, `5` `FRAUD`, `2` `POS_ERROR`, `0` lỗi cấu trúc) để kiểm thử toàn bộ Q1–Q9 mà không trộn lẫn với dữ liệu gốc.
  - Đã kiểm thử `4/4` test `tests/test_synthetic_data.py` và replay thật trên Kafka 3.8.1 ngày `31/12/2026` (`PASS: 54 ordered UTF-8 JSON records match the source; partition=0 offsets=0..53`).
- **Realtime Sink & đo độ trễ (`S2-03` / `SCRUM-27`):** `[TODO: Bổ sung cấu hình sink realtime và kết quả đo độ trễ hiển thị từ TV1]`

### 4.2. Tỷ giá USD/VND & Spark Structured Streaming (TV2 — `S1-07`, `S1-08`, `S1-09`, `S1-17`, `S2-02`)
- **Tỷ giá Vietcombank (`S1-07` — PR #7):**
  - `spark/fx/fetch_fx_rate.py` lấy **giá mua chuyển khoản (`Transfer`) USD/VND** mỗi ngày (UTC+7): nguồn chính XML (`VCB_FX_API_URL`), dự phòng Web Scraping HTML (`VCB_FX_SCRAPE_URL`), và ghi nguyên tử JSON tại `${HDFS_FX_DIR}/YYYY-MM-DD.json`. Khi cả hai nguồn lỗi thì dùng `cached_last_valid`; nếu cache trống thì thoát khác `0` để chặn downstream.
  - **Minh chứng chạy thật:** `4/4` unit test pass (`tests/test_fx_rate.py`); chạy thật ngày `29/12/2026` lấy tỷ giá VCB API = **`25,790 VND/USD`** (`tests/S1-13-run.md`) và ngày `30/12/2026` lấy **`25,780 VND/USD`** (`tests/S1-17-run.md`); ca mất cả hai nguồn + cache trống chặn thành công các tác vụ phụ thuộc.
- **Spark Structured Streaming (`S1-08` PR #8, `S1-09` PR #9, mở rộng `S2-02` PR #12):**
  - `spark/streaming/kafka_reader.py` (`S1-08`) kiểm tra hợp đồng Kafka, checkpoint tại `${HDFS_CHECKPOINT_DIR}/s1-08/<topic>`, phân biệt `SCHEMA_OK`, `MALFORMED_JSON`, `INVALID_RECORD`. Chạy lại ngày `30/12/2026` (`tests/S1-17-run.md`): `15` message (`13 SCHEMA_OK`, `1 INVALID_RECORD`, `1 MALFORMED_JSON`).
  - `spark/streaming/silver_stream.py` (`S1-09` & `S2-02`) lọc và quy đổi VNĐ theo tỷ giá ghim theo `batch_id`, ghi nguyên tử Parquet vào `/credit_card/silver` (6 cột), `/credit_card/quarantine` (5 cột: `topic`, `partition`, `offset`, `raw_value`, `reason`) và hỗ trợ bảng kết quả giao dịch `schemas/transaction_results.schema.json` giữ `user_id` cho Q5/Q7/Q9.
  - **Minh chứng restart checkpoint (`tests/S1-17-run.md`, `30/12/2026`):** lần chạy đầu `PASS first: silver=7 quarantine=6`; sau restart cùng checkpoint `PASS restart: silver=8 quarantine=7` (khớp `15/15` ca `acceptance_cases.json`).

### 4.3. Dữ liệu mẫu, Spark Batch, Gold CSV & Analytics Batch (TV3 — `S1-03`, `S1-10`, `S1-12`, `S1-20`, `S2-06`, `S2-08`, `S2-09`)
- **Dữ liệu mẫu & ca tính tay (`S1-03` — PR #4):**
  - Lưu tại `data/sample/` bám sát 15 ca `acceptance_cases.json` ở tỷ giá `25.000 VND/USD`; `tests/test_sample_data_s1_03.py` kiểm chứng 4/4 ca (`8` Silver, `18` Gold, mỗi cấp = `10,084,500 VND` và `8` giao dịch).
- **Spark Batch xuất Gold CSV (`S1-10` PR #4 & `S1-12`):**
  - `spark/batch/contracts.py` nạp trực tiếp `schemas/silver.schema.json` và `schemas/gold.schema.json`.
  - `spark/batch/aggregate_merchant_totals.py` kiểm tra ngày lịch bằng `try_to_timestamp` dưới `CORRECTED` + `spark.sql.ansi.enabled=true`, tổng hợp `SUM`/`COUNT` cho 3 cấp `day`/`month`/`year`, đối soát tự động với Silver và ghi nguyên tử **1 file CSV UTF-8 đơn** tại `/credit_card/gold/merchant_totals.csv` (idempotent).
  - **Minh chứng thực thi trên cụm Docker Spark 3.5.4 + HDFS 3.3.6 + Airflow 2.10.4:**
    - Ngày `29/12/2026` (`tests/S1-13-run.md`): 2 lượt chạy liên tiếp (`app-20261229103723-0000` và manual rerun `app-20261229103838-0001`) xuất đúng 1 file `905`-byte CSV khớp toàn bộ `18/18` dòng (`day=7, month=6, year=5`), đối soát `8` giao dịch và `10,084,500 VND`.
    - Ngày `30/12/2026` (`tests/S1-17-run.md`): chạy `test_spark_batch_s1_10.py --with-hdfs` đạt **`[S1-10] ALL TESTS PASSED`** (kiểm chứng Parquet mẫu, Silver rỗng, ngày sai lịch, vòng đọc/ghi HDFS và idempotency).
- **Kết quả chạy chốt trên tập Silver đầy đủ (`S1-12` / `S1-16`):** `[TODO: Chèn log chạy spark-submit trên Silver thật từ luồng S1-05 -> S1-09 trong buổi E2E và kết quả WebHDFS op=OPEN]`
- **Mô-đun phân tích mở rộng tách biệt (`S1-20`, `S2-06`, `S2-08`, `S2-09`):**
  - `spark/batch/extended_analytics.py` (**Q1, Q3, Q4**): hỗ trợ cả `--engine spark` và `--engine python` offline, nâng cấp Q4 phân tách `baseline_fraud_rate_pct`, ngưỡng cỡ mẫu `min_tx_threshold` và trạng thái `review_status`.
  - `spark/batch/q2_q6_city_large_analytics.py` (**Q2, Q6**, nhánh `feature/S2-06-S2-08-q2-q6-q8-analytics`) + bảng tham chiếu địa lý `data/sample/us_city_geography_reference.csv`.
  - `spark/batch/q8_weekday_weekend_analytics.py` (**Q8**, nhánh `feature/S2-06-S2-08-q2-q6-q8-analytics`) chuẩn hóa theo số ngày dương lịch thực tế xuất hiện.

### 4.4. Power BI & Điều phối hằng ngày bằng Airflow (TV4 & TV1 — `S1-04`, `S1-11`, `S1-13`, `S1-14`, `S1-15`, `S2-04`)
- **Kết quả kiểm tra kết nối HDFS & quyền Power BI (`S1-04`, `17–18/12/2026` tại `powerbi/S1-04-access-check.md`):**
  - Phương án chính: Connector **Hadoop File (HDFS)** trỏ `http://localhost:9870` (khai báo `127.0.0.1 namenode datanode` trong `hosts` Windows và lọc rõ `[Name] = "merchant_totals.csv"` tránh nhầm `smoke_test_gold.csv`).
  - Làm mới trên Power BI Service qua **On-premises Data Gateway (Personal mode)** đã kiểm chứng On-demand refresh, Scheduled refresh (`07:00 UTC+7`) và Refresh API qua `MicrosoftPowerBIMgmt`. Do tenant trường không cấp Service Principal không tương tác, `S1-15` kết hợp Scheduled refresh ngay sau DAG Airflow (`06:00 UTC+7`).
- **Airflow DAG lịch ngày (`S1-13` — PR #10 & chạy lại `30/12/2026`):**
  - `airflow/dags/credit_card_daily.py` (`06:00 Asia/Ho_Chi_Minh`, `catchup=False`, `max_active_runs=1`) chạy chuỗi `fetch_fx_rate` → `run_spark_batch_gold_export` → `refresh_powerbi_dataset` (tạm `skipped` chờ TV4 gắn `S1-15`).
  - Đã pass toàn diện ngày `29/12/2026` (`tests/S1-13-run.md`: scheduled `60.70s`, manual rerun `49.91s`, scheduler `06:00 +07` `67.48s`, lỗi FX chặn downstream) và chạy lại pass ngày `30/12/2026` (`tests/S1-17-run.md`).
- **Báo cáo Power BI (`S1-11`, `S1-14`), Refresh (`S1-15`) & Dashboard Realtime (`S2-04`):** `[TODO: Bổ sung mô tả trang Merchant, slicer day/month/year, ảnh Power BI khớp Gold thật, kết quả S1-15 và ảnh trước/sau dashboard realtime từ TV4]`

---

## 5. Hướng dẫn cài đặt & tái lập (Runbook)

```bash
# 1. Clone repo và tạo .env cục bộ (không commit .env)
git clone https://github.com/NotTodaySirr/credit-card-streaming-analytics.git
cd credit-card-streaming-analytics
cp .env.example .env

# 2. Build & khởi động hạ tầng Docker (chọn full hoặc từng profile)
docker compose --profile all up -d --build

# 3. Khởi tạo cấu trúc thư mục HDFS chuẩn
docker exec odap-namenode bash /opt/hadoop-scripts/init-hdfs.sh

# 4. Chạy kiểm thử nền tảng (offline + HDFS + Batch + Airflow)
python -m unittest tests/test_sample_data_s1_03.py tests/test_s1_20_expected_math.py tests/test_fx_rate.py tests/test_s108.py tests/test_s109.py -v
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/tests/test_spark_hdfs.py
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/tests/test_spark_batch_s1_10.py --with-hdfs

# 5. Chạy luồng thời gian thực, Batch & Airflow hằng ngày
# 5a. Cập nhật tỷ giá USD/VND hằng ngày (S1-07)
docker compose exec spark-master /opt/spark/bin/spark-submit --master "local[1]" /opt/spark-apps/fx/fetch_fx_rate.py

# 5b. Chạy POS Kafka Producer (S1-05, trên host sau khi cài producer/requirements.txt)
python -m producer.pos_producer --csv data/sample/sample_pos_transactions.csv

# 5c. Chạy Spark Structured Streaming lọc, quy đổi & ghi Silver/Quarantine (S1-09)
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" --conf spark.jars.ivy=/tmp/ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 /opt/spark-apps/streaming/silver_stream.py

# 5d. Chạy Spark Batch xuất Gold CSV (S1-12) hoặc bật lịch ngày Airflow (S1-13)
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/batch/aggregate_merchant_totals.py
docker compose exec airflow-scheduler airflow dags unpause credit_card_daily

# 5e. Chạy phân tích mở rộng Q1/Q3/Q4 (offline trên S2-01 hoặc trên HDFS thật)
python spark/batch/extended_analytics.py --engine python --silver-path data/sample/synthetic_pos_transactions.csv --silver-format pos_csv --fx-rate 25000 --min-tx-threshold 20 --output-dir /tmp/analytics_s2_01
```

---

## 6. Kết quả kiểm thử, đối soát & xử lý lỗi (`S1-16`, `S1-17`)

### 6.1. Bảng đối soát mốc chuẩn (`S1-02`/`S1-03`, `S2-01` giả lập & toàn bộ CSV đính kèm ở tỷ giá 25.000)

| Bộ dữ liệu | Input | Silver hợp lệ | `FRAUD` | `POS_ERROR` | `INVALID` / `MALFORMED` | Gold (`day` / `month` / `year`) | Tổng `COUNT` mỗi cấp | Tổng `SUM` VNĐ mỗi cấp |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| **Mẫu `S1-03` / `S1-02` (@25.000)** | 15 | 8 | 2 | 1 | 3 / 1 | `7 / 6 / 5` | `8` | `10,084,500` |
| **Giả lập `S2-01` 4 user (@25.000)** | 54 | 47 | 5 | 2 | 0 / 0 | *Kiểm thử Q1–Q9* | `47` | `69,375,000` |
| **Toàn bộ CSV đính kèm (mốc `S1-02` @25.000)** | 19,963 | 19,362 | 27 | 574 | 0 / 0 | `17,299 / 6,735 / 2,067` | `19,362` | `39,038,851,500` |
| **Chạy thật E2E (`S1-16` @tỷ giá VCB)** | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` |

### 6.2. Minh chứng kiểm thử bắt buộc
- [x] **HDFS đọc/ghi Parquet & CSV bằng Spark (`S1-06`):** Pass ngày `13/12/2026` (`docs/handoff-S1-06-hdfs.md`) và chạy lại pass ngày `30/12/2026` (`tests/S1-17-run.md`).
- [x] **Power BI đọc HDFS, Gateway & Refresh (`S1-04`):** Pass ngày `17–18/12/2026` (`powerbi/S1-04-access-check.md`).
- [x] **Đối soát mẫu `S1-03` & toàn bộ unit test host:** `29/29` unit test trên host pass ngày `30/12/2026` (`tests/S1-17-run.md`), cộng thêm bộ test Sprint 2 (`test_s1_20_expected_math.py`, `test_synthetic_data.py`, `test_s2_06_q2_q6.py`, `test_s2_08_q8.py`).
- [x] **Producer chu kỳ ngẫu nhiên 1–5s (`S1-05` & `S2-01`):** Chạy thật ngày `30/12/2026` đạt `13` ACK / offsets `0..12` (`tests/S1-17-run.md`) và ngày `31/12/2026` đạt `54` ACK / offsets `0..53` trên tập `S2-01` (`data/sample/S2-01-synthetic.md`).
- [x] **Tỷ giá VCB chính & dự phòng Web Scraping (`S1-07`):** `4/4` unit test pass; chạy thật lấy tỷ giá VCB API `25,790 VND/USD` (`29/12/2026`) và `25,780 VND/USD` (`30/12/2026`), ca lỗi cả hai nguồn + cache trống chặn thành công downstream.
- [x] **Lọc fraud/lỗi & khởi động lại với checkpoint (`S1-08`, `S1-09`):** Pass ngày `30/12/2026` (`tests/S1-17-run.md`): S1-08 đọc `15` message (`13 SCHEMA_OK`, `1 INVALID_RECORD`, `1 MALFORMED_JSON`); S1-09 restart checkpoint `7→8` Silver và `6→7` Quarantine.
- [x] **Spark Batch idempotent & Airflow DAG lịch ngày (`S1-10`, `S1-13`, `S1-17`):** `test_spark_batch_s1_10.py --with-hdfs` đạt `ALL TESTS PASSED` ngày `30/12/2026`; `airflow dags test credit_card_daily` khớp 18/18 dòng Gold CSV (`tests/S1-13-run.md`, `tests/S1-17-run.md`); `[TODO: bổ sung lượt chạy chốt trên tập Silver đầy đủ S1-12 & ảnh WebHDFS]`.
- [ ] **Power BI hiển thị số liệu mới khớp Gold, Refresh & Dashboard Realtime (`S1-11`, `S1-14`, `S1-15`, `S1-16`, `S2-04`):** `[TODO: chèn ảnh báo cáo Power BI thật, log refresh và ảnh realtime trước/sau từ TV4]`

### 6.3. Danh sách lỗi phát sinh & khắc phục (`S1-17` — PR #11)
| STT | Khâu | Mô tả sự cố | Nguyên nhân & Cách khắc phục | Trạng thái |
| :-: | :--- | :--- | :--- | :---: |
| 1 | HDFS / Windows | WebHDFS `op=OPEN` lỗi `Could not resolve host: datanode` | Redirect sang hostname container; thêm `127.0.0.1 namenode datanode` vào `hosts` Windows | Đã xử lý |
| 2 | Docker Desktop | Port proxy kẹt `Empty reply from server` sau restart container | Chạy `docker compose ... up -d --force-recreate` | Đã xử lý |
| 3 | Power BI Gateway | `RelayNotFoundException` khi mở lại configurator nhiều lần | Không mở lại configurator, giữ gateway chạy ổn định 3–5 phút để Service nhận `Running on` | Đã xử lý |
| 4 | Kafka Docker Volume | Broker non-root không ghi được `/tmp/kraft-combined-logs` trên volume mới | Bổ sung service `kafka-init` (`chown -R 1000:1000`) chạy trước `kafka` (`S1-05`) | Đã xử lý |
| 5 | Airflow / Spark Image | Script khởi động Spark báo `ps: command not found` trong container Airflow | Cài bổ sung `procps` và chuyển lại user `airflow` trong `infra/airflow/Dockerfile` (`S1-13`) | Đã xử lý |
| 6 | Môi trường test host (`E1` — `S1-17`) | `test_pos_producer.py` lỗi `No module named 'dotenv'` | Tạo `.venv` (Python 3.12), cài `producer/requirements.txt tzdata` → pass `9/9` | Đã xử lý |
| 7 | Docker engine (`E2` — `S1-17`) | Không kết nối được Docker pipe khi chạy tích hợp | Bật Docker Desktop và khởi chạy profile `kafka`, `hdfs`, `spark` → toàn bộ `Up (healthy)` | Đã xử lý |
| 8 | Spark test trên host (`E3` — `S1-17`) | `test_spark_hdfs.py` & `test_spark_batch_s1_10.py` lỗi thiếu `pyspark` khi chạy trên host | Chạy bằng `spark-submit` trong container `odap-spark-master` → pass cả 2 file (gồm `--with-hdfs`) | Đã xử lý |
| 9 | Airflow env (`E4` — `S1-17`) | `docker exec --env-file .env` lỗi thiếu file `.env` | Tạo `.env` từ `.env.example` (gitignored), khởi động profile `airflow` → DAG pass toàn bộ | Đã xử lý |
| 10 | `[TODO: S1-16/S2 E2E]` | `[TODO: Bổ sung các lỗi E2E cuối cùng nếu phát sinh]` | `[TODO]` | `[TODO]` |

---

## 7. Phân tích mở rộng `(*)` — Bộ câu hỏi Q1–Q10 (`S1-20` & Sprint 2)

> **Nguyên tắc tách bạch nguồn dữ liệu:** Để bảo đảm tính khoa học, phần dưới tách riêng rõ ràng hai nguồn số liệu:
> 1. **Tập giả lập `S2-01` (`data/sample/synthetic_pos_transactions.csv`, `54` dòng, `4` user, tỷ giá cố định `25.000 VND/USD`):** Dữ liệu giả lập có chủ đích để **kiểm chứng logic thuật toán Q1–Q9** (không dùng để suy luận xu hướng dân số hay gian lận ngoài đời thực).
> 2. **Tập dữ liệu gốc (`19.963` dòng) & luồng E2E/Realtime:** Dùng để rút ra nhận xét thực nghiệm và khuyến nghị vận hành ở Q10 (được điền hoàn chỉnh sau buổi chạy E2E `SCRUM-19` / `SCRUM-34`).

### 7.1. Q1 — Phân bố giao dịch theo khung giờ & phát hiện khung giờ bất thường (`S1-20` / `S2-09`)
- **Phương pháp (`spark/batch/extended_analytics.py` → `hourly_transactions.csv`):** Tổng hợp đủ **24 khung giờ (`00–23`)** theo thời gian sự kiện (`transaction_time` của Silver), điền `0` cho giờ không có giao dịch để không làm lệch trung bình/độ lệch chuẩn; tính `z_score_count` và gắn cờ `is_peak_hour`, `is_abnormal_hour` khi `|z_score_count| >= 2.0`.
- **Kết quả kiểm chứng trên `S2-01` (`47` giao dịch Silver @ `25.000`):**
  - Khung giờ cao điểm & bất thường duy nhất là **giờ `12` (`12:00–12:59`)**: **`16`** giao dịch (`34.04%` tổng số giao dịch), tổng **`6,000,000 VND`**, `z_score_count = +3.6615` (`is_peak_hour = true`, `is_abnormal_hour = true`).
  - Các khung giờ hoạt động kế tiếp: giờ `08` (`8` tx, `17.02%`, `3,000,000 VND`, `z = 1.5754`), giờ `18` (`8` tx, `17.02%`, `3,000,000 VND`, `z = 1.5754`), giờ `16` (`6` tx, `12.77%`, `750,000 VND`).
  - Đáng chú ý về giá trị: **giờ `19`** chỉ có `2` giao dịch (`4.26%` số lượng) nhưng đạt **`55,000,000 VND`** (`avg = 27,500,000 VND/tx`), khớp trực tiếp với các giao dịch giá trị lớn ở Q6; **giờ `14`** có `1` giao dịch hoàn tiền `-625,000 VND`.
- **Kết quả trên tập dữ liệu gốc:** `[TODO: Chèn bảng top khung giờ & nhận xét sau khi chạy trên tập Silver gốc trong buổi E2E]`

### 7.2. Q2 — Thành phố có tổng giá trị giao dịch cao nhất & liên hệ vị trí địa lý/dân số (`S2-06` / `SCRUM-30`)
- **Phương pháp (`spark/batch/q2_q6_city_large_analytics.py`, chi tiết tại `docs/analytics-S2-06-q2-q6.md`):** Xếp hạng `Merchant City` vật lý theo `total_amount_vnd` (giữ dấu âm hoàn tiền) bằng `DENSE_RANK()`, **tách riêng kênh `ONLINE`** ra dòng/nhóm riêng (`channel_type = ONLINE`) để không so lẫn với thành phố thực, và đối chiếu phân vùng địa lý qua bảng tham chiếu `data/sample/us_city_geography_reference.csv` (`Merchant State`, vùng địa lý, nhóm quy mô đô thị).
- **Kết quả kiểm chứng trên `S2-01` (@ `25.000`):**
  - **Hạng 1:** `Miami` (`FL`) — **`63,375,000 VND`**, `21` giao dịch (chiếm `91.35%` tổng giá trị ròng).
  - **Hạng 2:** `Seattle` (`WA`) — **`4,750,000 VND`**, `22` giao dịch (`6.85%` tổng giá trị ròng).
  - **Kênh tách riêng:** `ONLINE` — **`1,250,000 VND`**, `4` giao dịch (`1.80%`).
  - `Austin` không có giao dịch Silver nào (`0` thành công, `1` `FRAUD`) nên không xuất hiện trong bảng Q2.
- **Giới hạn phân tích nhân khẩu học:** Dữ liệu POS gốc chỉ có `Merchant City`, `Merchant State`, `Zip`, **không có cột dân số hay mật độ dân cư**; mọi nhận xét liên hệ dân số chỉ được thực hiện khi kết nối nguồn độc lập bên ngoài (vd. U.S. Census) và ghi rõ nguồn/năm tham chiếu.
- **Kết quả trên tập dữ liệu gốc:** `[TODO: Chèn Top thành phố trên tập dữ liệu gốc & đối chiếu bảng địa lý sau buổi E2E]`

### 7.3. Q3 — Xếp hạng Merchant theo số lượng và tổng giá trị giao dịch (`S1-20` / `S2-09`)
- **Phương pháp (`spark/batch/extended_analytics.py` → `merchant_ranking.csv`):** Dùng `DENSE_RANK()` cho cả `rank_by_amount` và `rank_by_count` để xử lý đồng hạng nhất quán, kèm giá trị trung bình (`avg_amount_vnd`) và tỷ trọng `%`.
- **Kết quả kiểm chứng trên `S2-01` (@ `25.000`):**

| Merchant Name | `rank_by_amount` | `rank_by_count` | Tổng VNĐ ròng | Số giao dịch | Trung bình / GD (VNĐ) | Tỷ trọng VNĐ | Tỷ trọng SL |
| :--- | :---: | :---: | ---: | ---: | ---: | ---: | ---: |
| `9002` *(Miami)* | **1** | 2 | `63,375,000` | `21` | `3,017,857.14` | `91.35%` | `44.68%` |
| `9001` *(Seattle)* | 2 | **1** | `4,750,000` | `22` | `215,909.09` | `6.85%` | `46.81%` |
| `9003` *(ONLINE)* | 3 | 3 | `1,250,000` | `4` | `312,500.00` | `1.80%` | `8.51%` |

- **Nhận xét logic:** Bảng xếp hạng minh họa rõ sự khác biệt giữa **merchant dẫn đầu số lượng (`9001`, 22 GD giá trị nhỏ)** và **merchant dẫn đầu giá trị ròng (`9002`, 21 GD có 2 giao dịch lớn cuối tuần)** — lý do báo cáo cần song song hai chỉ số `SUM` và `COUNT`.
- **Kết quả trên tập dữ liệu gốc:** `[TODO: Chèn Top 10 Merchant theo SUM & COUNT trên tập dữ liệu gốc sau buổi E2E]`

### 7.4. Q4 — Tỷ lệ giao dịch gian lận theo Thành phố & Merchant (`S1-20` / `S2-09`)
- **Phương pháp (`spark/batch/extended_analytics.py` → `fraud_rate_by_city.csv`, `fraud_rate_by_merchant.csv`):**
  - Công thức: `fraud_rate_pct = 100 × fraud_count / total_pre_filter_tx`, với `total_pre_filter_tx = valid_count + fraud_count + pos_error_count` (không tính `MALFORMED_JSON`/`INVALID_RECORD` thiếu khóa nghiệp vụ; giải mã `raw_value: binary` sau khi lọc `reason IN ('FRAUD', 'POS_ERROR')`).
  - **Chống nhiễu cỡ mẫu nhỏ (`1/1`) & đối chiếu baseline:** Tính `baseline_fraud_rate_pct` toàn tập, hiệu số `rate_diff_vs_baseline_pp`, kiểm tra cỡ mẫu tối thiểu (`meets_min_tx_threshold`, mặc định `20`), và chỉ gắn `is_abnormal_fraud_rate = true` (`review_status = ABNORMAL_REVIEW`) khi **vừa đủ cỡ mẫu tối thiểu vừa vượt `baseline × fraud_rate_multiplier`**. Nhóm không đủ cỡ mẫu được gắn `INSUFFICIENT_SAMPLE` để tránh ảo giác `100%`.
- **Kết quả kiểm chứng trên `S2-01` (`baseline = 5 / 54 = 9.26%`, `min_tx_threshold = 20`):**

| Thành phố / Merchant | `fraud_count` | `pos_error_count` | `valid_count` | `total_pre_filter_tx` | Tỷ lệ fraud | Chênh lệch vs baseline | Đủ mẫu (`≥20`) | Trạng thái (`review_status`) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | :---: | :--- |
| `Seattle` / `9001` | 4 | 0 | 22 | 26 | **15.38%** | `+6.13 pp` | Có | **`ABNORMAL_REVIEW`** |
| `Miami` / `9002` | 0 | 2 | 21 | 23 | `0.00%` | `-9.26 pp` | Có | `NORMAL_SUFFICIENT_SAMPLE` |
| `Austin` / `9004` | 1 | 0 | 0 | 1 | `100.00%` | `+90.74 pp` | Không | **`INSUFFICIENT_SAMPLE`** |
| `ONLINE` / `9003` | 0 | 0 | 4 | 4 | `0.00%` | `-9.26 pp` | Không | `INSUFFICIENT_SAMPLE` |

- **Kết quả trên tập dữ liệu gốc:** `[TODO: Chèn bảng tỷ lệ fraud theo City & Merchant trên tập Silver + Quarantine gốc sau buổi E2E]`

### 7.5. Q5 — Phát hiện người dùng giao dịch tần suất cao bất thường (`S2-05` / `SCRUM-29` — TV2)
- **Định nghĩa & mốc kiểm chứng `S2-01`:** Đếm cụm `≥ 3` giao dịch **thành công** theo từng **`User`** (không tách theo `Card`) trong cửa sổ trượt đóng `5` phút (`≤ 300` giây), đối chiếu độ nhạy với cửa sổ `3` phút (`180` giây). Trên `S2-01`, kỳ vọng phát hiện User `101` ngày thứ Sáu (đổi thẻ lúc `10:00`, `10:02`, `10:04`) và User `103` ngày thứ Bảy (`300s`), loại User `103` ngày Chủ nhật (`301s`); cửa sổ `3` phút không bắt được cụm nào.
- **Kết quả triển khai & số liệu tập gốc:** `[TODO: Ghép kết quả, bảng kiểm chứng và nhận xét từ TV2 (SCRUM-29)]`

### 7.6. Q6 — Giao dịch giá trị lớn bất thường (`S2-06` / `SCRUM-30`)
- **Phương pháp (`spark/batch/q2_q6_city_large_analytics.py`, chi tiết tại `docs/analytics-S2-06-q2-q6.md`):** Chỉ xét giao dịch mua hợp lệ có `amount_vnd > 0` (**loại hoàn tiền âm** để không méo phân phối), hỗ trợ ngưỡng cố định kiểm thử (`--large-threshold-vnd 12500000`, tương đương `\$500` ở `25.000`) và ngưỡng phân vị (`P95`/`P99`) trên tập lớn; báo cáo tỷ trọng theo số lượng, theo giá trị dương, phân bố theo giờ và ngày trong tuần.
- **Kết quả kiểm chứng trên `S2-01` (ngưỡng `12,500,000 VND`, `46` giao dịch mua dương = `70,000,000 VND`, loại `1` hoàn tiền `-625,000 VND`):**
  - Có **`2 / 46` (`4.35%`)** giao dịch mua đạt ngưỡng lớn, đóng góp **`55,000,000 VND` (`78.57%` tổng giá trị mua dương)**:
    - Thứ Bảy `02/01/2026` lúc `19:00`: `25,000,000 VND` (`$1,000`, `Miami` / `9002`).
    - Chủ nhật `03/01/2026` lúc `19:00`: `30,000,000 VND` (`$1,200`, `Miami` / `9002`).
  - `100%` giao dịch lớn trên tập kiểm thử tập trung vào **khung giờ `19:00` cuối tuần tại `Miami`**.
- **Kết quả trên tập dữ liệu gốc:** `[TODO: Chèn ngưỡng P95/P99 & kết quả giao dịch lớn trên tập dữ liệu gốc sau buổi E2E]`

### 7.7. Q7 — Phân bố gian lận theo khung giờ và địa điểm (`S2-07` / `SCRUM-31` — TV2)
- **Định nghĩa & mốc kiểm chứng `S2-01`:** Phân tích đồng thời khung giờ và địa điểm (`Merchant City`) của các giao dịch gian lận kèm tỷ lệ trên tổng lượt thử trong cùng khung giờ. Trên `S2-01`, kỳ vọng `5/5` gian lận tập trung tại **giờ `21`** (`4` ở `Seattle`, `1` ở `Austin`) trên tổng `9` attempt của giờ `21` (`55.56%`).
- **Kết quả triển khai & số liệu tập gốc:** `[TODO: Ghép kết quả, bảng ma trận giờ × địa điểm và nhận xét từ TV2 (SCRUM-31)]`

### 7.8. Q8 — So sánh hành vi giao dịch ngày trong tuần và cuối tuần (`S2-08` / `SCRUM-32`)
- **Phương pháp (`spark/batch/q8_weekday_weekend_analytics.py`, chi tiết tại `docs/analytics-S2-08-q8.md`):** Phân loại `weekday` (Thứ 2–Thứ 6) và `weekend` (Thứ 7–Chủ nhật) theo ngày giao dịch gốc; **chuẩn hóa theo số ngày dương lịch thực tế xuất hiện (`observed_days`)** trong từng nhóm để tránh thiên lệch tỷ lệ `5 ngày : 2 ngày` khi so sánh tổng thô.
- **Kết quả kiểm chứng trên `S2-01` (`2` ngày trong tuần: Thứ 6 `01/01` & Thứ 2 `04/01`; `2` ngày cuối tuần: Thứ 7 `02/01` & Chủ nhật `03/01` @ `25.000`):**

| Nhóm ngày | Số ngày quan sát | Số giao dịch | Tổng VNĐ ròng | GD / ngày | VNĐ / ngày | Trung bình / GD (VNĐ) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: |
| **`weekday`** | 2 | `21` | `6,625,000` | `10.50` | `3,312,500.00` | `315,476.19` |
| **`weekend`** | 2 | `26` | `62,750,000` | `13.00` | `31,375,000.00` | `2,413,461.54` |
| **Chênh lệch (`weekend` vs `weekday`)** | — | `+5` | `+56,125,000` | **`+23.81%`** | **`+847.17%`** | **`+665.02%`** |

- **Kết quả trên tập dữ liệu gốc:** `[TODO: Chèn bảng so sánh weekday vs weekend chuẩn hóa trên tập dữ liệu gốc sau buổi E2E]`

### 7.9. Q9 — Phân bố gian lận và lỗi giao dịch theo khách hàng (`S2-07` / `SCRUM-31` — TV2)
- **Định nghĩa & mốc kiểm chứng `S2-01`:** Tổng hợp theo `User` giữ nguyên cả hai cờ nguyên bản (`Is Fraud?` và `Errors?`, mỗi attempt đếm đúng một lần cho từng cờ để không bỏ sót bản ghi vừa fraud vừa lỗi POS). Trên `S2-01`, kỳ vọng User `104` có `5` fraud + `1` raw POS error, User `102` có `2` raw POS error, trung bình toàn tập là `1.25` fraud và `0.75` POS error mỗi user.
- **Kết quả triển khai & số liệu tập gốc:** `[TODO: Ghép kết quả phân bố theo User và nhận xét từ TV2 (SCRUM-31)]`

### 7.10. Q10 — Đề xuất tối ưu hóa hệ thống xử lý và vận hành kinh doanh (`S2-09` / `SCRUM-33`)
*(Khung đề xuất gắn trực tiếp với số liệu pipeline và phát hiện Q1–Q9; sẽ hiệu chỉnh định lượng cuối cùng sau khi ghép số liệu tập gốc, độ trễ `SCRUM-27` và dashboard realtime `SCRUM-28`)*:

1. **Tối ưu hiệu năng & kiến trúc xử lý thời gian thực:**
   - **Tách rõ đường nóng (Realtime) và đường lạnh (Batch Gold):** Giữ Silver Parquet + Gold CSV làm nguồn sự thật đối soát cuối ngày, đồng thời phục vụ cảnh báo & KPI tức thì qua realtime sink riêng (`SCRUM-27`, `SCRUM-28`) mà không ảnh hưởng lịch Airflow `06:00 UTC+7`.
   - **Cân chỉnh micro-batch, partition và quản lý file nhỏ HDFS:** Tăng số partition Kafka khi mở rộng vượt 1 máy POS, bổ sung định kỳ tác vụ gộp file nhỏ (compaction) trên `/credit_card/silver` và phân vùng theo `year/month` khi dữ liệu tăng sang hàng triệu dòng để giảm chi phí quét Spark Batch.
   - **Đo lường độ trễ đầu-cuối (E2E latency):** `[TODO: Chèn số liệu đo độ trễ thực tế từ Kafka timestamp tới hiển thị dashboard từ SCRUM-27 & ảnh trước/sau từ SCRUM-28]`
2. **Khuyến nghị kiểm soát gian lận & vận hành kinh doanh:**
   - **Cảnh báo gian lận đa điều kiện thay vì quy tắc đơn lẻ:** Kết hợp ngưỡng cỡ mẫu tối thiểu + vượt baseline (Q4), khung giờ rủi ro cao (Q7), cụm tần suất cao theo `User` xuyên thẻ (Q5) và lịch sử tích lũy theo khách hàng (Q9) để giảm báo động giả (`1/1` như `Austin` ở Q4) đồng thời bắt sớm chuỗi giao dịch bất thường.
   - **Xác thực bổ sung (step-up authentication) cho giao dịch giá trị lớn theo bối cảnh thời gian:** Gắn ngưỡng động (P95/P99 của Q6) kết hợp khung giờ/cuối tuần (Q1, Q8) để yêu cầu OTP/3DS cho giao dịch vượt chuẩn mà không làm gián đoạn giao dịch nhỏ thường ngày.
   - **Giám sát lỗi thiết bị POS tách biệt với gian lận:** Theo dõi riêng tỷ lệ `POS_ERROR` theo merchant/thành phố (tách khỏi `FRAUD`) để sớm phát hiện đầu đọc thẻ lỗi (vd. `Bad PIN`, `Technical Glitch`) và cải thiện tỷ lệ giao dịch thành công.
   - **Phân tầng chiến lược đối tác Merchant:** Dựa trên ma trận `SUM` × `COUNT` (Q3) và phân bố địa lý/kênh `ONLINE` (Q2) để phân nhóm merchant chủ lực về doanh số vs chủ lực về tần suất, phục vụ chương trình hoàn tiền, hạn mức và dự phòng tải hạ tầng vào giờ cao điểm (Q1).

---

## 8. Giới hạn dữ liệu & Hạn chế vận hành

1. **Dữ liệu nguồn lịch sử (2002–2015+):** Ngày giao dịch gốc trong CSV thuộc quá khứ, trong khi tỷ giá USD/VND được lấy theo ngày xử lý hiện tại (`Asia/Ho_Chi_Minh`) theo yêu cầu bài toán — do đó số tiền VNĐ phản ánh quy đổi theo tỷ giá hiện hành, không phải tỷ giá lịch sử tại năm giao dịch.
2. **Tách biệt kết luận giữa tập giả lập `S2-01` và tập dữ liệu gốc:** Tập `S2-01` (54 dòng) được thiết kế nhằm kiểm thử đúng các trường hợp biên của Q1–Q9; chỉ dùng để xác nhận tính đúng đắn của thuật toán, không suy diễn thành kết luận kinh doanh thực tế.
3. **Giao dịch âm (hoàn tiền/đảo giao dịch):** Theo `S1-02`, giao dịch âm hợp lệ (vd. `$-99.00`, `$-25.00`) vẫn được giữ nguyên dấu khi cộng `SUM` và tính `1` trong `COUNT` ở Gold/Q1/Q2/Q3/Q8, nhưng được loại trừ khỏi tập mua hàng dương khi tính phân vị giao dịch lớn Q6.
4. **Môi trường Power BI Gateway cục bộ:** Do HDFS chạy trên Docker `localhost` và tài khoản trường không cấp Service Principal cho Power BI API, quá trình tự động làm mới trên Power BI Service phụ thuộc vào máy host TV4 đang bật, Docker containers hoạt động và Personal Gateway đang online.
5. **Dữ liệu định danh ẩn danh & thiếu dữ liệu dân số:** `Merchant Name` là mã số chuỗi 64-bit có dấu âm (luôn phải nạp kiểu **Text** trên Power BI), và tệp CSV gốc không chứa dữ liệu dân số thành phố nên phân tích liên hệ dân số ở Q2 yêu cầu nguồn ngoài độc lập.
