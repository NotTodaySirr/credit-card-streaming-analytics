# BÁO CÁO ĐỒ ÁN MÔN HỌC — CSC17106 (HD10)
## Hệ thống Xử lý & Phân tích Dữ liệu Giao dịch Thẻ Tín dụng Thời gian thực

> **Trạng thái: BẢN NHÁP GẦN HOÀN CHỈNH (WIP — cập nhật 02/01/2027).** Đã tích hợp đầy đủ kiến trúc, triển khai, runbook, biên bản kiểm thử `S1-01`–`S1-11`, `S1-13`, `S1-17`, `S2-01`, `S2-02`, `S2-03` (live feed `p95 = 2,688 ms`), `S2-05`, `S2-06`, `S2-07`, `S2-08`, và **trọn bộ 10/10 câu phân tích Q1–Q10 trên cả tập giả lập `S2-01` lẫn tập dữ liệu gốc `19,963` dòng**. Các thẻ `[TODO]` còn lại chỉ chờ: merge `S1-14` + hoàn tất `S1-15` & Dashboard Realtime `S2-04` (`SCRUM-28` từ TV4), biên bản E2E trên HDFS thật (`S1-16` / `SCRUM-19` từ TV1), và điền Họ tên/MSSV 4 thành viên. Xem danh sách chi tiết tại [`docs/tv3-pending-status.md`](./tv3-pending-status.md).

- **Môn học:** CSC17106 – Xử lý phân tích dữ liệu trực tuyến
- **Mã đề:** HD10 (`TH #9 – #10`)
- **Giảng viên phụ trách:** Phạm Minh Tú (`pmtu@fit.hcmus.edu.vn`)
- **Kho mã nguồn:** `https://github.com/NotTodaySirr/credit-card-streaming-analytics`

### Thông tin nhóm thực hiện

| Vai trò | Họ và tên | MSSV | GitHub / Jira | Phân công chính |
| :---: | :--- | :---: | :--- | :--- |
| **TV1** | `[TODO: Điền họ tên TV1]` | `[TODO: Điền MSSV]` | `NotTodaySirr` (`Tuan Vo`) | Hạ tầng Docker, Kafka POS Producer, HDFS, Airflow DAG, `S2-01`, Live Feed `S2-03`, E2E (`S1-01`, `S1-05`, `S1-06`, `S1-13`, `S1-16`, `S2-01`, `S2-03`) |
| **TV2** | `[TODO: Điền họ tên TV2]` | `[TODO: Điền MSSV]` | `SaintKaiser` (`Võ Quốc Triệu`) | Hợp đồng dữ liệu, tỷ giá VCB, Spark Streaming, `S1-17`, `S2-02`, phân tích Q5/Q7/Q9 (`S1-02`, `S1-07`, `S1-08`, `S1-09`, `S1-17`, `S2-02`, `S2-05`, `S2-07`) |
| **TV3** | `[TODO: Điền họ tên TV3]` | `[TODO: Điền MSSV]` | `vothang4105` | Dữ liệu mẫu & ca tính tay, Spark Batch Gold CSV, phân tích Q1/Q2/Q3/Q4/Q6/Q8/Q10, báo cáo & vấn đáp (`S1-03`, `S1-10`, `S1-12`, `S1-18`, `S1-20`, `S2-06`, `S2-08`, `S2-09`) |
| **TV4** | `[TODO: Điền họ tên TV4]` | `[TODO: Điền MSSV]` | `venncoder08` (`Vinh Khánh`) | Kiểm tra kết nối HDFS/Power BI, báo cáo Power BI `S1-11`/`S1-14`, Refresh `S1-15`, Dashboard Realtime `S2-04`, đóng gói Moodle (`S1-04`, `S1-11`, `S1-14`, `S1-15`, `S1-19`, `S2-04`) |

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
6. **Phân tích mở rộng `(*)` & Luồng hiển thị thời gian thực (Sprint 2):** Triển khai trọn bộ **Q1–Q10** tách riêng khỏi bảng Gold lõi, kèm truy vấn Spark Streaming độ trễ thấp `1s` đẩy số liệu tức thời vào SQLite HTTP API (`S2-03`) cho Dashboard Realtime (`S2-04`).

---

## 2. Kiến trúc hệ thống & Công nghệ

### 2.1. Sơ đồ luồng dữ liệu (Batch cuối ngày + Đường nóng Realtime Sprint 2)

```mermaid
flowchart LR
    CSV["POS CSV (15 cột)"] -->|"1–5s random delay"| PRODUCER["Kafka Producer (TV1)"]
    PRODUCER -->|"JSON UTF-8 (pos_transactions)"| KAFKA["Apache Kafka 3.8.1 KRaft"]
    FX["VCB FX Fetcher: API/XML + Scrape Fallback (TV2)"] -->|"/credit_card/fx_rates"| HDFS_FX[("HDFS FX")]
    KAFKA -->|"Trigger 30s (Batch/HDFS path)"| STREAM["PySpark Streaming Silver/Quarantine (TV2)"]
    KAFKA -->|"Trigger 1s (Hot path - S2-03)"| LIVE_STREAM["PySpark Live Stream (TV1)"]
    HDFS_FX --> STREAM
    HDFS_FX --> LIVE_STREAM
    STREAM -->|"Hợp lệ (dd/MM/yyyy, HH:mm:ss, VND)"| HDFS_SILVER[("HDFS Silver Parquet")]
    STREAM -->|"FRAUD / POS_ERROR / INVALID / MALFORMED"| HDFS_QUAR[("HDFS Quarantine")]
    STREAM -->|"Chi tiết kết quả theo User (S2-02)"| HDFS_RES[("HDFS Transaction Results")]
    STREAM -.->|"Fault tolerance"| HDFS_CKPT[("HDFS Checkpoints")]
    LIVE_STREAM -->|"POST /internal/batches (8091, replay-safe)"| LIVE_API["Live SQLite HTTP API (127.0.0.1:8090)"]
    LIVE_API -->|"GET /api/v1/summary (1s poll)"| RT_UI["Realtime Dashboard (TV4 - S2-04)"]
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
| **Apache Spark** | `apache/spark:3.5.4-python3` | Structured Streaming (Silver + Live) + Batch (`spark-sql-kafka-0-10_2.12:3.5.4`) | `localhost:8080`, `7077`, `8082`, `4040` |
| **Live Feed API (`S2-03`)** | `infra/live/Dockerfile` (Python 3.12 + SQLite) | Lưu tổng lũy kế replay-safe theo `(topic, partition, offset)`, cấp JSON tức thời cho Dashboard | `127.0.0.1:8090` (đọc) / `live-api:8091` (ghi nội bộ) |
| **Apache Airflow** | `apache/airflow:2.10.4-python3.11` + `infra/airflow/Dockerfile` | Điều phối lịch ngày (`LocalExecutor`, `Asia/Ho_Chi_Minh`, đóng gói sẵn Spark 3.5.4 + Java + `procps`) | `localhost:8081` / `airflow-webserver:8080` |
| **PostgreSQL** | `postgres:16-alpine` | Metadata DB cho Airflow | Nội bộ `airflow-postgres:5432` |
| **Power BI** | Desktop + Service + Personal Gateway | Trực quan hóa và làm mới báo cáo | Chạy trên máy host TV4 |

### 2.3. Cấu trúc thư mục HDFS chuẩn (`HDFS_BASE_DIR=/credit_card`)

| Đường dẫn HDFS | Nội dung | Bên ghi | Bên đọc |
| :--- | :--- | :--- | :--- |
| `/credit_card/silver` | Giao dịch thành công dạng Parquet (đã quy đổi VNĐ) | TV2 (`S1-09`) | TV3 (`S1-12`, `S1-20`, `S2-06`, `S2-08`) |
| `/credit_card/quarantine` | Giao dịch bị loại (`FRAUD`, `POS_ERROR`, `INVALID_RECORD`, `MALFORMED_JSON`) | TV2 (`S1-08`, `S1-09`) | TV2 (`Q7`/`Q9`), TV3 (`Q4`) |
| `/credit_card/transaction_results` | Bảng kết quả từng giao dịch giữ `user_id` & trạng thái `result` (`S2-02`) | TV2 (`S2-02`) | TV2 (`Q5`, `Q7`, `Q9`) |
| `/credit_card/fx_rates` | Tỷ giá USD/VND theo ngày (giá trị, ngày, nguồn) | TV2 (`S1-07`) | TV2 (`S1-09`), TV1 (`S1-13`, `S2-03`) |
| `/credit_card/gold/merchant_totals.csv` | File CSV UTF-8 đơn có header cho Power BI (`day`, `month`, `year`) | TV3 (`S1-12`) | TV4 (`S1-14`), TV1 (`S1-13`) |
| `/credit_card/gold/analytics/` | Các bảng CSV phân tích mở rộng `(*)` (`Q1`–`Q9`), tách biệt khỏi Gold lõi | TV3 & TV2 | Nhóm / Báo cáo |
| `/credit_card/checkpoints` | Checkpoint của Spark Structured Streaming (`s1-08`, `s1-09`, `s2-03`) | TV2 & TV1 | Spark khôi phục sau restart |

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
4. **Transaction Results (`transaction_results.schema.json` — `S2-02` PR #12 & mở rộng PR #17):**
   - Giữ **18 cột** cho mọi giao dịch hợp lệ cấu trúc trước lọc (`topic`, `partition`, `offset`, `user_id`, `card`, `transaction_date`, `transaction_time`, `result`, `merchant_name`, `merchant_city`, `merchant_state`, `zip`, `mcc`, `use_chip`, `amount_usd`, `pos_errors`, cùng 2 cờ độc lập `is_fraud` và `has_pos_error`) phục vụ Q5, Q7, Q9 mà không làm phá vỡ schema 6 cột của Silver.
5. **Gold (`gold.schema.json` — 1 file CSV UTF-8 tại `/credit_card/gold/merchant_totals.csv`):**
   - Khóa dòng: `(period_grain, period_start, merchant_name)` với `period_grain ∈ {day, month, year}`, `period_start` dạng `yyyy-MM-dd` (ngày giao dịch / đầu tháng / đầu năm).
   - Chỉ số: `total_amount_vnd` (`decimal(38,0)`), `transaction_count` (`long`). Không sinh dòng cho nhóm rỗng; báo lỗi nếu tràn kiểu số.

---

## 4. Triển khai chi tiết từng phân hệ

### 4.1. Hạ tầng Docker, HDFS, Kafka POS Producer, Dữ liệu giả lập `S2-01` & Live Feed `S2-03` (TV1)
- **Hạ tầng Docker & HDFS (`S1-01`, `S1-06`):**
  - `docker-compose.yml` phân profile (`kafka`, `hdfs`, `spark`, `airflow`, `live`, `all`), lưu bền vững dữ liệu qua volume (`kafka_data`, `namenode_data`, `datanode_data`, `airflow_postgres_data`, `live_data`), và có `kafka-init` (`chown -R 1000:1000 /tmp/kraft-combined-logs`).
  - `infra/hadoop/init-hdfs.sh` khởi tạo đủ 5 thư mục chuẩn dưới `/credit_card` (`777`) và pass kiểm thử đọc/ghi Parquet & CSV (`tests/test_spark_hdfs.py`, `docs/handoff-S1-06-hdfs.md` ngày `13/12/2026` và chạy lại pass ngày `30/12/2026` trong `tests/S1-17-run.md`).
- **Kafka POS Producer (`S1-05` — PR #6 & xác minh thật `30/12/2026`):**
  - `producer/pos_producer.py` + `producer/kafka_sink.py` đọc từng dòng CSV gốc đúng 15 key UTF-8, gửi tuần tự partition `0`, đợi ACK rồi nghỉ ngẫu nhiên `[1, 5]` giây.
  - **Minh chứng (`tests/S1-17-run.md`, `30/12/2026`):** `9/9` unit test pass (`tests/test_pos_producer.py`); chạy thật đạt `complete topic=pos_check_1798619722 acknowledged=13` và `PASS: 13 ordered UTF-8 JSON records match the source; partition=0 offsets=0..12`.
- **Dữ liệu giả lập đa người dùng (`S2-01` / `SCRUM-25` — PR #13):**
  - `producer/generate_synthetic_data.py` sinh `54` dòng cho `4` user (`101`–`104`) trên `4` ngày (`01–04/01/2026`) tại `data/sample/synthetic_pos_transactions.csv` kèm đáp án tính tay `synthetic_expected_results.json` (`47` hợp lệ = `69,375,000 VND` @ `25,000`, `5` `FRAUD`, `2` `POS_ERROR`). Pass `4/4` test `tests/test_synthetic_data.py` và replay thật trên Kafka 3.8.1 ngày `31/12/2026` (`offsets=0..53`).
- **Realtime Dashboard Feed & đo độ trễ Kafka (`S2-03` / `SCRUM-27` — PR #14, xác minh `31/12/2026`):**
  - Tách riêng luồng đọc Kafka độ trễ thấp `spark/streaming/live_stream.py` (trigger `1s`, checkpoint riêng `HDFS_CHECKPOINT_DIR/s2-03/<topic>`) gửi batch qua HTTP nội bộ (`live-api:8091/internal/batches`) vào dịch vụ SQLite (`infra/live/server.py`, `infra/live/store.py`) chống trùng lặp theo khóa `(topic, partition, offset)`, và mở cổng loopback `http://127.0.0.1:8090/api/v1/summary` (`Cache-Control: no-store`, không rò rỉ `User`/`Card` hay payload thô) cho TV4 poll mỗi `1s`.
  - **Kết quả đo thật (`tests/S2-03-run.md` & `tests/S2-03-latency.csv`, `54/54` offset trên `S2-01` @ `25,000 VND/USD`):**
    - Độ trễ từ Kafka record timestamp đến lần đọc HTTP thành công đầu tiên: **min `867 ms`**, **median `1,857 ms`**, **p95 `2,688 ms`** (đạt ngân sách feed `≤ 3,000 ms` trong tổng mục tiêu hiển thị `5s`), **max `5,222 ms`** (batch không rỗng đầu tiên).
    - **Chịu lỗi & đối soát Gold:** Khi tắt `live-api` và phát thêm `$10` (offset `54`), Silver & `aggregate_merchant_totals.py` vẫn chạy độc lập đạt `48` giao dịch / `69,625,000 VND` (`9` ngày / `3` tháng / `3` năm); khi bật lại `live-api`, live job khôi phục từ checkpoint (`inserted=1`) khớp `55` attempts / `48` successes / `69,625,000 VND` với Gold; replay toàn bộ 55 offset bằng checkpoint mới ghi nhận `inserted=0` (không nhân đôi).

### 4.2. Tỷ giá USD/VND & Spark Structured Streaming (TV2 — `S1-07`, `S1-08`, `S1-09`, `S1-17`, `S2-02`)
- **Tỷ giá Vietcombank (`S1-07` — PR #7):**
  - `spark/fx/fetch_fx_rate.py` lấy **giá mua chuyển khoản (`Transfer`) USD/VND** mỗi ngày (UTC+7): nguồn chính XML (`VCB_FX_API_URL`), dự phòng Web Scraping HTML (`VCB_FX_SCRAPE_URL`), ghi nguyên tử JSON tại `${HDFS_FX_DIR}/YYYY-MM-DD.json`. Khi cả hai nguồn lỗi thì dùng `cached_last_valid`; nếu cache trống thì thoát khác `0` để chặn downstream.
  - **Minh chứng chạy thật:** `4/4` unit test pass (`tests/test_fx_rate.py`); lấy thành công tỷ giá VCB API thật **`25,790 VND/USD`** (`29/12/2026`, `tests/S1-13-run.md`) và **`25,780 VND/USD`** (`30/12/2026`, `tests/S1-17-run.md`); ca mất cả hai nguồn + cache trống chặn thành công các tác vụ phụ thuộc.
- **Spark Structured Streaming (`S1-08` PR #8, `S1-09` PR #9, mở rộng `S2-02` PR #12):**
  - `spark/streaming/kafka_reader.py` (`S1-08`) kiểm tra hợp đồng Kafka, checkpoint `${HDFS_CHECKPOINT_DIR}/s1-08/<topic>`, phân biệt `SCHEMA_OK`, `MALFORMED_JSON`, `INVALID_RECORD`. Chạy lại ngày `30/12/2026` (`tests/S1-17-run.md`): `15` message (`13 SCHEMA_OK`, `1 INVALID_RECORD`, `1 MALFORMED_JSON`).
  - `spark/streaming/silver_stream.py` (`S1-09` & `S2-02`) lọc và quy đổi VNĐ theo tỷ giá ghim theo `batch_id`, ghi nguyên tử Parquet vào `/credit_card/silver` (6 cột), `/credit_card/quarantine` (5 cột: `topic`, `partition`, `offset`, `raw_value`, `reason`) và bảng kết quả giao dịch `schemas/transaction_results.schema.json` giữ `user_id` cho Q5/Q7/Q9.
  - **Minh chứng restart checkpoint (`tests/S1-17-run.md`, `30/12/2026`):** lần đầu `PASS first: silver=7 quarantine=6`; sau restart cùng checkpoint `PASS restart: silver=8 quarantine=7` (khớp `15/15` ca `acceptance_cases.json`).

### 4.3. Dữ liệu mẫu, Spark Batch, Gold CSV & Analytics Batch (TV3 — `S1-03`, `S1-10`, `S1-12`, `S1-20`, `S2-06`, `S2-08`, `S2-09`)
- **Dữ liệu mẫu & ca tính tay (`S1-03` — PR #4):**
  - Lưu tại `data/sample/` bám sát 15 ca `acceptance_cases.json` ở tỷ giá `25.000 VND/USD`; `tests/test_sample_data_s1_03.py` kiểm chứng 4/4 ca (`8` Silver, `18` Gold, mỗi cấp = `10,084,500 VND` và `8` giao dịch).
- **Spark Batch xuất Gold CSV (`S1-10` PR #4 & `S1-12`):**
  - `spark/batch/contracts.py` nạp trực tiếp `schemas/silver.schema.json` và `schemas/gold.schema.json`.
  - `spark/batch/aggregate_merchant_totals.py` kiểm tra ngày lịch bằng `try_to_timestamp` dưới `CORRECTED` + `spark.sql.ansi.enabled=true`, tổng hợp `SUM`/`COUNT` cho 3 cấp `day`/`month`/`year`, đối soát tự động với Silver và ghi nguyên tử **1 file CSV UTF-8 đơn** tại `/credit_card/gold/merchant_totals.csv` (idempotent).
  - **Minh chứng thực thi trên cụm Docker Spark 3.5.4 + HDFS 3.3.6 + Airflow 2.10.4:**
    - Ngày `29/12/2026` (`tests/S1-13-run.md`): 2 lượt chạy liên tiếp (`app-20261229103723-0000` & `app-20261229103838-0001`) xuất đúng 1 file `905`-byte CSV khớp toàn bộ `18/18` dòng (`day=7, month=6, year=5`), đối soát `8` giao dịch và `10,084,500 VND`.
    - Ngày `30/12/2026` (`tests/S1-17-run.md`): `test_spark_batch_s1_10.py --with-hdfs` đạt **`[S1-10] ALL TESTS PASSED`**.
    - Ngày `31/12/2026` (`tests/S2-03-run.md`): chạy đối soát trên `48` giao dịch Silver của phiên test `S2-03` đạt `69,625,000 VND` (`9` ngày / `3` tháng / `3` năm) ngay cả khi `live-api` ngừng hoạt động.
- **Kết quả chạy chốt trên tập Silver đầy đủ `19,963` dòng qua HDFS (`S1-12` / `S1-16`):** `[TODO: Chèn log chạy spark-submit trên Silver thật 19,362 dòng từ luồng S1-05 -> S1-09 trong buổi E2E và kết quả WebHDFS op=OPEN]`
- **Mô-đun phân tích mở rộng tách biệt (`S1-20`, `S2-06`, `S2-08`, `S2-09`):**
  - `spark/batch/extended_analytics.py` (**Q1, Q3, Q4**): hỗ trợ cả `--engine spark` và `--engine python`, nâng cấp Q4 phân tách `baseline_fraud_rate_pct`, ngưỡng cỡ mẫu `min_tx_threshold` và `review_status`.
  - `spark/batch/q2_q6_city_large_analytics.py` (**Q2, Q6**, nhánh `feature/S2-06-S2-08-q2-q6-q8-analytics`) + bảng tham chiếu địa lý `data/sample/us_city_geography_reference.csv`.
  - `spark/batch/q8_weekday_weekend_analytics.py` (**Q8**, nhánh `feature/S2-06-S2-08-q2-q6-q8-analytics`) chuẩn hóa theo số ngày dương lịch thực tế xuất hiện (`observed_days`).

### 4.4. Power BI & Điều phối hằng ngày bằng Airflow (TV4 & TV1 — `S1-04`, `S1-11`, `S1-13`, `S1-14`, `S1-15`, `S2-04`)
- **Kết quả kiểm tra kết nối HDFS & quyền Power BI (`S1-04`, `17–18/12/2026` tại `powerbi/S1-04-access-check.md`):**
  - Đã xác minh đường đọc WebHDFS qua `http://localhost:9870` (yêu cầu `127.0.0.1 namenode datanode` trong `hosts` Windows và lọc đúng file `merchant_totals.csv` để tránh nhầm `smoke_test_gold.csv`), cùng **On-premises Data Gateway (Personal mode)** hỗ trợ On-demand refresh, Scheduled refresh (`07:00 UTC+7`) và Refresh API (`MicrosoftPowerBIMgmt`). Do tenant trường không cấp Service Principal không tương tác, `S1-15` kết hợp Scheduled refresh ngay sau DAG Airflow (`06:00 UTC+7`).
- **Báo cáo Power BI trang Merchant trên Gold mẫu (`S1-11` — đã merge `main` PR #15, xác minh `01/01/2027`):**
  - File `powerbi/S1-11-merchant-gold-report.pbix` và tài liệu dựng báo cáo `powerbi/S1-11-report-build.md` tham số hóa nguồn bằng `GoldSource`, ép kiểu `merchant_name` là **Text** (giữ nguyên toàn bộ 19 chữ số âm như `-727612092139916043`), và dùng hàm DAX `IF(HASONEVALUE(gold_merchant_totals[period_grain]), ...)` kết hợp slicer `period_grain` ở chế độ Single Select để tuyệt đối không cộng dồn 3 cấp `day`/`month`/`year`.
  - **Đối soát ảnh chụp (`powerbi/evidence/S1-11-day.png`, `S1-11-month.png`, `S1-11-year.png`):** cả 3 cấp (`day`: 7 dòng, `month`: 6 dòng, `year`: 5 dòng) đều khớp tuyệt đối **`10,084,500 VND`** và **`8` giao dịch**, bao gồm giao dịch âm `-2,475,000 VND` của merchant `2027553650310142703`.
- **Kết nối HDFS Gold & Refresh (`S1-14`, `S1-15`) & Dashboard Realtime (`S2-04`):**
  - Nhánh `feature/S1-14-powerbi-hdfs-gold` của TV4 đã chuyển sang đọc `merchant_totals.csv?op=OPEN` bằng **Web connector (WebHDFS)** (khắc phục việc Power BI Service từ chối refresh truy vấn `Hdfs.Files`) và xác minh refresh qua gateway `odap-gw-laptop` (`10,084,500 → 11,084,500 VND`); đang chờ merge PR & đối soát trên Gold thật từ `S1-12`.
  - `[TODO: Sau khi TV4 merge S1-14/S1-15 và hoàn tất S2-04, bổ sung ảnh đối soát Gold thật 19,362 dòng, kết quả gắn S1-15 vào Airflow DAG và ảnh trước/sau + đo độ trễ UI dashboard realtime]`
- **Airflow DAG lịch ngày (`S1-13` — PR #10 & chạy lại `30/12/2026`):**
  - `airflow/dags/credit_card_daily.py` (`06:00 Asia/Ho_Chi_Minh`, `catchup=False`, `max_active_runs=1`) chạy chuỗi `fetch_fx_rate` → `run_spark_batch_gold_export` → `refresh_powerbi_dataset` (tạm `skipped` chờ TV4 gắn `S1-15`).
  - Pass toàn diện ngày `29/12/2026` (`tests/S1-13-run.md`: scheduled `60.70s`, manual rerun `49.91s`, scheduler `06:00 +07` `67.48s`, lỗi FX chặn downstream) và chạy lại pass ngày `30/12/2026` (`tests/S1-17-run.md`).

---

## 5. Hướng dẫn cài đặt & tái lập (Runbook)

```bash
# 1. Clone repo và tạo .env cục bộ (không commit .env)
git clone https://github.com/NotTodaySirr/credit-card-streaming-analytics.git
cd credit-card-streaming-analytics
cp .env.example .env

# 2. Build & khởi động hạ tầng Docker (chọn full hoặc từng profile: kafka, hdfs, spark, airflow, live)
docker compose --profile all --profile live up -d --build

# 3. Khởi tạo cấu trúc thư mục HDFS chuẩn
docker exec odap-namenode bash /opt/hadoop-scripts/init-hdfs.sh

# 4. Chạy kiểm thử nền tảng (offline + HDFS + Batch + Live API)
python -m unittest tests/test_sample_data_s1_03.py tests/test_s1_20_expected_math.py tests/test_fx_rate.py tests/test_s108.py tests/test_s109.py tests/test_live_store.py tests/test_live_stream.py -v
python -m unittest discover -s tests -p "test_live_probe.py" -v  # chạy trong .venv đã cài producer/requirements.txt
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/tests/test_spark_hdfs.py
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/tests/test_spark_batch_s1_10.py --with-hdfs

# 5. Chạy luồng thời gian thực (Silver + Live Feed), Batch & Airflow hằng ngày
# 5a. Cập nhật tỷ giá USD/VND hằng ngày (S1-07)
docker compose exec spark-master /opt/spark/bin/spark-submit --master "local[1]" /opt/spark-apps/fx/fetch_fx_rate.py

# 5b. Chạy POS Kafka Producer (S1-05, trên host sau khi cài producer/requirements.txt)
python -m producer.pos_producer --csv data/sample/sample_pos_transactions.csv

# 5c. Chạy Spark Structured Streaming ghi Silver/Quarantine (S1-09) & Live Feed 1s (S2-03)
docker exec --env-file .env.example --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" --conf spark.jars.ivy=/tmp/ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 /opt/spark-apps/streaming/silver_stream.py
docker exec --env-file .env.example --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" --conf spark.jars.ivy=/tmp/ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 /opt/spark-apps/streaming/live_stream.py

# 5d. Chạy Spark Batch xuất Gold CSV (S1-12) hoặc bật lịch ngày Airflow (S1-13)
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/spark-apps/batch/aggregate_merchant_totals.py
docker compose exec airflow-scheduler airflow dags unpause credit_card_daily

# 5e. Chạy phân tích mở rộng Q1/Q3/Q4 (offline trên tập gốc hoặc S2-01, hoặc Spark trên HDFS thật)
python spark/batch/extended_analytics.py --engine python --silver-path data/sample/synthetic_pos_transactions.csv --silver-format pos_csv --fx-rate 25000 --min-tx-threshold 20 --output-dir /tmp/analytics_s2_01
```

---

## 6. Kết quả kiểm thử, đối soát & xử lý lỗi (`S1-16`, `S1-17`, `S2-03`)

### 6.1. Bảng đối soát mốc chuẩn (`S1-02`/`S1-03`, `S2-01` giả lập & toàn bộ CSV gốc ở tỷ giá 25.000)

| Bộ dữ liệu | Input | Silver hợp lệ | `FRAUD` | `POS_ERROR` | `INVALID` / `MALFORMED` | Gold (`day` / `month` / `year`) | Tổng `COUNT` mỗi cấp | Tổng `SUM` VNĐ mỗi cấp |
| :--- | ---: | ---: | ---: | ---: | ---: | :---: | ---: | ---: |
| **Mẫu `S1-03` / `S1-02` (@25.000)** | 15 | 8 | 2 | 1 | 3 / 1 | `7 / 6 / 5` | `8` | `10,084,500` |
| **Giả lập `S2-01` 4 user (@25.000)** | 54 | 47 | 5 | 2 | 0 / 0 | *Live test `S2-03`: 48 GD (`+$10`) → `9 / 3 / 3`* | `47` | `69,375,000` |
| **Toàn bộ CSV gốc (`User0`, @25.000)** | 19,963 | 19,362 | 27 | 574 | 0 / 0 | `17,299 / 6,735 / 2,067` | `19,362` | `39,038,851,500` |
| **Chạy thật E2E (`S1-16` @tỷ giá VCB)** | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` | `[TODO]` |

### 6.2. Minh chứng kiểm thử bắt buộc
- [x] **HDFS đọc/ghi Parquet & CSV bằng Spark (`S1-06`):** Pass ngày `13/12/2026` (`docs/handoff-S1-06-hdfs.md`) và chạy lại pass ngày `30/12/2026` (`tests/S1-17-run.md`).
- [x] **Power BI đọc HDFS, Gateway & Refresh (`S1-04`):** Pass ngày `17–18/12/2026` (`powerbi/S1-04-access-check.md`).
- [x] **Đối soát mẫu `S1-03` & toàn bộ unit test host:** `29/29` unit test trên host pass ngày `30/12/2026` (`tests/S1-17-run.md`), cộng thêm bộ test Sprint 2 (`test_s1_20_expected_math.py`, `test_synthetic_data.py`, `test_s2_06_q2_q6.py`, `test_s2_08_q8.py`, `test_live_store.py`, `test_live_stream.py`, `test_live_probe.py`).
- [x] **Producer chu kỳ ngẫu nhiên 1–5s (`S1-05` & `S2-01`):** Chạy thật ngày `30/12/2026` đạt `13` ACK / offsets `0..12` (`tests/S1-17-run.md`) và ngày `31/12/2026` đạt `54` ACK / offsets `0..53` trên tập `S2-01` (`data/sample/S2-01-synthetic.md`).
- [x] **Tỷ giá VCB chính & dự phòng Web Scraping (`S1-07`):** `4/4` unit test pass; chạy thật lấy tỷ giá VCB API `25,790 VND/USD` (`29/12/2026`) và `25,780 VND/USD` (`30/12/2026`), ca lỗi cả hai nguồn + cache trống chặn thành công downstream.
- [x] **Lọc fraud/lỗi & khởi động lại với checkpoint (`S1-08`, `S1-09`):** Pass ngày `30/12/2026` (`tests/S1-17-run.md`): S1-08 đọc `15` message (`13 SCHEMA_OK`, `1 INVALID_RECORD`, `1 MALFORMED_JSON`); S1-09 restart checkpoint `7→8` Silver và `6→7` Quarantine.
- [x] **Realtime Live Feed & đo độ trễ (`S2-03` / `SCRUM-27`):** Pass ngày `31/12/2026` (`tests/S2-03-run.md`, `tests/S2-03-latency.csv`): `54/54` offsets, **min `867 ms`**, **median `1,857 ms`**, **p95 `2,688 ms`** (`≤ 3s` ngân sách feed), **max `5,222 ms`**, API outage recovery & replay-safe khớp Gold (`48` GD / `69,625,000 VND`).
- [x] **Spark Batch idempotent & Airflow DAG lịch ngày (`S1-10`, `S1-13`, `S1-17`):** `test_spark_batch_s1_10.py --with-hdfs` đạt `ALL TESTS PASSED` ngày `30/12/2026`; `airflow dags test credit_card_daily` khớp 18/18 dòng Gold CSV (`tests/S1-13-run.md`, `tests/S1-17-run.md`); `[TODO: bổ sung lượt chạy chốt trên tập Silver đầy đủ 19,362 dòng S1-12 & ảnh WebHDFS]`.
- [x] **Báo cáo Power BI trên Gold mẫu (`S1-11` — PR #15):** Đã xác minh ngày `01/01/2027` (`powerbi/S1-11-report-build.md`, `powerbi/S1-11-merchant-gold-report.pbix`, 3 ảnh `S1-11-{day,month,year}.png` khớp tuyệt đối `10,084,500 VND` & `8` GD, gồm giá trị âm `-2,475,000` và `merchant_name` kiểu Text).
- [x] **Phân tích Q5, Q7, Q9 trên Spark 3.5.4 (`S2-05`, `S2-07` — PR #16 & #17):** `8/8` test Spark pass ngày `02/01/2027` (`tests/test_spark_s205_s207.py`, `docs/analytics-S2-05-S2-07.md`), `check_s109_restart.py` pass với schema `transaction_results` 18 cột.
- [ ] **Power BI kết nối Gold thật, Refresh tự động & Dashboard Realtime (`S1-14`, `S1-15`, `S1-16`, `S2-04`):** `[TODO: merge PR S1-14, bổ sung ảnh Power BI khớp Gold thật 19,362 dòng, log S1-15 và ảnh trước/sau + độ trễ UI dashboard realtime từ TV4]`

### 6.3. Danh sách lỗi phát sinh & khắc phục (`S1-17` — PR #11)
| STT | Khâu | Mô tả sự cố | Nguyên nhân & Cách khắc phục | Trạng thái |
| :-: | :--- | :--- | :--- | :---: |
| 1 | HDFS / Windows | WebHDFS `op=OPEN` lỗi `Could not resolve host: datanode` | Redirect sang hostname container; thêm `127.0.0.1 namenode datanode` vào `hosts` Windows | Đã xử lý |
| 2 | Docker Desktop | Port proxy kẹt `Empty reply from server` sau restart container | Chạy `docker compose ... up -d --force-recreate` | Đã xử lý |
| 3 | Power BI Gateway | `RelayNotFoundException` khi mở lại configurator nhiều lần | Không mở lại configurator, giữ gateway chạy ổn định 3–5 phút để Service nhận `Running on` | Đã xử lý |
| 4 | Kafka Docker Volume | Broker non-root không ghi được `/tmp/kraft-combined-logs` trên volume mới | Bổ sung service `kafka-init` (`chown -R 1000:1000`) chạy trước `kafka` (`S1-05`) | Đã xử lý |
| 5 | Airflow / Spark Image | Script khởi động Spark báo `ps: command not found` trong container Airflow | Cài bổ sung gói `procps` và chuyển lại user `airflow` trong `infra/airflow/Dockerfile` (`S1-13`) | Đã xử lý |
| 6 | Môi trường test host (`E1` — `S1-17`) | `test_pos_producer.py` lỗi `No module named 'dotenv'` | Tạo `.venv` (Python 3.12), cài `producer/requirements.txt tzdata` → pass `9/9` | Đã xử lý |
| 7 | Docker engine (`E2` — `S1-17`) | Không kết nối được Docker pipe khi chạy tích hợp | Bật Docker Desktop và khởi chạy profile `kafka`, `hdfs`, `spark` → toàn bộ `Up (healthy)` | Đã xử lý |
| 8 | Spark test trên host (`E3` — `S1-17`) | `test_spark_hdfs.py` & `test_spark_batch_s1_10.py` lỗi thiếu `pyspark` khi chạy trên host | Chạy bằng `spark-submit` trong container `odap-spark-master` → pass cả 2 file (gồm `--with-hdfs`) | Đã xử lý |
| 9 | Airflow env (`E4` — `S1-17`) | `docker exec --env-file .env` lỗi thiếu file `.env` | Tạo `.env` từ `.env.example` (gitignored), khởi động profile `airflow` → DAG pass toàn bộ | Đã xử lý |
| 10 | `[TODO: S1-16/S2 E2E]` | `[TODO: Bổ sung các lỗi E2E cuối cùng nếu phát sinh]` | `[TODO]` | `[TODO]` |

---

## 7. Phân tích mở rộng `(*)` — Bộ câu hỏi Q1–Q10 (`S1-20` & Sprint 2)

> **Nguyên tắc tách bạch nguồn dữ liệu:**
> 1. **Tập giả lập `S2-01` (`data/sample/synthetic_pos_transactions.csv`, `54` dòng, `4` user, tỷ giá `25.000 VND/USD`):** Dữ liệu giả lập có chủ đích chỉ dùng để **kiểm chứng logic thuật toán Q1–Q9** (không dùng để suy luận hành vi/nhân khẩu học thực tế).
> 2. **Tập dữ liệu gốc (`User0_credit_card_transactions.csv`, `19,963` dòng, `01/09/2002`–`28/02/2020`, tỷ giá chuẩn đối soát `25.000 VND/USD` → `19,362` Silver = `39,038,851,500 VND`, `27` `FRAUD`, `574` `POS_ERROR`):** Dùng để rút ra nhận xét thực nghiệm và khuyến nghị ở Q10. *(Lưu ý: tập dữ liệu gốc phản ánh lịch sử giao dịch dài hạn của `1` chủ thẻ `User 0`.)*

### 7.1. Q1 — Phân bố giao dịch theo khung giờ & phát hiện khung giờ bất thường (`S1-20` / `S2-09`)
- **Phương pháp (`spark/batch/extended_analytics.py` → `hourly_transactions.csv`):** Tổng hợp đủ **24 khung giờ (`00–23`)** theo `transaction_time` của Silver (điền `0` cho giờ trống); tính `z_score_count` và gắn cờ `is_peak_hour`, `is_abnormal_hour` khi `|z_score_count| >= 2.0`.
- **Kiểm chứng logic trên `S2-01` (`47` Silver @ `25.000`):** Giờ `12` là khung giờ cao điểm & bất thường duy nhất (`16` GD = `34.04%`, `6,000,000 VND`, `z = +3.6615`); giờ `19` có tổng lớn nhất (`2` GD = `55,000,000 VND` khớp Q6); giờ `14` âm (`-625,000 VND`).
- **Kết quả thực nghiệm trên tập dữ liệu gốc (`19,362` Silver @ `25.000`):**

| Khung giờ (`hour_of_day`) | Số giao dịch | Tỷ trọng SL | Tổng VNĐ ròng | Trung bình / GD (VNĐ) | `z_score_count` | Trạng thái |
| :---: | ---: | ---: | ---: | ---: | ---: | :--- |
| **`06` (`06:00–06:59`)** | **`8,890`** | **`45.91%`** | **`20,870,341,250`** | `2,347,619.94` | **`+4.4791`** | **`Peak` & `Abnormal`** |
| `13` (`13:00–13:59`) | `3,059` | `15.80%` | `2,762,983,250` | `903,230.88` | `+1.2480` | Cao điểm phụ |
| `20` (`20:00–20:59`) | `1,545` | `7.98%` | `3,773,973,250` | `2,442,701.13` | `+0.4091` | Cao điểm tối |
| `09` (`09:00–09:59`) | `945` | `4.88%` | `2,025,713,000` | `2,143,611.64` | `+0.0766` | Bình thường |
| `05` (`05:00–05:59`) | `726` | `3.75%` | `2,129,707,000` | `2,933,480.72` | `-0.0447` | Bình thường |
| `15` *(TB/GD cao nhất)* | `67` | `0.35%` | `372,919,000` | **`5,565,955.22`** | `-0.4099` | Giá trị TB cao |
| `02` *(Tổng ròng âm)* | `18` | `0.09%` | **`-14,863,000`** | `-825,722.22` | `-0.4371` | Hoàn tiền lấn át |

- **Nhận xét:** Giao dịch của `User 0` tập trung đột biến vào **khung giờ `06:00–06:59`** (chiếm gần một nửa tổng số giao dịch `45.91%` và `53.46%` tổng giá trị ròng, `z = +4.48`), theo sau là khung giờ nghỉ trưa `13:00` (`15.80%`) và buổi tối `20:00` (`7.98%` số lượng nhưng đứng thứ 2 về tổng tiền `3.77` tỷ VNĐ). Khung đêm `00:00–04:59` rất thưa thớt (tổng chỉ `122` GD = `0.63%`), riêng giờ `02` âm ròng do các giao dịch hoàn tiền.

### 7.2. Q2 — Thành phố có tổng giá trị giao dịch cao nhất & liên hệ vị trí địa lý/dân số (`S2-06` / `SCRUM-30`)
- **Phương pháp (`spark/batch/q2_q6_city_large_analytics.py`, chi tiết tại `docs/analytics-S2-06-q2-q6.md`):** Xếp hạng `Merchant City` vật lý bằng `DENSE_RANK()` theo `total_amount_vnd`, **tách riêng kênh `ONLINE`** (`channel_type = ONLINE`), và đối chiếu bảng tham chiếu `data/sample/us_city_geography_reference.csv` (U.S. Census).
- **Kiểm chứng logic trên `S2-01` (@ `25.000`):** `Miami` hạng 1 (`63,375,000 VND`, `21` GD), `Seattle` hạng 2 (`4,750,000 VND`, `22` GD), `ONLINE` tách riêng (`1,250,000 VND`, `4` GD); `Austin` (`0` Silver, `1` `FRAUD`) bị loại khỏi Q2.
- **Kết quả thực nghiệm trên tập dữ liệu gốc (`290` thành phố vật lý = `35,482,856,750 VND` + `ONLINE` = `3,555,994,750 VND`):**

| Kênh / Hạng | Thành phố | Bang / Vùng | Tổng VNĐ ròng | Số GD | Tỷ trọng toàn tập | Tỷ trọng vật lý | Dân số (Census) |
| :---: | :--- | :---: | ---: | ---: | ---: | ---: | ---: |
| **Vật lý #1** | **`La Verne`** | `CA` / West | **`21,345,040,250`** | `10,544` | **`54.68%`** | **`60.16%`** | `31,334` *(2020)* |
| **Vật lý #2** | **`Mira Loma`** | `CA` / West | **`4,639,721,750`** | `2,330` | `11.88%` | `13.08%` | `21,930` *(2010)* |
| **Vật lý #3** | **`Monterey Park`** | `CA` / West | **`4,335,060,000`** | `2,804` | `11.10%` | `12.22%` | `61,096` *(2020)* |
| Vật lý #4 | `Walnut` | *(CA)* | `320,978,000` | `14` | `0.82%` | `0.90%` | *Chưa map* |
| Vật lý #5 | `Ontario` | *(CA)* | `256,506,750` | `100` | `0.66%` | `0.72%` | *Chưa map* |
| Vật lý #7 | `San Diego` | `CA` / West | `171,214,750` | `21` | `0.44%` | `0.48%` | `1,386,932` *(2020)* |
| **Tách riêng** | **`ONLINE`** | *Không định vị* | **`3,555,994,750`** | `1,267` | **`9.11%`** | — | — |

- **Nhận xét địa lý & dân số:** Bảng tham chiếu địa lý khớp `14/290` thành phố (`4.83%`) nhưng phủ tới **`87.15%` tổng giá trị giao dịch vật lý** (`30.93` tỷ VNĐ). Ba thành phố dẫn đầu (`La Verne`, `Mira Loma`, `Monterey Park` — đều nằm trong cụm ngoại ô phía Đông Los Angeles / Inland Empire, California) chiếm **`85.46%`** giá trị vật lý dù dân số nhỏ (`22k–61k`), vượt xa đô thị lớn như `San Diego` (`1.39` triệu dân, chỉ `0.48%`). Điều này cho thấy với dữ liệu `1` chủ thẻ (`User 0`), tổng giá trị theo thành phố chịu chi phối bởi **vị trí sinh sống/di chuyển thường xuyên của chủ thẻ** chứ không tỷ lệ thuận với quy mô dân số đô thị. Kênh `ONLINE` đứng riêng ở mức **`9.11%`** tổng chi tiêu.

### 7.3. Q3 — Xếp hạng Merchant theo số lượng và tổng giá trị giao dịch (`S1-20` / `S2-09`)
- **Phương pháp (`spark/batch/extended_analytics.py` → `merchant_ranking.csv`):** Dùng `DENSE_RANK()` cho cả `rank_by_amount` và `rank_by_count` kèm trung bình/GD và tỷ trọng `%`.
- **Kiểm chứng logic trên `S2-01` (@ `25.000`):** `9002` đứng #1 giá trị (`63,375,000 VND`, `91.35%`) & #2 số lượng (`21`); `9001` đứng #1 số lượng (`22`) & #2 giá trị (`4,750,000 VND`); `9003` đứng #3 cả hai (`1,250,000 VND`, `4`).
- **Kết quả thực nghiệm trên tập dữ liệu gốc (Top 10 theo tổng VNĐ ròng @ `25.000`):**

| `rank_by_amount` | `rank_by_count` | `merchant_name` | Tổng VNĐ ròng | Số GD | Trung bình / GD (VNĐ) | Tỷ trọng VNĐ | Tỷ trọng SL |
| :---: | :---: | :--- | ---: | ---: | ---: | ---: | ---: |
| **1** | 3 | `5817218446178736267` | `3,147,532,500` | `1,584` | `1,987,078.60` | `8.06%` | `8.18%` |
| 2 | **1** | `-727612092139916043` | `3,090,605,750` | **`1,715`** | `1,802,102.48` | `7.92%` | **`8.86%`** |
| 3 | 2 | `4060646732831064559` | `3,048,233,750` | `1,672` | `1,823,106.31` | `7.81%` | `8.64%` |
| 4 | 5 | `-34551508091458520` | `2,962,244,500` | `1,493` | `1,984,088.75` | `7.59%` | `7.71%` |
| 5 | 6 | `1913477460590765860` | `2,761,637,250` | `942` | `2,931,674.36` | `7.07%` | `4.87%` |
| 6 | 4 | `2027553650310142703` | `2,682,850,500` | `1,547` | `1,734,227.86` | `6.87%` | `7.99%` |
| 7 | 8 | `3527213246127876953` | `2,494,954,750` | `858` | `2,907,872.67` | `6.39%` | `4.43%` |
| 8 | 10 | `-245178307025547046` | `1,848,031,000` | `632` | `2,924,099.68` | `4.73%` | `3.26%` |
| 9 | 14 | `7945328079774550558` | `941,310,750` | `297` | **`3,169,396.46`** | `2.41%` | `1.53%` |
| 10 | 7 | `-5475680618560174533` | `856,518,500` | `863` | `992,489.57` | `2.19%` | `4.46%` |

- **Nhận xét:** Top 10 merchant đóng góp **`59.04%` tổng giá trị ròng** và **`59.95%` tổng số giao dịch** toàn tập. Merchant đứng đầu doanh số (`5817218446178736267`, `3.15` tỷ VNĐ) khác với merchant đứng đầu tần suất (`-727612092139916043`, `1,715` GD), trong khi nhóm hạng `5`, `7`, `8`, `9` nổi bật về giá trị giỏ hàng cao (`2.9–3.17` triệu VNĐ/GD).

### 7.4. Q4 — Tỷ lệ giao dịch gian lận theo Thành phố & Merchant (`S1-20` / `S2-09`)
- **Phương pháp (`spark/batch/extended_analytics.py` → `fraud_rate_by_city.csv`, `fraud_rate_by_merchant.csv`):** Mẫu số là tổng giao dịch hợp lệ cấu trúc trước lọc (`valid + fraud + pos_error`), đối chiếu với `baseline_fraud_rate_pct` và ngưỡng cỡ mẫu tối thiểu `--min-tx-threshold 20` để phân tách `ABNORMAL_REVIEW`, `NORMAL_SUFFICIENT_SAMPLE` và `INSUFFICIENT_SAMPLE`.
- **Kiểm chứng logic trên `S2-01` (`baseline = 5/54 = 9.26%`):** `Seattle`/`9001` (`4/26 = 15.38%`, `ABNORMAL_REVIEW`), `Miami`/`9002` (`0/23`, `NORMAL_SUFFICIENT_SAMPLE`), `Austin`/`9004` (`1/1 = 100%`, `INSUFFICIENT_SAMPLE`), `ONLINE`/`9003` (`0/4`, `INSUFFICIENT_SAMPLE`).
- **Kết quả thực nghiệm trên tập dữ liệu gốc (`baseline = 27 / 19,963 = 0.14%`, `min_tx_threshold = 20`):**

| Cấp phân tích | Thành phố / Merchant | `fraud` | `pos_error` | `valid` | Tổng trước lọc | Tỷ lệ fraud | So với baseline | Trạng thái (`review_status`) |
| :--- | :--- | ---: | ---: | ---: | ---: | ---: | ---: | :--- |
| **Thành phố** | **`ONLINE`** | **`15`** | `35` | `1,267` | `1,317` | **`1.14%`** | **`+1.00 pp` (~8.4×)** | **`ABNORMAL_REVIEW`** |
| Thành phố | `La Verne` | `1` | `329` | `10,544` | `10,874` | `0.01%` | `-0.13 pp` | `NORMAL_SUFFICIENT_SAMPLE` |
| Thành phố | `Claremont` | `3` | `0` | `0` | `3` | `100.00%` | `+99.86 pp` | `INSUFFICIENT_SAMPLE` |
| Thành phố | `Corona` / `Upland` *(mỗi nơi)* | `3` | `0` | `3` | `6` | `50.00%` | `+49.86 pp` | `INSUFFICIENT_SAMPLE` |
| Thành phố | `Chula Vista` / `Pasadena` *(mỗi nơi)* | `1` | `0` | `0` | `1` | `100.00%` | `+99.86 pp` | `INSUFFICIENT_SAMPLE` |
| **Merchant #1** | **`-8566951830324093739`** | **`3`** | `0` | `27` | `30` | **`10.00%`** | **`+9.86 pp`** | **`ABNORMAL_REVIEW`** |
| **Merchant #2** | **`1715299929786123066`** | **`3`** | `2` | `47` | `52` | **`5.77%`** | **`+5.63 pp`** | **`ABNORMAL_REVIEW`** |
| **Merchant #3** | **`-3220758452254689706`** | **`2`** | `0` | `64` | `66` | **`3.03%`** | **`+2.90 pp`** | **`ABNORMAL_REVIEW`** |

- **Nhận xét:**
  - Ở cấp thành phố, **`ONLINE`** là nhóm đủ mẫu **duy nhất** có tỷ lệ gian lận bất thường (`15/1,317 = 1.14%`, gấp **8.4 lần** baseline `0.14%` và chiếm **`55.6%`** tổng số vụ fraud toàn tập), trong khi `La Verne` rất an toàn về gian lận (`0.01%`) nhưng lại tập trung nhiều lỗi POS (`329/574` `POS_ERROR`).
  - Các thành phố cỡ mẫu nhỏ (`Claremont` `3/3`, `Chula Vista` `1/1`, `Pasadena` `1/1`, `Corona` `3/6`, `Upland` `3/6`) được gắn `INSUFFICIENT_SAMPLE` thay vì báo động giả `100%` — chứng minh hiệu quả trực tiếp của cơ chế tách cỡ mẫu.
  - Ở cấp merchant, có tổng cộng **`7` merchant** đủ mẫu vượt baseline (`ABNORMAL_REVIEW`), dẫn đầu là `-8566951830324093739` (`10.00%`) và `1715299929786123066` (`5.77%`).

### 7.5. Q5 — Phát hiện người dùng giao dịch tần suất cao bất thường (`S2-05` / `SCRUM-29` — TV2, PR #16 & #17)
- **Phương pháp & tham số quản trị (`spark/batch/q5_user_bursts.py`, chi tiết tại `docs/analytics-S2-05-S2-07.md`):** Đếm cụm `≥ Q5_MIN_TRANSACTIONS` (mặc định `3`) giao dịch `SUCCESS` theo từng **`User`** (gộp mọi `Card` của user đó) trong cửa sổ trượt đóng `Q5_WINDOW_MINUTES` (mặc định `5` phút = `≤ 300s`, gộp các cửa sổ giao nhau thành 1 chuỗi). Admin chỉnh ngưỡng trực tiếp qua `.env` hoặc CLI (`--window-minutes`, `--min-transactions`) mà không cần sửa code; giá trị sai dừng ngay với mã thoát `2` trước khi khởi động Spark.
- **Kiểm chứng logic trên `S2-01`:** Cửa sổ `5` phút phát hiện đúng **User `101`** (thứ Sáu `10:00–10:04`, đổi `2` thẻ) và **User `103`** (thứ Bảy, đúng `300s`); cửa sổ `3` phút không bắt được chuỗi nào; cửa sổ `6` phút thêm User `103` Chủ nhật (`301s`).
- **Kết quả thực nghiệm trên tập dữ liệu gốc (`19,362` giao dịch thành công của `User 0`):**

| Cửa sổ trượt (`Q5_WINDOW_MINUTES`) | Số chuỗi phát hiện | Số GD nằm trong chuỗi | Tỷ trọng trên `19,362` GD thành công |
| :---: | ---: | ---: | ---: |
| **`3` phút** | `28` | `84` | `0.43%` |
| **`5` phút** *(mặc định)* | **`54`** | **`166`** | **`0.86%`** |

- **Nhận xét:** Nới cửa sổ từ `3` lên `5` phút làm số chuỗi tăng gần gấp đôi (`28 → 54`, gồm `50` chuỗi `3` GD và `4` chuỗi `4` GD). Có **`46/54` chuỗi bắt đầu trong giờ `13`** (giờ đông thứ hai của User 0) và `15` chuỗi dùng từ `2` thẻ trở lên — cho thấy nhiều chuỗi phản ánh thói quen mua sắm buổi trưa chứ không mặc nhiên là gian lận. *(Lưu ý: dấu thời gian trong CSV gốc chỉ có độ phân giải đến phút, nên các ca sát biên cửa sổ có sai số tối đa dưới `1` phút.)*

### 7.6. Q6 — Giao dịch giá trị lớn bất thường (`S2-06` / `SCRUM-30`)
- **Phương pháp (`spark/batch/q2_q6_city_large_analytics.py`, chi tiết tại `docs/analytics-S2-06-q2-q6.md`):** Chỉ xét giao dịch mua hợp lệ `amount_vnd > 0` (**loại trừ hoàn tiền/không dương** để tránh méo phân phối), đánh giá theo ngưỡng cố định (`S2-01`) và phân vị `P95` / `P99` (tập gốc).
- **Kiểm chứng logic trên `S2-01` (ngưỡng `12,500,000 VND`, `46` GD mua dương, loại `1` hoàn tiền `-625,000 VND`):** `2/46` (`4.35%`) GD đạt ngưỡng lớn, đóng góp `55,000,000 VND` (`78.57%` tổng mua dương), `100%` rơi vào `19:00` cuối tuần tại `Miami`.
- **Kết quả thực nghiệm trên tập dữ liệu gốc (`18,720` GD mua dương = `41,224,676,500 VND`; loại trừ `642` GD hoàn tiền/không dương = `-2,185,825,000 VND`):**
  - **Mốc `P95` (`≥ 4,361,275 VND`, tương đương `~$174.45`):** **`936` GD (`5.00%`)**, tổng **`7,333,019,750 VND`** (chiếm **`17.79%`** tổng giá trị mua dương).
    - **Khung giờ tập trung nhất:** giờ `20` (`211` GD = `22.54%`, `1.19` tỷ VNĐ), giờ `06` (`205` GD = `21.90%`, `1.14` tỷ VNĐ) và giờ `19` (`87` GD = `9.29%`, `858.2` triệu VNĐ) — riêng 3 khung giờ này chiếm **`53.73%`** số giao dịch lớn.
    - **Địa điểm / kênh tập trung nhất:** `La Verne` (`288` GD = `30.77%`), **`ONLINE`** (`246` GD = **`26.28%`** số lượng & `24.26%` giá trị lớn — cao gần gấp **3–4 lần** tỷ trọng số lượng chung của `ONLINE` là `6.5%`), và `Mira Loma` (`130` GD = `13.89%`).
  - **Mốc `P99` (`≥ 10,659,113 VND`, tương đương `~$426.36`):** **`188` GD (`1.00%`)**, tổng **`3,195,767,250 VND`** (chiếm **`7.75%`** tổng giá trị mua dương).

### 7.7. Q7 — Phân bố gian lận theo khung giờ và địa điểm (`S2-07` / `SCRUM-31` — TV2, PR #16 & #17)
- **Phương pháp (`spark/batch/q7_q9_fraud_users.py`, chi tiết tại `docs/analytics-S2-05-S2-07.md`):** Dùng cờ độc lập `is_fraud` trên bảng `transaction_results` (`18` cột) để tổng hợp theo đủ `24` khung giờ (`q7_fraud_by_hour.csv`), cặp `(giờ, thành phố)`, `merchant` và `(giờ, merchant)`, đối chiếu tỷ lệ chung `overall_fraud_rate_pct` với ngưỡng cỡ mẫu `FRAUD_MIN_ATTEMPTS` (mặc định `20`).
- **Kiểm chứng logic trên `S2-01`:** `5/5` gian lận tập trung tại **giờ `21`** (`4` ở `Seattle`, `1` ở `Austin`) trên tổng `9` giao dịch giờ `21` (`55.56%`); theo merchant: `9001` (`4/26 = 15.38%`), `9004` (`1/1`), `9002` (`0/23`), `9003` (`0/4`).
- **Kết quả thực nghiệm trên tập dữ liệu gốc (`27 / 19,963` giao dịch, `overall_fraud_rate_pct = 0.1353%`):**

| Khung giờ | Tổng lượt thử (`attempt_count`) | Số vụ `fraud` | Tỷ lệ fraud theo giờ | Ghi chú |
| :---: | ---: | ---: | ---: | :--- |
| **`15`** | `71` | `4` | **`5.63%`** | Tỷ lệ cao nhất toàn ngày (cỡ mẫu trung bình) |
| `08` | `188` | `2` | `1.06%` | Vượt mức chung `0.14%` |
| `11` | `387` | `4` | `1.03%` | Vượt mức chung |
| `07` | `573` | `4` | `0.70%` | Vượt mức chung |
| `14` | `379` | `2` | `0.53%` | Vượt mức chung |
| **`09`** | `970` | **`5`** | `0.52%` | **Số vụ fraud nhiều nhất** |
| `12` / `10` / `16` / `13` | `390` / `391` / `618` / `3,104` | `2` / `1` / `1` / `2` | `0.51%` / `0.26%` / `0.16%` / `0.06%` | Rải rác ban ngày |
| **`06`** *(giờ đông nhất)* | **`9,255`** | **`0`** | **`0.00%`** | Khung cao điểm nhưng không có gian lận |

- **Nhận xét giờ × địa điểm & merchant:** Toàn bộ **`27/27` vụ gian lận đều rơi vào ban ngày `07:00–16:59`** (giờ `06` đông nhất với `9,255` lượt thử nhưng **`0` fraud**). Kênh `ONLINE` chiếm **`15/27` vụ** trải đều trên `9` khung giờ; phần còn lại nằm tại `Corona`, `Claremont`, `Upland` (mỗi nơi `3`), `Chula Vista`, `Pasadena`, `La Verne` (mỗi nơi `1`). Mỗi cặp `(giờ, thành phố)` có tối đa `2` vụ nên chưa đủ cỡ mẫu để kết luận điểm nóng riêng cho từng cặp đơn lẻ; ở cấp merchant (đối chiếu nhất quán với Q4 mục 7.4), `7` merchant đủ mẫu `≥ 20` có tỷ lệ vượt baseline, cao nhất là `-8566951830324093739` (`3/30 = 10.00%`) và `1715299929786123066` (`3/52 = 5.77%`).

### 7.8. Q8 — So sánh hành vi giao dịch ngày trong tuần và cuối tuần (`S2-08` / `SCRUM-32`)
- **Phương pháp (`spark/batch/q8_weekday_weekend_analytics.py`, chi tiết tại `docs/analytics-S2-08-q8.md`):** Phân loại `weekday` (Thứ 2–Thứ 6) và `weekend` (Thứ 7–Chủ nhật) theo ngày giao dịch gốc; **chuẩn hóa theo số ngày dương lịch thực tế xuất hiện (`observed_days`)** để loại bỏ sai lệch tỷ lệ `5 ngày : 2 ngày` khi so sánh tổng thô.
- **Kiểm chứng logic trên `S2-01` (`2` ngày trong tuần vs `2` ngày cuối tuần):** `weekday` `10.50` GD/ngày (`3,312,500` VND/ngày) vs `weekend` `13.00` GD/ngày (`+23.81%`, `31,375,000` VND/ngày, `+847.17%`).
- **Kết quả thực nghiệm trên tập dữ liệu gốc (`01/09/2002`–`28/02/2020`, `19,362` Silver = `39,038,851,500 VND`):**

| Nhóm ngày | Ngày quan sát (`observed_days`) | Ngày trống | Số giao dịch | Tổng VNĐ ròng | GD / ngày | VNĐ / ngày | Trung bình / GD (VNĐ) |
| :--- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **`weekday`** | `4,446` | `119` | `13,760` (`71.07%`) | `27,817,508,500` (`71.26%`) | `3.09` | `6,256,749.55` | `2,021,621.26` |
| **`weekend`** | `1,780` | `45` | `5,602` (`28.93%`) | `11,221,343,000` (`28.74%`) | `3.15` | `6,304,125.28` | `2,003,095.86` |
| **Chênh lệch (`weekend` vs `weekday`)** | — | — | `-59.29%` *(thô)* | `-59.66%` *(thô)* | **`+1.94%`** | **`+0.76%`** | `-0.92%` |

- **Nhận xét:** Kết quả tập gốc cho thấy giá trị thực sự của việc chuẩn hóa theo số ngày quan sát: nếu so sánh tổng thô, cuối tuần trông thấp hơn tới `~59.5%`, nhưng trên thực tế bình quân mỗi ngày cuối tuần của `User 0` lại **nhỉnh hơn nhẹ** ngày trong tuần cả về tần suất (**`+1.94%`** GD/ngày) lẫn doanh số (**`+0.76%`** VNĐ/ngày), với quy mô giỏ hàng gần như không đổi (`~2.0` triệu VNĐ/GD).

### 7.9. Q9 — Phân bố gian lận và lỗi giao dịch theo khách hàng (`S2-07` / `SCRUM-31` — TV2, PR #16 & #17)
- **Phương pháp (`spark/batch/q7_q9_fraud_users.py` → `q9_user_distribution.csv`, `q9_summary.csv`):** Tổng hợp theo `user_id` giữ đồng thời hai cờ độc lập `is_fraud` và `has_pos_error` (mỗi bản ghi mang cả hai cờ được đếm 1 lần ở mỗi cờ và ghi nhận thêm cột `fraud_and_error_count`). Phân biệt rõ `3` đại lượng trung bình: `mean_fraud_per_user` (số vụ/user), `overall_fraud_rate_pct` (tỷ lệ chung toàn tập — dùng làm chuẩn gắn nhãn `ABNORMAL_REVIEW` để tránh bị lệch bởi user ít giao dịch) và `mean_user_fraud_rate_pct` (trung bình cộng tỷ lệ của từng user).
- **Kiểm chứng logic trên `S2-01` (`4` user, `54` attempt):** User `104` có `5` fraud + `1` raw POS error (có giao dịch trùng cả hai cờ), User `102` có `2` raw POS error → trung bình `1.25` fraud và `0.75` lỗi/user; tỷ lệ chung `overall`: `9.26%` fraud / `5.56%` lỗi (vs trung bình theo user `9.62%` / `5.26%`). Ở `--min-attempts 5`, User `102` (`13.33%`) và User `104` (`7.69%`) vượt tỷ lệ lỗi chung `5.56%`.
- **Kết quả thực nghiệm trên tập dữ liệu gốc (`User 0`):**

| `user_id` | Tổng lượt thử (`attempt_count`) | Gian lận (`fraud_count`) | Lỗi POS (`raw_error_count`) | Trùng cả 2 cờ (`fraud_and_error_count`) |
| :---: | ---: | ---: | ---: | ---: |
| **`0`** | `19,963` | `27` (`0.1353%`) | `574` (`2.8753%`) | `0` |

- **Nhận xét & giới hạn:** Tập gốc chỉ có duy nhất **`1` chủ thẻ (`User 0`)**, nên tỷ lệ của User 0, `overall_*_rate_pct` và `mean_user_*_rate_pct` trùng nhau hoàn toàn và **không thể so sánh hay phân nhóm khách hàng rủi ro cao** trên tập gốc. Tuy nhiên thuật toán đã được kiểm chứng đầy đủ trên tập đa người dùng `S2-01` (`4` user) và sẵn sàng vận hành ngay khi nạp dữ liệu nhiều chủ thẻ.

### 7.10. Q10 — Đề xuất tối ưu hóa hệ thống xử lý và vận hành kinh doanh (`S2-09` / `SCRUM-33`)

#### (a) Tối ưu kiến trúc & hiệu năng xử lý thời gian thực (dựa trên kết quả đo `S2-03` & `S1-13`/`S1-17`)
1. **Giữ kiến trúc hai đường nóng/lạnh độc lập (Lambda rút gọn) đã chứng minh ở `S2-03`:**
   - Đường nóng (`live_stream.py`, trigger `1s` → SQLite HTTP API `127.0.0.1:8090`) đã đạt độ trễ **median `1,857 ms`**, **p95 `2,688 ms`** (`≤ 3s` ngân sách feed trong tổng mục tiêu hiển thị `5s`), và khi `live-api` ngừng hoạt động thì đường lạnh (`silver_stream.py` + `aggregate_merchant_totals.py`) vẫn xuất Gold chính xác (`48` GD / `69,625,000 VND`) không bị kéo sập.
   - **Tối ưu điểm nghẽn cold-start (`max = 5,222 ms`):** Độ trễ lớn nhất rơi vào micro-batch không rỗng đầu tiên do khởi tạo kế hoạch thực thi Spark và tải FX quote. Có thể giảm độ trễ khởi động bằng cách warm-up Spark session / preload FX quote vào bộ nhớ trước khi mở traffic và tăng tài nguyên từ `local[2]` lên worker chuyên biệt khi tải tăng.
   - **Độ trễ hiển thị tới màn hình người dùng (UI rendering):** `[TODO: Bổ sung số liệu đo độ trễ tổng (Kafka → Live API → Dashboard UI) và ảnh trước/sau từ TV4 (SCRUM-28)]`.
2. **Mở rộng quy mô Kafka, HDFS & Spark Batch cho khối lượng thực tế:**
   - Khi mở rộng từ 1 máy POS (`1` partition) sang nhiều POS đồng thời, tăng số partition Kafka và khóa phân vùng theo `User` hoặc `Card` để bảo toàn thứ tự thời gian cho Q5 mà vẫn song song hóa tiêu thụ.
   - Bổ sung job compaction định kỳ trên `/credit_card/silver` (gộp các file Parquet nhỏ sinh ra từ micro-batch `30s`) và phân vùng theo `year/month` khi dữ liệu vượt hàng triệu dòng.
   - Nâng cấp tầng phục vụ live từ SQLite (phù hợp demo 1 topic) sang Redis/PostgreSQL + cơ chế TTL/retention theo cửa sổ trượt khi vận hành nhiều topic/người dùng đồng thời.

#### (b) Khuyến nghị kiểm soát gian lận & vận hành kinh doanh (dựa trên phát hiện thực nghiệm Q1–Q9)
1. **Siết kiểm soát theo kênh `ONLINE` và nhóm merchant bất thường (từ Q4 & Q6):**
   - Trên tập gốc, **`ONLINE`** vừa là nguồn rủi ro gian lận lớn nhất đủ mẫu (`1.14%` — gấp **8.4 lần** baseline `0.14%`, chiếm `55.6%` tổng vụ fraud) vừa chiếm tỷ trọng quá cỡ trong giao dịch giá trị lớn (`26.28%` số GD vượt `P95` dù chỉ chiếm `6.5%` tổng GD).
   - **Hành động:** Áp dụng xác thực bổ sung động (**3DS / OTP step-up**) ưu tiên cho giao dịch **`ONLINE` ≥ `P95` (`4.36` triệu VNĐ)** và đưa **`7` merchant `ABNORMAL_REVIEW`** (đặc biệt `-8566951830324093739` `10.00%` và `1715299929786123066` `5.77%`) vào danh sách giám sát trọng điểm; đồng thời áp ngưỡng cỡ mẫu tối thiểu (`min_tx_threshold ≥ 20`) để tránh khóa nhầm các điểm bán ít giao dịch (`1/1`, `3/3`).
2. **Dự phòng năng lực xử lý và cảnh báo theo bối cảnh khung giờ & tần suất (từ Q1, Q5, Q6, Q7, Q8):**
   - Khối lượng tập trung cao nhất ở **giờ `06`** (`45.91%` GD, `z = +4.48`) nhưng **`0` vụ gian lận** (Q7), trong khi toàn bộ **`27/27` vụ gian lận rơi vào khung `07:00–16:59`** (đỉnh số vụ ở giờ `09` và đỉnh tỷ lệ `5.63%` ở giờ `15`). Giao dịch lớn `P95` tập trung ở giờ `20` (`22.54%`), giờ `06` (`21.90%`) và giờ `19` (`9.29%`); cuối tuần bình quân chi tiêu ngày nhỉnh hơn ngày thường (`+1.94%` lượt/ngày, `+0.76%` VNĐ/ngày). Đồng thời `46/54` chuỗi tần suất cao 5 phút (Q5) rơi vào giờ `13` (thói quen giờ nghỉ trưa của User 0).
   - **Hành động:** Không cắt giảm hạ tầng vào cuối tuần và tách lịch bảo trì / Airflow Batch Gold vào khung thấp điểm **`02:00–04:00`** khi mở rộng nhiều khách hàng; kết hợp cảnh báo Q5 (tinh chỉnh nhanh bằng biến `.env` `Q5_WINDOW_MINUTES`, `Q5_MIN_TRANSACTIONS`) với bối cảnh giờ/kênh (`ONLINE`, khung `07:00–16:59`) và hồ sơ `user_id` (Q9) để giảm báo động giả do thói quen mua sắm trưa.
3. **Tách riêng giám sát lỗi thiết bị POS khỏi cảnh báo gian lận (từ Q4):**
   - Tại `La Verne`, tỷ lệ gian lận gần như bằng `0` (`0.01%`) nhưng phát sinh tới **`329/574` (`57.3%`) lỗi POS** toàn tập. Việc tách riêng luồng theo dõi `POS_ERROR` theo merchant/địa điểm giúp đội vận hành chủ động bảo trì máy POS hoặc hỗ trợ khách hàng (PIN/hạn mức) mà không làm nhiễu đội chống gian lận.
4. **Phân tầng chiến lược đối tác Merchant (từ Q2 & Q3):**
   - Dựa trên ma trận `SUM` × `COUNT` (Top 10 merchant chiếm `~60%` cả doanh số lẫn số lượng), phân tách chương trình chăm sóc giữa nhóm dẫn đầu tần suất (`-727612092139916043`, `4060646732831064559`) và nhóm dẫn đầu giá trị giỏ hàng (`1913477460590765860`, `7945328079774550558`).

---

## 8. Giới hạn dữ liệu & Hạn chế vận hành

1. **Dữ liệu nguồn lịch sử (2002–2020) & quy mô 1 chủ thẻ (`User 0`):** Ngày giao dịch gốc thuộc quá khứ trong khi tỷ giá USD/VND lấy theo ngày xử lý hiện tại (`Asia/Ho_Chi_Minh`); đồng thời tập CSV gốc `19,963` dòng chỉ thuộc `1` chủ thẻ (`User 0`), nên phân bố thành phố (Q2) và khung giờ (Q1) phản ánh thói quen cá nhân của chủ thẻ đó hơn là tổng thể thị trường.
2. **Tách biệt kết luận giữa tập giả lập `S2-01` và tập dữ liệu gốc:** Tập `S2-01` (54 dòng, 4 user) chỉ dùng kiểm chứng tính đúng đắn của thuật toán Q1–Q9 và đo độ trễ `S2-03`, không suy diễn thành quy luật kinh doanh thực tế.
3. **Giao dịch âm (hoàn tiền/đảo giao dịch):** Theo `S1-02`, `642` giao dịch không dương trong tập gốc (`-2.19` tỷ VNĐ) vẫn giữ nguyên dấu khi tính `SUM` và tính `1` trong `COUNT` ở Gold/Q1/Q2/Q3/Q8, nhưng được loại khỏi tập mua hàng dương khi tính phân vị giao dịch lớn Q6.
4. **Môi trường Power BI Gateway cục bộ & Live SQLite demo:** Do HDFS và `live-api` chạy cục bộ trên Docker `localhost` và tài khoản trường không cấp Service Principal cho Power BI API, vận hành thực tế phụ thuộc máy host chạy Docker + Personal Gateway online.
5. **Dữ liệu định danh ẩn danh & độ phủ dân số ngoài:** `Merchant Name` là mã số chuỗi 64-bit có dấu âm (luôn phải nạp kiểu **Text** trên Power BI); bảng tham chiếu dân số U.S. Census chỉ khớp `14/290` thành phố nhưng đã phủ `87.15%` tổng giá trị giao dịch vật lý.
