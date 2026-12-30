# Biên bản xử lý lỗi chặn và chạy lại kiểm thử · 2026-12-30

**Kết quả: 4/4 lỗi chặn đã xử lý, mọi ca chạy lại đều pass.** Cả bốn lỗi đều do
môi trường máy chạy. Không có lỗi trong mã nguồn nên không sửa file code nào.

Chạy trên `main` tại commit `9a95c63`, Windows 11, Docker 29.10.2, Spark 3.5.4,
Kafka 3.8.1, Hadoop 3.3.6, Airflow 2.10.4. Giờ ghi theo Asia/Ho_Chi_Minh.

## Tổng hợp

| Lỗi | Biểu hiện | Cách xử lý | Chạy lại |
| --- | --- | --- | --- |
| E1 | `test_pos_producer.py` không import được `dotenv` | Tạo `.venv` (Python 3.12), cài `producer/requirements.txt` | PASS, 9/9 test |
| E2 | Không kết nối được Docker | Bật Docker Desktop, khởi động Kafka, HDFS, Spark | PASS, các service hoạt động |
| E3 | Hai file test Spark không import được `pyspark` trên host | Chạy bằng `spark-submit` trong `odap-spark-master` | PASS, cả hai file |
| E4 | Thiếu `.env` nên lệnh `docker exec --env-file .env` hỏng | Tạo `.env` từ `.env.example`, đặt mật khẩu Airflow | PASS, gồm cả DAG trên dịch vụ thật |

## E1. Thiếu `python-dotenv`

Trước khi xử lý:

```text
ImportError: Failed to import test module: test_pos_producer
ModuleNotFoundError: No module named 'dotenv'
```

Xử lý và chạy lại:

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r producer/requirements.txt tzdata
.\.venv\Scripts\python.exe -m unittest discover -s tests -p "test_pos_producer.py" -v
```

```text
Ran 9 tests in 0.004s
OK
```

Producer thật cũng đã gửi file mẫu lên một topic Kafka mới, độ trễ 1–5 giây:

```text
2026-12-30 15:36:04,702 complete topic=pos_check_1798619722 acknowledged=13
PASS: 13 ordered UTF-8 JSON records match the source; partition=0 offsets=0..12.
```

## E2. Docker chưa chạy

Trước khi xử lý:

```text
failed to connect to the docker API at npipe:////./pipe/dockerDesktopLinuxEngine
```

Xử lý: bật Docker Desktop rồi chạy
`docker compose --profile kafka --profile hdfs --profile spark up -d`.

```text
Safe mode is OFF
odap-spark-worker Up 4 minutes
odap-kafka Up 4 minutes (healthy)
odap-spark-master Up 4 minutes (healthy)
odap-datanode Up 4 minutes
odap-namenode Up 4 minutes (healthy)
```

## E3. Test Spark không chạy được trên host

Trước khi xử lý:

```text
ImportError: Failed to import test module: test_spark_batch_s1_10
ModuleNotFoundError: No module named 'pyspark'
ImportError: Failed to import test module: test_spark_hdfs
ModuleNotFoundError: No module named 'pyspark'
```

Hai file này được viết để chạy trong container. Chạy `unittest discover` cho toàn
bộ `tests/` trên host không có PySpark vẫn sẽ báo lỗi trên. Cách chạy đúng:

```powershell
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/tests/test_spark_hdfs.py
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master spark://spark-master:7077 /opt/tests/test_spark_batch_s1_10.py --with-hdfs
```

```text
[S1-06] Silver Parquet OK: count=2, sum_vnd=6,250,000
[S1-06] Gold CSV OK: count=2
[S1-06] PASS: Spark successfully wrote to and read from HDFS.
[S1-10] PASS: Sample Parquet aggregation, reconciliation, and idempotency verified.
[S1-10] PASS: Empty Silver produces header-only Gold CSV with no empty groups.
[S1-10] PASS: Invalid calendar date in Silver rejected cleanly.
[S1-10] PASS: HDFS Parquet -> single Gold CSV round-trip and idempotency verified.
[S1-10] ALL TESTS PASSED.
```

## E4. Thiếu file `.env`

Trước khi xử lý:

```text
open .env: The system cannot find the file specified.
```

Xử lý: sao chép `.env.example` thành `.env`, đặt `AIRFLOW_DB_PASSWORD`,
`AIRFLOW_ADMIN_PASSWORD` và `AIRFLOW_WEBSERVER_SECRET_KEY`. File đã được gitignore.
Sau đó chạy `docker compose --profile airflow up -d`.

```text
odap-airflow-scheduler Up 27 seconds
odap-airflow-webserver Up 27 seconds (healthy)
odap-airflow-init Exited (0) 27 seconds ago
odap-airflow-postgres Up 48 seconds (healthy)
User "admin" created with role "Admin"
```

Chạy `airflow dags test credit_card_daily` với PostgreSQL, cụm Spark, HDFS và
tỷ giá Vietcombank thật. Silver là dữ liệu mẫu, đầu ra nằm trong thư mục riêng
`/tmp/s113-rerun-1798620122` trên HDFS:

```text
[2026-12-30 15:42:17,556] INFO - INFO:root:Saved {"currency": "USD/VND", "processing_date": "2026-12-30", "effective_date": "2026-12-30", "rate": 25780.0, "source": "api"}
[2026-12-30 15:42:33,837] INFO - [batch] Reconciliation OK | silver_count=8 | silver_sum_vnd=10,084,500 | gold_rows(day=7, month=6, year=5)
fetch_fx_rate|success|1
run_spark_batch_gold_export|success|1
refresh_powerbi_dataset|skipped|1
```

Gold CSV khớp cả 18 dòng của `data/sample/sample_gold_merchant_totals.csv`.
`refresh_powerbi_dataset` bỏ qua là đúng thiết kế, vì S1-15 chưa được gắn vào DAG.

## Các ca còn lại

| Ca | Kết quả |
| --- | --- |
| Unit test trên host, gồm 9 test của E1 | 29/29 pass |
| S1-08, đọc Kafka bằng `--available-now` | 15 message: 13 `SCHEMA_OK`, 1 `INVALID_RECORD`, 1 `MALFORMED_JSON` |
| S1-09, lần chạy đầu | `PASS first: silver=7 quarantine=6` |
| S1-09, khởi động lại với cùng checkpoint | `PASS restart: silver=8 quarantine=7` |
| S1-13, `check_airflow_daily.py` | `PASS: FX saved, 18 Gold rows match, refresh skipped` |
| S1-13, mất cả hai nguồn tỷ giá | `PASS: missing FX blocked both export and refresh` |

## Chưa kiểm tra trong lần này

- Scheduler tự kích hoạt DAG lúc 06:00. DAG được chạy bằng lệnh và vẫn đang tạm
  dừng. Lần kích hoạt theo lịch gần nhất được ghi trong [S1-13-run.md](S1-13-run.md).
- Luồng nối liền từ producer đến Gold trên dữ liệu thật ở `/credit_card`.
- Làm mới Power BI (S1-15).
