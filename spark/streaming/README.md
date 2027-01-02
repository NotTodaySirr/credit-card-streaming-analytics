# S1-09 — Kafka → Silver, Quarantine và kết quả giao dịch

Chạy từ thư mục gốc bằng PowerShell. Bật Kafka, HDFS và spark-master theo README.
Cần có topic POS và tỷ giá S1-07 trên HDFS trước khi chạy thật.
Dùng các biến trong .env của dự án để truyền cấu hình vào spark-master.

```powershell
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" --conf spark.jars.ivy=/tmp/ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 /opt/spark-apps/streaming/silver_stream.py
```

Mỗi 30 giây, driver phân loại tối đa 500 message theo schemas/README.md.
Silver dùng silver.schema.json. Quarantine lưu topic, partition, offset,
raw_value dạng binary và reason. HDFS_TRANSACTION_RESULTS_DIR lưu User, thẻ,
ngày giờ, merchant, số tiền USD, kết quả SUCCESS, FRAUD hoặc POS_ERROR và hai cờ
độc lập is_fraud, has_pos_error của từng giao dịch trước lọc theo
transaction_results.schema.json. Nếu .env chưa có biến này, job dùng
HDFS_BASE_DIR/transaction_results. Ba thư mục chứa Parquet, mỗi batch có dữ liệu
ghi một file cho mỗi nhánh tương ứng. HDFS rename công bố file hoàn chỉnh.
Chỉ chạy một writer cho một topic. Khi gặp lỗi, chạy lại cùng lệnh với cùng
checkpoint, topic và thư mục đầu ra. Không xóa riêng checkpoint vì tên file
dùng topic và batch ID để bỏ qua phần đã ghi khi thử lại.
Tỷ giá hợp lệ gần nhất tính theo giờ Việt Nam được lưu dưới
HDFS_CHECKPOINT_DIR/s1-09/<topic>/rates. Nếu thiếu tỷ giá, cập nhật S1-07 rồi chạy lại.
Checkpoint đã chạy trước khi có bảng kết quả sẽ không ghi bù các batch cũ.

Ví dụ thống kê theo User trong PySpark:

```python
results = spark.read.parquet("hdfs://namenode:9000/credit_card/transaction_results")
results.groupBy("user_id", "result").count().show()
```

## Kiểm thử

```powershell
python -m unittest discover -s tests -p test_s109.py
$topic = "s109-test-" + [guid]::NewGuid().ToString("N")
docker exec odap-kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:29092 --create --topic $topic --partitions 1 --replication-factor 1
docker cp tests/check_s109_restart.py odap-spark-master:/tmp/check_s109_restart.py
foreach ($phase in 'first','restart') {
    docker exec --env-file .env -e KAFKA_TOPIC=$topic odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" --conf spark.jars.ivy=/tmp/ivy --packages org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.4 /tmp/check_s109_restart.py $phase
    if ($LASTEXITCODE) { throw "Failed $phase" }
}
```

Mỗi lần kiểm thử dùng topic mới và HDFS /tmp/<topic>/ riêng. Hai tiến trình
Spark dùng chung checkpoint. Đối chiếu toàn bộ 15 ca acceptance_cases.json
ở 25.000 VND/USD, gồm cả số lần xuất hiện, payload và offset bị loại.
Kỳ vọng batch 0 có 7 Silver, 6 Quarantine và 10 kết quả. Sau batch 1, tổng là
8 Silver, 7 Quarantine và 11 kết quả.
