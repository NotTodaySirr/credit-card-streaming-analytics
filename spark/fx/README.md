# S1-07 – Tỷ giá USD/VND

Chạy một lần mỗi ngày trước batch bằng task Airflow `fetch_fx_rate` của TV1.
Tạo `.env` từ `.env.example` trước khi khởi động Spark. Cần các biến
`VCB_FX_API_URL`, `VCB_FX_SCRAPE_URL`, `HDFS_NAMENODE_URL` và `HDFS_FX_DIR`.
Khi HDFS và Spark đã chạy, từ thư mục gốc dùng

```sh
docker compose exec spark-master /opt/spark/bin/spark-submit --master "local[1]" /opt/spark-apps/fx/fetch_fx_rate.py
```

Mỗi ngày theo giờ Việt Nam có một file `$HDFS_FX_DIR/YYYY-MM-DD.json`.
Chạy lại thay thế file cùng ngày. Ví dụ khi cả hai nguồn lỗi

```json
{"currency":"USD/VND","processing_date":"2026-12-22","effective_date":"2026-12-21","rate":25920.0,"source":"cached_last_valid"}
```

`rate` là số VND cho 1 USD theo giá mua chuyển khoản Vietcombank.
Ưu tiên XML (`api`), sau đó đọc bảng currentDataExchange trong HTML (`scrape`).
Nếu cả hai lỗi, job ghi ERROR, giữ ngày niêm yết và giá hợp lệ gần nhất.
Nếu chưa có giá hợp lệ, job thoát khác 0 để dừng tác vụ phụ thuộc.
Streaming nên giữ nguyên bản ghi đã chọn khi thử lại cùng micro-batch.

Kiểm thử ngoại tuyến bằng `python -m unittest discover -s tests -p test_fx_rate.py -v`.
Để thử nguồn thật khi đã đặt hai biến URL trong môi trường, chạy
`python spark/fx/fetch_fx_rate.py --local-dir "$env:TEMP/fx-test"` trong PowerShell.
