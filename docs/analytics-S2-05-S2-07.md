# S2-05 và S2-07 — Q5, Q7 và Q9

Phụ trách: TV2. Kết quả dùng cho mục 7.5, 7.7 và 7.9 của báo cáo.

| Câu hỏi | Job | Nguồn trên HDFS | CSV trong `${HDFS_GOLD_DIR}/analytics/` |
| --- | --- | --- | --- |
| Q5 | `spark/batch/q5_user_bursts.py` | transaction_results | `q5_user_bursts.csv`, `q5_summary.csv` |
| Q7 | `spark/batch/q7_q9_fraud_users.py` | transaction_results | `q7_fraud_by_hour.csv`, `q7_fraud_by_hour_city.csv`, `q7_fraud_by_merchant.csv`, `q7_fraud_by_hour_merchant.csv` |
| Q9 | `spark/batch/q7_q9_fraud_users.py` | transaction_results | `q9_user_distribution.csv`, `q9_summary.csv` |

Hai job không thay đổi `merchant_totals.csv`. Silver chỉ dùng để đối chiếu số giao dịch thành công, lệch thì log cảnh báo. Chạy lại sẽ thay thế CSV cũ.

## Admin chỉnh cửa sổ

Sửa `.env` rồi chạy lại job. Không cần sửa code.

| Biến | Tùy chọn dòng lệnh | Mặc định | Giới hạn |
| --- | --- | ---: | --- |
| `Q5_WINDOW_MINUTES` | `--window-minutes` | 5 | 1–1440 |
| `Q5_MIN_TRANSACTIONS` | `--min-transactions` | 3 | 2–1000 |
| `FRAUD_MIN_ATTEMPTS` | `--min-attempts` | 20 | 1–1000000 |

Tùy chọn dòng lệnh được ưu tiên hơn `.env`. Để trống thì dùng mặc định.

Giá trị phải là số nguyên trong giới hạn. Giá trị sai (chữ, số thập phân, số âm, có dấu nháy hoặc kèm ghi chú cùng dòng) làm job dừng với mã thoát 2 trước khi mở Spark, nên CSV cũ giữ nguyên. Thông báo nêu rõ biến cần sửa:

```text
error: argument --window-minutes: expected a whole number from 1 to 1440, got 'abc' (.env key: Q5_WINDOW_MINUTES)
```

```powershell
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/spark-apps/batch/q5_user_bursts.py
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/spark-apps/batch/q5_user_bursts.py --window-minutes 3
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/spark-apps/batch/q7_q9_fraud_users.py
```

Cần chạy S1-09 phiên bản có S2-02 trước để có bảng `transaction_results` với đủ hai cờ và merchant. Q7/Q9 báo lỗi nếu gặp file cũ thiếu các cột này. Để phân tích một CSV POS mà không phát lại qua Kafka, thêm `--pos-csv /opt/spark-data/raw/<tên file>.csv --output-dir /tmp/analytics`. Chế độ này dùng cùng quy tắc phân loại của S1-09.

## Quy tắc

**Q5**
- Chỉ tính giao dịch `SUCCESS`, gom theo User và gộp mọi thẻ của User đó.
- Cửa sổ trượt tính cả hai đầu. Với 5 phút, khoảng cách đúng 300 giây vẫn đạt, 301 giây thì không.
- Các cửa sổ đạt ngưỡng có chung giao dịch được gộp thành một chuỗi. Vì vậy `duration_seconds` có thể dài hơn cửa sổ. `max_transactions_in_window` là số giao dịch nhiều nhất trong một cửa sổ.

**Q7 và Q9**
- Mẫu số là mọi giao dịch hợp lệ về cấu trúc, gồm cả giao dịch bị loại.
- Dùng hai cờ độc lập `is_fraud` và `has_pos_error`. Giao dịch vừa fraud vừa lỗi POS được đếm một lần ở mỗi cờ.
- Nhãn giống Q4: `ABNORMAL_REVIEW` khi tỷ lệ cao hơn tỷ lệ chung, `INSUFFICIENT_SAMPLE` khi chưa đủ mẫu, còn lại là `NORMAL_SUFFICIENT_SAMPLE`. Đây là nhãn để xem xét thêm, không phải kiểm định thống kê.
- Merchant được nhóm theo `merchant_name`. Một mã có thể xuất hiện ở nhiều thành phố, nên `city_count` cho biết số thành phố.
- Giao dịch không có User bị bỏ khỏi Q5 và Q9, kèm cảnh báo trong log.

### Cách tính tỷ lệ trung bình ở Q9

`q9_summary.csv` có ba loại trung bình. Cột lỗi POS tính giống cột fraud.

| Cột | Công thức | Ý nghĩa |
| --- | --- | --- |
| `mean_fraud_per_user` | tổng fraud / số User | Số vụ trung bình mỗi User, không phải tỷ lệ |
| `overall_fraud_rate_pct` | 100 × tổng fraud / tổng giao dịch | Tỷ lệ chung. User giao dịch nhiều có trọng số lớn hơn |
| `mean_user_fraud_rate_pct` | trung bình của (100 × fraud / giao dịch) từng User | Mỗi User có trọng số bằng nhau |

Nhãn `fraud_status` và `error_status` so với tỷ lệ **chung** `overall_*`. Trung bình theo User dễ bị lệch bởi User có ít giao dịch. Ví dụ User A có 1 fraud trên 10 giao dịch, User B có 1 trên 2: tỷ lệ chung là 2/12 = 16,67%, còn trung bình theo User là (10% + 50%) / 2 = 30%. Hai cột `overall_*` trước đây có tên `baseline_*`.

## Các cột trong CSV của Q7 và Q9

CSV dạng UTF-8 có header. Trong Power BI, nạp `merchant_name` và `user_id` dưới dạng Text để giữ nguyên mã dài. Cột `*_pct` tính theo phần trăm (15.3846 là 15,3846%).

| File Q7 | Mỗi dòng là |
| --- | --- |
| `q7_fraud_by_hour.csv` | Một giờ `hour_of_day` từ 0 đến 23, luôn đủ 24 dòng |
| `q7_fraud_by_hour_city.csv` | Một cặp `hour_of_day`, `merchant_city` có giao dịch |
| `q7_fraud_by_merchant.csv` | Một `merchant_name`, kèm `city_count` |
| `q7_fraud_by_hour_merchant.csv` | Một cặp `hour_of_day`, `merchant_name` có giao dịch |

| Cột chung của Q7 | Ý nghĩa |
| --- | --- |
| `attempt_count` | Số giao dịch hợp lệ, gồm cả giao dịch bị loại |
| `fraud_count` | Số giao dịch có `is_fraud = true` |
| `fraud_rate_pct` | `fraud_count / attempt_count`, để trống nếu nhóm không có giao dịch |
| `fraud_share_pct` | `fraud_count` / tổng fraud toàn bộ, để trống nếu không có fraud nào |
| `review_status` | Nhãn so với tỷ lệ chung |

| Cột `q9_user_distribution.csv` (mỗi dòng một User) | Ý nghĩa |
| --- | --- |
| `attempt_count`, `success_count` | Số giao dịch và số giao dịch thành công |
| `fraud_count`, `raw_error_count` | Số giao dịch có cờ fraud, có cờ lỗi POS |
| `fraud_and_error_count` | Số giao dịch có cả hai cờ, đã nằm trong hai cột trên |
| `fraud_rate_pct`, `error_rate_pct` | Tỷ lệ trên `attempt_count` của User |
| `fraud_status`, `error_status` | Nhãn so với tỷ lệ chung |

`q9_summary.csv` có một dòng, gồm tổng số, các giá trị trung bình ở mục trên, ngưỡng `min_attempts` đã dùng, và `high_fraud_user_count`, `high_error_user_count` là số User có nhãn `ABNORMAL_REVIEW`.

## Kiểm chứng logic trên mẫu S2-01

Dữ liệu này là giả lập, chỉ dùng để kiểm tra thuật toán.

| Câu hỏi | Kết quả | Khớp kỳ vọng |
| --- | --- | --- |
| Q5, 5 phút | User 101 (10:00–10:04, 2 thẻ) và User 103 thứ Bảy (đúng 300 giây) | Có |
| Q5, 3 phút | Không có chuỗi nào | Có |
| Q5, 6 phút | Thêm User 103 Chủ nhật (301 giây) | Có |
| Q7 | 5/5 fraud ở giờ 21, gồm Seattle 4 và Austin 1, trên 9 giao dịch (55,56%) | Có |
| Q7, merchant | 9001 có 4/26 fraud (15,38%), 9004 có 1/1, 9002 có 0/23, 9003 có 0/4 | Có |
| Q9, tỷ lệ | Fraud: chung 9,26%, trung bình theo User 9,62%. Lỗi: chung 5,56%, trung bình theo User 5,26% | Có |
| Q9 | User 104 có 5 fraud và 1 lỗi, User 102 có 2 lỗi, trung bình 1,25 fraud và 0,75 lỗi mỗi User | Có |

Với `--min-attempts 5`, User 102 (13,33%) và User 104 (7,69%) có tỷ lệ lỗi cao hơn mức chung 5,56%. Mỗi User chỉ có 12–15 giao dịch nên ngưỡng mặc định 20 sẽ báo chưa đủ mẫu.

## Kết quả trên tập gốc

Tập gốc có 19.963 giao dịch từ 2002 đến 2020 của **một** chủ thẻ, User 0.

### Q5

| Cửa sổ | Số chuỗi | Giao dịch trong chuỗi | Tỷ lệ trên 19.362 giao dịch thành công |
| ---: | ---: | ---: | ---: |
| 3 phút | 28 | 84 | 0,43% |
| 5 phút | 54 | 166 | 0,86% |

Nới cửa sổ từ 3 lên 5 phút làm số chuỗi tăng gần gấp đôi. Với 5 phút, 50 chuỗi có 3 giao dịch và 4 chuỗi có 4 giao dịch. Có 46/54 chuỗi bắt đầu trong giờ 13 và 15 chuỗi dùng từ 2 thẻ trở lên. Giờ 13 vốn là giờ đông thứ hai của User này, nên các chuỗi có thể chỉ là thói quen mua sắm, chưa phải dấu hiệu gian lận. Giờ trong tập gốc chỉ chính xác đến phút, nên các ca sát ngưỡng có thể lệch gần một phút.

### Q7

Cả 27 giao dịch fraud nằm trong khung 07:00–16:59, trong khi tỷ lệ chung là 0,1353%.

| Giờ | Giao dịch | Fraud | Tỷ lệ |
| ---: | ---: | ---: | ---: |
| 15 | 71 | 4 | 5,63% |
| 08 | 188 | 2 | 1,06% |
| 11 | 387 | 4 | 1,03% |
| 07 | 573 | 4 | 0,70% |
| 14 | 379 | 2 | 0,53% |
| 09 | 970 | 5 | 0,52% |
| 12 | 390 | 2 | 0,51% |
| 10 | 391 | 1 | 0,26% |
| 16 | 618 | 1 | 0,16% |
| 13 | 3.104 | 2 | 0,06% |

- Giờ 09 có nhiều fraud nhất. Giờ 15 có tỷ lệ cao nhất nhưng chỉ dựa trên 71 giao dịch.
- Giờ 06 đông nhất với 9.255 giao dịch và không có fraud.
- `ONLINE` chiếm 15/27 fraud, trải trên 9 khung giờ. Phần còn lại nằm ở Corona, Claremont và Upland (mỗi nơi 3), Chula Vista, Pasadena và La Verne (mỗi nơi 1).
- Mỗi cặp giờ và địa điểm có tối đa 2 fraud, nên chưa đủ để kết luận về một cặp cụ thể.
- Chưa có số liệu theo merchant trên tập gốc. Cần chạy lại job với `--pos-csv` rồi bổ sung từ `q7_fraud_by_merchant.csv`.

### Q9

| User | Giao dịch | Fraud | Lỗi POS | Cả hai |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 19.963 | 27 (0,1353%) | 574 (2,8753%) | 0 |

Chỉ có một User nên tỷ lệ của User này, tỷ lệ chung và trung bình theo User đều bằng nhau. Tập gốc **không thể** cho biết User nào có tỷ lệ lỗi cao. Cần dữ liệu thật của nhiều User để trả lời phần này.

## Kiểm thử

```powershell
docker exec odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/tests/test_spark_s205_s207.py
```

Chạy trong container như trên. Trên Windows, `unittest discover` sẽ bỏ qua file này.

Ngày 02/01/2027, 8/8 test đạt trên Spark 3.5.4. Test so Q5 với một cách tính độc lập trên dữ liệu ngẫu nhiên, gồm giao dịch trùng giây và chuỗi qua nửa đêm, và thử các cấu hình không hợp lệ. `check_s109_restart.py` đạt cả hai lượt qua Kafka và HDFS thật với schema mới. Hai job đã đọc và ghi trên đầu ra của lượt đó trong thư mục `/tmp` riêng. Chưa chạy trên dữ liệu `/credit_card` vì ở đó chưa có bảng `transaction_results`. Số liệu tập gốc ở trên lấy từ phiên bản trước, chưa chạy lại sau thay đổi này.
