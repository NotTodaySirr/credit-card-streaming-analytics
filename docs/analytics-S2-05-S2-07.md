# S2-05 và S2-07 — Q5, Q7 và Q9

Phụ trách: TV2. Kết quả dùng cho mục 7.5, 7.7 và 7.9 của báo cáo.

| Câu hỏi | Job | Nguồn trên HDFS | CSV trong `${HDFS_GOLD_DIR}/analytics/` |
| --- | --- | --- | --- |
| Q5 | `spark/batch/q5_user_bursts.py` | transaction_results | `q5_user_bursts.csv`, `q5_summary.csv` |
| Q7 | `spark/batch/q7_q9_fraud_users.py` | Silver và Quarantine | `q7_fraud_by_hour.csv`, `q7_fraud_by_hour_city.csv` |
| Q9 | `spark/batch/q7_q9_fraud_users.py` | transaction_results và Quarantine | `q9_user_distribution.csv`, `q9_summary.csv` |

Hai job không thay đổi schema hay `merchant_totals.csv`. Chạy lại sẽ thay thế CSV cũ.

## Admin chỉnh cửa sổ

Sửa `.env` rồi chạy lại job. Không cần sửa code.

| Biến | Tùy chọn dòng lệnh | Mặc định | Giới hạn |
| --- | --- | ---: | --- |
| `Q5_WINDOW_MINUTES` | `--window-minutes` | 5 | 1–1440 |
| `Q5_MIN_TRANSACTIONS` | `--min-transactions` | 3 | 2–1000 |
| `FRAUD_MIN_ATTEMPTS` | `--min-attempts` | 20 | từ 1 |

Tùy chọn dòng lệnh được ưu tiên hơn `.env`. Giá trị sai làm job dừng trước khi đọc dữ liệu.

```powershell
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/spark-apps/batch/q5_user_bursts.py
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/spark-apps/batch/q5_user_bursts.py --window-minutes 3
docker exec --env-file .env odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/spark-apps/batch/q7_q9_fraud_users.py
```

Cần chạy S1-09 phiên bản có S2-02 trước để có bảng `transaction_results`. Để phân tích một CSV POS mà không phát lại qua Kafka, thêm `--pos-csv /opt/spark-data/raw/<tên file>.csv --output-dir /tmp/analytics`. Chế độ này dùng cùng quy tắc phân loại của S1-09.

## Quy tắc

**Q5**
- Chỉ tính giao dịch `SUCCESS`, gom theo User và gộp mọi thẻ của User đó.
- Cửa sổ trượt tính cả hai đầu. Với 5 phút, khoảng cách đúng 300 giây vẫn đạt, 301 giây thì không.
- Các cửa sổ đạt ngưỡng có chung giao dịch được gộp thành một chuỗi. Vì vậy `duration_seconds` có thể dài hơn cửa sổ. `max_transactions_in_window` là số giao dịch nhiều nhất trong một cửa sổ.

**Q7 và Q9**
- Mẫu số là mọi giao dịch hợp lệ về cấu trúc, gồm cả giao dịch bị loại.
- Q9 đọc cả hai cờ gốc. Giao dịch vừa fraud vừa lỗi POS được đếm một lần ở mỗi cờ.
- Nhãn giống Q4: `ABNORMAL_REVIEW` khi tỷ lệ cao hơn tỷ lệ chung, `INSUFFICIENT_SAMPLE` khi chưa đủ mẫu, còn lại là `NORMAL_SUFFICIENT_SAMPLE`. Đây là nhãn để xem xét thêm, không phải kiểm định thống kê.
- Giao dịch không có User bị bỏ khỏi Q5 và Q9, kèm cảnh báo trong log.

## Kiểm chứng logic trên mẫu S2-01

Dữ liệu này là giả lập, chỉ dùng để kiểm tra thuật toán.

| Câu hỏi | Kết quả | Khớp kỳ vọng |
| --- | --- | --- |
| Q5, 5 phút | User 101 (10:00–10:04, 2 thẻ) và User 103 thứ Bảy (đúng 300 giây) | Có |
| Q5, 3 phút | Không có chuỗi nào | Có |
| Q5, 6 phút | Thêm User 103 Chủ nhật (301 giây) | Có |
| Q7 | 5/5 fraud ở giờ 21, gồm Seattle 4 và Austin 1, trên 9 giao dịch (55,56%) | Có |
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

### Q9

| User | Giao dịch | Fraud | Lỗi POS | Cả hai |
| ---: | ---: | ---: | ---: | ---: |
| 0 | 19.963 | 27 (0,1353%) | 574 (2,8753%) | 0 |

Chỉ có một User nên tỷ lệ của User này cũng là tỷ lệ chung. Tập gốc **không thể** cho biết User nào có tỷ lệ lỗi cao. Cần dữ liệu thật của nhiều User để trả lời phần này.

## Kiểm thử

```powershell
docker exec odap-spark-master /opt/spark/bin/spark-submit --master "local[2]" /opt/tests/test_spark_s205_s207.py
```

Ngày 02/01/2027, 5/5 test đạt trên Spark 3.5.4. Test so Q5 với một cách tính độc lập trên dữ liệu ngẫu nhiên, gồm giao dịch trùng giây và chuỗi qua nửa đêm. Số liệu tập gốc ở trên cũng khớp với một phép tính riêng bằng Python. Hai job đã đọc và ghi trên HDFS thật với mẫu S2-01 trong thư mục `/tmp` riêng. Chưa chạy trên dữ liệu `/credit_card` vì ở đó chưa có bảng `transaction_results`.
