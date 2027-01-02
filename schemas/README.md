# Hợp đồng dữ liệu HD10 v1

Phạm vi S1-02 của TV2. Mục II–IV của đề HD10 xác định dữ liệu POS, sáu trường giao dịch thành công, thống kê theo merchant và kỳ ngày/tháng/năm. Các tên cột, kiểu dữ liệu, quy tắc phân loại và đường dẫn bên dưới là quy ước triển khai của dự án.

## Kafka — một dòng CSV thành một JSON

Gửi một JSON object UTF-8 vào value của từng message trên topic cấu hình bằng `KAFKA_TOPIC` (mặc định `pos_transactions`). [JSON Schema](kafka.schema.json) định nghĩa đúng 15 key theo header CSV, kể cả dấu cách và dấu hỏi. Tất cả giá trị là chuỗi, ô trống là `""`. Dùng trình đọc CSV có hỗ trợ trường được bao bằng dấu nháy để giữ nguyên các giá trị như `"Bad PIN,Insufficient Balance"`. Giữ nguyên mã định danh và giá trị thô để Spark kiểm tra.

```json
{
  "User": "0",
  "Card": "0",
  "Year": "2002",
  "Month": "9",
  "Day": "1",
  "Time": "06:42",
  "Amount": "$38.48",
  "Use Chip": "Swipe Transaction",
  "Merchant Name": "-727612092139916043",
  "Merchant City": "Monterey Park",
  "Merchant State": "CA",
  "Zip": "91754.0",
  "MCC": "5411",
  "Errors?": "",
  "Is Fraud?": "No"
}
```

### Phân loại giao dịch

Đọc bảng từ trên xuống và lấy nhánh đầu tiên khớp. Mỗi message bị loại có đúng một lý do chính. Quarantine ghi vào `HDFS_QUARANTINE_DIR` và giữ payload gốc cùng Kafka topic, partition, offset và mã lý do để đối soát.

| Thứ tự | Điều kiện | Đầu ra |
| --- | --- | --- |
| 1 | Kafka value rỗng, UTF-8 lỗi hoặc JSON sai cú pháp | Quarantine · `MALFORMED_JSON` |
| 2 | JSON sai cấu trúc hoặc trường nghiệp vụ không hợp lệ theo quy tắc bên dưới | Quarantine · `INVALID_RECORD` |
| 3 | `Is Fraud?` là `Yes` sau khi trim và so sánh không phân biệt hoa thường | Quarantine · `FRAUD` |
| 4 | `Errors?` còn nội dung sau khi trim | Quarantine · `POS_ERROR` |
| 5 | `Is Fraud?` là `No`, `Errors?` rỗng sau khi trim và tất cả kiểm tra đều đạt | Silver, sau đó góp vào Gold |

- Trim các trường dùng để kiểm tra và tạo Silver. `Card`, `Merchant Name`, `Merchant City` phải có nội dung. Giữ `Card` và `Merchant Name` dưới dạng chuỗi, kể cả dấu âm hoặc số 0 đầu của mã. `Merchant City = ONLINE` hợp lệ. `User`, `Use Chip`, `Merchant State`, `Zip`, `MCC` chỉ kiểm tra theo cấu trúc Kafka.
- `Year` có 4 chữ số trong khoảng 0001–9999. `Month` và `Day` có 1–2 chữ số và phải tạo thành ngày lịch Gregory hợp lệ. `Time` là giờ 24h có dạng `HH:mm` hoặc `HH:mm:ss`, phút và giây trong khoảng 00–59. Giờ thiếu giây được thêm `:00`. Ngày giờ lấy từ giao dịch gốc và giữ nguyên theo đồng hồ của dữ liệu nguồn.
- `Amount` sau trim khớp `^\$?-?[0-9]{1,14}(\.[0-9]{1,2})?$`. Bỏ dấu `$` đầu chuỗi rồi đọc theo `DECIMAL(16,2)`. Số âm và số 0 hợp lệ nếu các kiểm tra còn lại đạt. Số âm giữ nguyên dấu khi tính `SUM` và vẫn tính một giao dịch trong `COUNT`.
- Cờ fraud sau trim phải là `Yes` hoặc `No`, không phân biệt hoa thường. Cờ rỗng hoặc giá trị khác thuộc `INVALID_RECORD`.

## Silver — giao dịch thành công

[Spark StructType JSON](silver.schema.json) quy định các cột bắt buộc của Parquet tại `HDFS_SILVER_DIR`.

| Cột | Kiểu Spark | Quy tắc |
| --- | --- | --- |
| `card` | string | Giá trị cột CSV `Card` |
| `transaction_date` | string | `dd/MM/yyyy`, ví dụ `01/09/2002` |
| `transaction_time` | string | `HH:mm:ss`, ví dụ `06:42:00` |
| `merchant_name` | string | Giá trị `Merchant Name`, dùng để nhóm ở Gold |
| `merchant_city` | string | Giá trị `Merchant City` |
| `amount_vnd` | decimal(28,0) | Tiền USD nhân tỷ giá, làm tròn một lần đến đồng bằng `HALF_UP` |

Stream áp dụng tỷ giá USD/VND đang có hiệu lực cho ngày xử lý theo `Asia/Ho_Chi_Minh`. Khi cần, dùng tỷ giá hợp lệ cuối cùng theo quy tắc FX của dự án. Nếu chưa có tỷ giá hợp lệ, lỗi thuộc vận hành và cần xử lý lại trước khi ghi Silver. Giữ cùng phiên bản tỷ giá khi thử lại một micro-batch để kết quả quy đổi nhất quán.

## Kết quả giao dịch — dữ liệu trước lọc

[Spark StructType JSON](transaction_results.schema.json) quy định bảng Parquet tại `HDFS_TRANSACTION_RESULTS_DIR`. Mỗi message Kafka hợp lệ có đúng một dòng, kể cả giao dịch không thành công. Bảng này tách riêng nên Silver và Gold giữ nguyên hợp đồng.

| Cột | Kiểu Spark | Quy tắc |
| --- | --- | --- |
| `topic`, `partition`, `offset` | string, integer, long | Vị trí message trên Kafka, là khóa dòng |
| `user_id` | string | Giá trị `User` sau trim, có thể rỗng vì nguồn không bắt buộc |
| `card` | string | Giá trị `Card`. Mã này chỉ là số thứ tự thẻ của từng User nên cần ghép với `user_id` |
| `transaction_date` | string | `dd/MM/yyyy`, theo giao dịch gốc |
| `transaction_time` | string | `HH:mm:ss`, theo giao dịch gốc |
| `result` | string | `SUCCESS`, `FRAUD` hoặc `POS_ERROR`, chỉ giữ lý do chính |
| `merchant_name`, `merchant_city` | string | Giá trị `Merchant Name`, `Merchant City` |
| `merchant_state`, `zip`, `mcc`, `use_chip` | string | Giá trị gốc sau trim, có thể rỗng |
| `amount_usd` | decimal(16,2) | `Amount` bỏ dấu `$`, có thể âm. Chưa quy đổi VND vì giao dịch bị loại không cần tỷ giá |
| `pos_errors` | string | Nội dung `Errors?` sau trim, rỗng nếu không có lỗi |
| `is_fraud` | boolean | `true` khi `Is Fraud?` là `Yes` |
| `has_pos_error` | boolean | `true` khi `pos_errors` khác rỗng |

- `result` theo đúng thứ tự phân loại ở trên. Giao dịch vừa fraud vừa lỗi POS có kết quả `FRAUD`.
- Hai cờ `is_fraud` và `has_pos_error` độc lập với nhau. Giao dịch trên có cả hai cờ là `true`. Khi đếm lỗi POS, dùng `has_pos_error`, không dùng `result = 'POS_ERROR'`.
- Các cột sau `result` được thêm sau. File Parquet cũ không có chúng và đọc ra `null`. Muốn có đủ cột, phát lại topic với checkpoint và các thư mục đầu ra mới.
- `MALFORMED_JSON` và `INVALID_RECORD` chỉ nằm ở Quarantine vì không có đủ thông tin tin cậy.
- Đối soát: số dòng `SUCCESS` bằng số dòng Silver. Số dòng `FRAUD` và `POS_ERROR` bằng số dòng cùng lý do ở Quarantine.
- Để sắp xếp theo thời gian, dùng `to_timestamp(concat_ws(' ', transaction_date, transaction_time), 'dd/MM/yyyy HH:mm:ss')`.

## Gold — CSV cho Power BI

[Spark StructType JSON](gold.schema.json) quy định kiểu và thứ tự cột. Batch xuất một CSV UTF-8 phân cách bằng dấu phẩy có header tại `${HDFS_GOLD_DIR}/merchant_totals.csv`. Power BI nạp `merchant_name` dưới dạng Text để giữ nguyên các ID dài.

```csv
period_grain,period_start,merchant_name,total_amount_vnd,transaction_count
day,2002-09-01,-727612092139916043,987000,2
```

- Khóa dòng là `(period_grain, period_start, merchant_name)`. `period_grain` nhận `day`, `month` hoặc `year`. `period_start` có định dạng `yyyy-MM-dd` và lần lượt là ngày giao dịch, ngày đầu tháng hoặc ngày đầu năm.
- Đọc `transaction_date` từ Silver bằng mẫu `dd/MM/yyyy`. Mỗi khóa hiện diện có `total_amount_vnd = SUM(amount_vnd)` và `transaction_count = COUNT(*)`. Có thể có tổng âm hoặc bằng 0. Không phát sinh dòng cho nhóm rỗng.
- Khi công bố lại, thay thế snapshot Gold tại cùng đường dẫn. Chạy lại với cùng snapshot Silver phải cho cùng tập hợp dòng và số liệu. CSV ghi số nguyên theo hệ thập phân, không dấu phân cách hàng nghìn hay ký hiệu tiền tệ. Báo lỗi nếu phép cộng vượt kiểu công bố.
- Mỗi giao dịch đóng góp một lần vào từng cấp kỳ. Khi cộng chỉ số trong Power BI, lọc một `period_grain` để tránh đếm ba lần.

## Đối soát nghiệm thu

[Fixture JSON](acceptance_cases.json) chứa value Kafka, nhánh kỳ vọng và các dòng đầu ra. Gửi nguyên văn `raw_value` nếu có. Với `value`, serialize object sang JSON. Mỗi ca có `expected_quarantine` phải tạo đúng một dòng Quarantine và không có dòng Silver. Các hàng Silver và Gold trong fixture theo đúng thứ tự cột của hai StructType. So sánh bảng theo tập hợp có tính số lần xuất hiện. Tỷ giá cố định **25.000 VND/USD** chỉ dùng để kiểm thử.

Ví dụ ngày 01/09/2002, merchant `-727612092139916043` có hai giao dịch thành công là 38,48 và 1,00 USD. Gold cấp ngày có `SUM = 987.000 VND` và `COUNT = 2`. Ca fraud kiêm lỗi POS và ca sai số tiền của cùng merchant trong ngày đi vào Quarantine.

Đối chiếu riêng toàn bộ CSV đính kèm ở cùng tỷ giá. Kỳ vọng **19.963** dòng đầu vào, **19.362** dòng Silver, **27** `FRAUD`, **574** `POS_ERROR` và **0** dòng lỗi cấu trúc hoặc trường nghiệp vụ. Gold có **17.299** dòng cấp ngày, **6.735** dòng cấp tháng và **2.067** dòng cấp năm. Tại **mỗi** cấp, tổng `transaction_count` là **19.362** và tổng `total_amount_vnd` là **39.038.851.500 VND**.
