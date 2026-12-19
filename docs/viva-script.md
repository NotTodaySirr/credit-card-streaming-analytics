# Kịch bản Demo & Vấn đáp Đồ án HD10 (CSC17106)

- **Phụ trách tổng hợp:** TV3 (`S1-18`)
- **Mục tiêu:** Demo mạch lạc luồng `CSV → Kafka (1–5s) → Spark Streaming (+ VCB FX) → HDFS → Spark Batch → Gold CSV → Power BI`, có lịch ngày từ **Apache Airflow**, và đảm bảo 4 thành viên trả lời chắc chắn phần mình phụ trách.
- **Thời lượng dự kiến:** 12–15 phút demo + 5–10 phút vấn đáp.

---

## 1. Checklist chuẩn bị trước giờ vấn đáp (15 phút trước khi vào phòng)

- [ ] Bật Docker Desktop; chạy `docker compose --profile all up -d` và kiểm tra `docker compose ps` tất cả service `Up (healthy)`.
- [ ] Kiểm tra `C:\Windows\System32\drivers\etc\hosts` trên máy chạy Power BI đã có `127.0.0.1 namenode datanode`.
- [ ] Kiểm tra Personal Data Gateway đang `Running` (máy TV4) và Power BI Desktop / Power BI Service mở sẵn.
- [ ] Mở sẵn 4 tab trình duyệt:
  1. HDFS NameNode UI: `http://localhost:9870`
  2. Spark Master UI: `http://localhost:8080`
  3. Airflow Web UI: `http://localhost:8081`
  4. Power BI Service Workspace (hoặc Power BI Desktop).
- [ ] Chuẩn bị sẵn 1 tập CSV thử nhỏ (`data/sample/sample_pos_transactions.csv` hoặc bản mẫu có sẵn 10–20 dòng gồm hợp lệ + `FRAUD` + `POS_ERROR` + số âm) để demo live nhanh trong 30–60 giây.
- [ ] Chuẩn bị sẵn **thư mục ảnh chụp & log dự phòng** (từ buổi chạy thử `S1-16`/`S1-17`) phòng trường hợp mạng phòng thi chậm hoặc Web Scraping Vietcombank bị chặn IP.

---

## 2. Kịch bản Demo từng bước (phân vai 4 thành viên)

| Bước | Thời lượng | Người trình bày | Thao tác trực tiếp trên màn hình | Kết quả cần chỉ cho GV thấy |
| :-: | :-: | :---: | :--- | :--- |
| **1** | 2 phút | **TV3** | Mở sơ đồ kiến trúc trong `docs/report.md` và bảng phân công | Giới thiệu bài toán HD10, luồng Real-time vs Batch, 5 yêu cầu tối thiểu và vai trò 4 thành viên. |
| **2** | 3 phút | **TV1** | Chạy `docker compose ps`, mở NameNode UI (`9870`) chỉ rõ 5 thư mục `/credit_card/*`. Chạy POS Producer trên file mẫu. | Terminal in log gửi từng dòng CSV thành JSON lên topic `pos_transactions` kèm khoảng nghỉ ngẫu nhiên `1–5s`. |
| **3** | 3 phút | **TV2** | Mở Spark Master UI (`8080`) + terminal log Spark Streaming & FX Fetcher. | Chỉ rõ: (a) lấy tỷ giá USD/VND Vietcombank + demo/log fallback Web Scraping khi API lỗi; (b) lọc `FRAUD`/`POS_ERROR` vào `/credit_card/quarantine`; (c) ghi giao dịch hợp lệ chuẩn `dd/MM/yyyy`, `HH:mm:ss`, `amount_vnd` vào `/credit_card/silver` kèm `/credit_card/checkpoints`. |
| **4** | 2 phút | **TV3** | Chạy Spark Batch `aggregate_merchant_totals.py` (hoặc trigger từ Airflow), mở `/credit_card/gold/merchant_totals.csv` qua WebHDFS. | Chỉ rõ log đối soát `silver_count == gold_count`, `silver_sum_vnd == gold_sum_vnd` ở cả 3 cấp `day`, `month`, `year`; 1 file CSV UTF-8 duy nhất, chạy lại lần 2 vẫn cho kết quả y hệt (idempotent). Nếu còn giờ, giới thiệu nhanh Q1/Q3/Q4 (`S1-20`). |
| **5** | 3 phút | **TV1 & TV4** | Mở Airflow UI (`8081`) chỉ rõ DAG lịch ngày (`Asia/Ho_Chi_Minh`: `FX → Batch → Refresh`), trigger chạy. Mở Power BI hiển thị trang Merchant. | Bộ lọc `day`/`month`/`year`, tổng VNĐ và số giao dịch theo từng `Merchant Name` khớp bảng đối soát Gold CSV; minh chứng refresh tự động / Scheduled refresh + Gateway. |

---

## 3. Kế hoạch dự phòng khi demo gặp sự cố

1. **API Vietcombank timeout hoặc bị chặn mạng phòng thi:**
   - Hệ thống tự động chuyển sang Web Scraping; nếu cả 2 lỗi mạng, job ghi log lỗi rõ ràng và dùng tỷ giá hợp lệ gần nhất trong `/credit_card/fx_rates` để luồng demo không bị đứng.
2. **Power BI Service / Gateway mất kết nối mạng:**
   - Chuyển sang Power BI Desktop bấm **Refresh** đọc trực tiếp từ `http://localhost:9870` (chứng minh dữ liệu mới lên ngay) + trình bày log `ViaApi` & `Scheduled` đã xác minh trong `powerbi/S1-04-access-check.md`.
3. **Docker port proxy Windows bị treo (`Empty reply from server`):**
   - Chạy nhanh `docker compose --profile hdfs --profile spark up -d --force-recreate` (sự cố đã ghi nhận và có cách xử lý sẵn từ `S1-04`).

---

## 4. Bộ câu hỏi vấn đáp trọng tâm & Gợi ý trả lời

### Phần TV1 (Hạ tầng, Kafka, HDFS, Airflow DAG)
1. **Tại sao dùng Kafka chế độ KRaft thay vì ZooKeeper?**
   - Kafka 3.8.1 hỗ trợ KRaft ổn định, bỏ bớt container ZooKeeper giúp giảm RAM/CPU cho máy sinh viên và đơn giản hóa cấu hình Docker Compose.
2. **Tại sao tách 2 listener `localhost:9092` và `kafka:29092`?**
   - Script Producer chạy trên máy host cần địa chỉ `localhost:9092`, trong khi Spark chạy trong mạng Docker `odap-net` kết nối nội bộ qua `kafka:29092`.
3. **Làm sao chứng minh Producer phát theo chu kỳ ngẫu nhiên 1–5s?**
   - Producer dùng `random.uniform(1, 5)` giữa hai lần gửi và in rõ thời gian nghỉ + offset/timestamp từng bản ghi ra log.
4. **Airflow cấu hình múi giờ thế nào để chạy đúng cuối ngày giờ Việt Nam?**
   - Thiết lập `TZ=Asia/Ho_Chi_Minh` và `AIRFLOW__CORE__DEFAULT_TIMEZONE=Asia/Ho_Chi_Minh` trong `docker-compose.yml` và khai báo DAG với timezone tương ứng.

### Phần TV2 (Schema, Tỷ giá VCB, Spark Streaming)
5. **Nếu một dòng vừa có `Is Fraud? = Yes` vừa có `Errors? = Bad PIN` thì xếp vào đâu?**
   - Theo thứ tự ưu tiên trong `schemas/README.md`, `FRAUD` có độ ưu tiên cao hơn `POS_ERROR`, nên bản ghi đi vào Quarantine với lý do chính là `FRAUD` (và không trùng lặp 2 lần).
6. **Vì sao phải có cả API và Web Scraping cho tỷ giá Vietcombank? Nếu cả hai cùng lỗi thì sao?**
   - Theo yêu cầu đề HD10, API/XML là nguồn chính vì nhanh và ổn định cấu trúc; Web Scraping là dự phòng khi endpoint XML lỗi. Nếu cả hai đều hỏng (mất mạng/VCB bảo trì), hệ thống log cảnh báo rõ ràng và giữ tỷ giá hợp lệ gần nhất trong `/credit_card/fx_rates` để không gián đoạn xử lý ngày.
7. **Checkpoint trong Spark Structured Streaming có tác dụng gì?**
   - Lưu Kafka offsets và trạng thái micro-batch tại `/credit_card/checkpoints`; khi job tắt và khởi động lại, Spark đọc tiếp từ offset kế tiếp, tránh mất dữ liệu hoặc xử lý lại từ đầu.
8. **Tại sao lấy `transaction_date` theo cột `Year/Month/Day` gốc chứ không lấy ngày hệ thống hiện tại?**
   - Đề bài yêu cầu lưu ngày giao dịch thực tế phát sinh trên máy POS (`dd/MM/yyyy`) để thống kê chính xác theo ngày, tháng, năm của giao dịch.

### Phần TV3 (Dữ liệu mẫu, Spark Batch, Gold CSV, Phân tích mở rộng)
9. **Làm sao đảm bảo số liệu Gold chính xác và không bị nhân đôi khi Airflow chạy lại Batch trong ngày?**
   - Job `aggregate_merchant_totals.py` dùng `decimal(28,0)` → `decimal(38,0)` (không dùng float tránh sai số làm tròn), bật `spark.sql.ansi.enabled=true` chống tràn số, tự đối soát `SUM`/`COUNT` của cả 3 cấp `day`/`month`/`year` với Silver trước khi xuất, và ghi ra thư mục tạm rồi `rename` nguyên tử thay thế đúng 1 file `/credit_card/gold/merchant_totals.csv` (idempotent).
10. **Tại sao không dùng trực tiếp `df.write.csv(...)` ghi thẳng ra `/credit_card/gold/merchant_totals.csv`?**
    - Spark `write.csv` tạo ra **thư mục** chứa `part-00000-*.csv` và `_SUCCESS`, không phải 1 file đơn. Đổi tên file `part-*.csv` duy nhất ra đúng đường dẫn file giúp cả WebHDFS `op=OPEN` lẫn Power BI đọc trực tiếp ổn định.
11. **Giao dịch số tiền âm (vd. `$-99.00`) được xử lý thế nào ở Batch?**
    - Theo hợp đồng `S1-02`, giao dịch hợp lệ có số tiền âm (hoàn tiền/đảo giao dịch) giữ nguyên dấu khi cộng `SUM` và vẫn tính là `1` giao dịch trong `COUNT`.
12. **Trong phân tích mở rộng Q4 (tỷ lệ fraud), tại sao phải dùng mẫu số là tổng giao dịch trước lọc?**
    - Nếu chỉ lấy Silver làm mẫu số thì Silver đã loại hết fraud rồi (tỷ lệ luôn 0%). Do đó mẫu số phải là tổng giao dịch hợp lệ cấu trúc trước lọc (`Silver + FRAUD + POS_ERROR`) và cần ngưỡng số giao dịch tối thiểu để tránh tỷ lệ ảo `100%` ở merchant chỉ có 1 giao dịch.

### Phần TV4 (Power BI & Refresh tự động)
13. **Vì sao trong Power BI phải ép `merchant_name` thành kiểu Text và lọc 1 `period_grain`?**
    - `Merchant Name` có các mã 19 chữ số (vd. `-727612092139916043`), nếu để số sẽ bị mất độ chính xác; còn Gold CSV gom cả 3 cấp `day`, `month`, `year` trong cùng 1 bảng nên nếu không lọc 1 `period_grain` thì tổng sẽ bị cộng 3 lần.
14. **Vì sao cần thêm `127.0.0.1 namenode datanode` vào file `hosts` Windows và dùng Personal Gateway?**
    - WebHDFS của Hadoop redirect luồng tải dữ liệu từ `namenode:9870` sang hostname nội bộ `datanode:9864`; ngoài Docker Windows không phân giải được `datanode` nếu thiếu dòng `hosts`. Còn Power BI Service chạy trên cloud không tự truy cập được `localhost` nên cần Personal Gateway làm cầu nối.
15. **Xử lý việc tích hợp Airflow làm mới Power BI thế nào khi tài khoản trường không cấp Service Principal?**
    - Đã xác minh ở `S1-04`: Refresh API hoạt động với tài khoản người dùng (`MicrosoftPowerBIMgmt`, `ViaApi Completed`), còn với vận hành tự động không tương tác thì cấu hình **Scheduled refresh** ngay sau khung giờ DAG Airflow và để task trong DAG ghi nhận trạng thái / kích hoạt khi có quyền phù hợp.
