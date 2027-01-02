# Kịch bản Demo & Vấn đáp Đồ án HD10 (CSC17106)

- **Phụ trách tổng hợp:** TV3 (`S1-18` / `SCRUM-21`, cập nhật Sprint 2 `01/01/2027`)
- **Mục tiêu:** Demo mạch lạc cả hai luồng:
  1. **Luồng lõi (Sprint 1):** `CSV → Kafka (1–5s) → Spark Streaming (+ VCB FX) → HDFS (Silver/Quarantine) → Spark Batch → Gold CSV → Power BI`, điều phối lịch ngày bằng **Apache Airflow**.
  2. **Luồng mở rộng (Sprint 2):** **Realtime Live Feed `1s` (`S2-03` → `127.0.0.1:8090` → Dashboard Realtime `S2-04`)** và kết quả phân tích **Q1–Q10** (tách bạch kiểm chứng thuật toán trên `S2-01` vs thực nghiệm trên tập gốc `19,963` dòng).
- **Thời lượng dự kiến:** 12–15 phút demo + 5–10 phút vấn đáp.

---

## 1. Checklist chuẩn bị trước giờ vấn đáp (15 phút trước khi vào phòng)

- [ ] Bật Docker Desktop; chạy `docker compose --profile all --profile live up -d` và kiểm tra `docker compose ps` tất cả service `Up (healthy)`.
- [ ] Kiểm tra `http://127.0.0.1:8090/health` trả về OK (dịch vụ Live Feed `S2-03`) và `C:\Windows\System32\drivers\etc\hosts` trên máy chạy Power BI đã có `127.0.0.1 namenode datanode`.
- [ ] Kiểm tra Personal Data Gateway đang `Running` (máy TV4) và Power BI Desktop / Power BI Service + Dashboard Realtime mở sẵn.
- [ ] Mở sẵn 5 tab trình duyệt:
  1. HDFS NameNode UI: `http://localhost:9870`
  2. Spark Master UI: `http://localhost:8080`
  3. Airflow Web UI: `http://localhost:8081`
  4. Live Feed API summary: `http://127.0.0.1:8090/api/v1/summary` & Dashboard Realtime (TV4)
  5. Power BI Service Workspace (hoặc Power BI Desktop).
- [ ] Chuẩn bị sẵn tập mẫu (`data/sample/sample_pos_transactions.csv` 13 dòng hoặc `data/sample/synthetic_pos_transactions.csv` 54 dòng có sẵn đáp án tính tay `synthetic_expected_results.json`) để demo live nhanh trên topic riêng mà không làm bẩn dữ liệu gốc.
- [ ] Chuẩn bị sẵn **thư mục ảnh chụp & biên bản dự phòng** (`tests/S1-13-run.md`, `tests/S1-17-run.md`, `tests/S2-03-run.md`, `powerbi/S1-04-access-check.md`) phòng trường hợp mạng phòng thi chậm hoặc Vietcombank chặn IP.

---

## 2. Kịch bản Demo từng bước (phân vai 4 thành viên)

| Bước | Thời lượng | Người trình bày | Thao tác trực tiếp trên màn hình | Kết quả cần chỉ cho GV thấy |
| :-: | :-: | :---: | :--- | :--- |
| **1** | 2 phút | **TV3** | Mở sơ đồ kiến trúc hai đường nóng/lạnh trong `docs/report.md` và bảng phân công | Giới thiệu bài toán HD10, kiến trúc Batch cuối ngày vs Realtime Live Feed `1s`, hợp đồng dữ liệu và vai trò 4 thành viên. |
| **2** | 3 phút | **TV1** | Chạy `docker compose ps`, mở NameNode UI (`9870`) chỉ rõ các thư mục `/credit_card/*`. Chạy POS Producer phát dữ liệu mẫu (`1–5s`) song song với `live_stream.py`. | Terminal in log gửi từng dòng JSON đúng 15 trường kèm khoảng nghỉ `1–5s`; `http://127.0.0.1:8090/api/v1/summary` cập nhật ngay với độ trễ đo được `median 1.86s`, `p95 2.69s`. |
| **3** | 3 phút | **TV2** | Mở Spark Master UI (`8080`) + terminal log Spark Streaming (`silver_stream.py`) & FX Fetcher (`fetch_fx_rate.py`). | Chỉ rõ: (a) lấy tỷ giá USD/VND Vietcombank (`api` + fallback `scrape` + `cached_last_valid`); (b) lọc `FRAUD`/`POS_ERROR` vào `/credit_card/quarantine`; (c) ghi giao dịch hợp lệ chuẩn `dd/MM/yyyy`, `HH:mm:ss`, `amount_vnd` vào `/credit_card/silver` + bảng `transaction_results` (`S2-02`) phục vụ Q5/Q7/Q9 kèm checkpoint chịu lỗi. |
| **4** | 3 phút | **TV3** | Chạy Spark Batch `aggregate_merchant_totals.py`, mở `/credit_card/gold/merchant_totals.csv` qua WebHDFS; trình bày nhanh các phát hiện nổi bật Q1–Q10 trong `docs/report.md`. | Log đối soát `silver_count == gold_count`, `silver_sum_vnd == gold_sum_vnd` ở cả 3 cấp `day`/`month`/`year`, 1 file CSV UTF-8 đơn idempotent. Điểm nhấn Q1–Q10 trên tập gốc `19,963` dòng: giờ `06` chiếm `45.91%` (`z=+4.48`), `La Verne` dẫn đầu Q2, `ONLINE` có fraud `1.14%` (~8.4× baseline) & `26.28%` GD lớn `P95`, Q8 chuẩn hóa theo ngày quan sát biến `-59.66%` thô thành `+0.76%`/ngày cuối tuần. |
| **5** | 3 phút | **TV1 & TV4** | Mở Airflow UI (`8081`) chỉ rõ DAG lịch ngày (`Asia/Ho_Chi_Minh`: `FX → Batch → Refresh`). Mở Power BI (Gold cuối ngày) và Dashboard Realtime (`S2-04`). | Power BI lọc `day`/`month`/`year` khớp bảng đối soát Gold CSV (`merchant_name` kiểu Text), minh chứng refresh + Gateway; Dashboard Realtime cập nhật tức thời từ `live-api` khi producer gửi thêm giao dịch mới. |

---

## 3. Kế hoạch dự phòng khi demo gặp sự cố

1. **API Vietcombank timeout hoặc bị chặn mạng phòng thi:**
   - Hệ thống tự chuyển sang Web Scraping; nếu cả hai lỗi mạng, job ghi log `ERROR` và dùng `cached_last_valid` trong `/credit_card/fx_rates` để luồng demo không đứng.
2. **Power BI Service / Gateway mất kết nối mạng:**
   - Chuyển sang Power BI Desktop bấm **Refresh** đọc trực tiếp từ `http://localhost:9870` + trình bày log `ViaApi` & `Scheduled` đã xác minh trong `powerbi/S1-04-access-check.md`.
3. **Live API (`8090`) gián đoạn giữa buổi demo:**
   - Chứng minh ngay tính chịu lỗi đã test ở `tests/S2-03-run.md`: Silver & Gold Batch vẫn chạy độc lập; bật lại container `live-api` và chạy lại `live_stream.py` cùng checkpoint → số liệu tự bắt kịp và khớp Gold không trùng lặp.
4. **Docker port proxy Windows bị treo (`Empty reply from server`):**
   - Chạy `docker compose --profile hdfs --profile spark up -d --force-recreate`.

---

## 4. Bộ câu hỏi vấn đáp trọng tâm & Gợi ý trả lời

### Phần TV1 (Hạ tầng, Kafka, HDFS, Airflow DAG, Live Feed `S2-03`)
1. **Tại sao dùng Kafka chế độ KRaft thay vì ZooKeeper?**
   - Kafka 3.8.1 hỗ trợ KRaft ổn định, bỏ bớt container ZooKeeper giúp giảm RAM/CPU và đơn giản hóa cấu hình Docker Compose.
2. **Tại sao tách 2 listener `localhost:9092` và `kafka:29092`?**
   - Producer chạy trên máy host dùng `localhost:9092`, còn Spark chạy trong mạng Docker `odap-net` dùng `kafka:29092`.
3. **Làm sao chứng minh Producer phát theo chu kỳ ngẫu nhiên `1–5s`?**
   - Producer dùng `random.uniform(1, 5)` giữa các bản ghi, đợi broker ACK từng bản ghi vào partition `0` và in rõ `wait_seconds` + offset ra log (`tests/S1-17-run.md` & `data/sample/S2-01-synthetic.md`).
4. **Luồng Realtime `S2-03` làm sao tránh trùng lặp số liệu khi Spark retry hoặc replay?**
   - Dịch vụ SQLite (`infra/live/store.py`) dùng khóa duy nhất `(topic, partition, offset)` và commit cả batch trước khi trả ACK cho Spark. Test replay toàn bộ `55` offset trong `tests/S2-03-run.md` cho kết quả `inserted=0` và tổng khớp 100% với Gold Batch.
5. **Tại sao tách riêng `live_stream.py` (trigger `1s`) khỏi `silver_stream.py` (trigger `30s`)?**
   - Nếu gộp chung trigger `1s` vào HDFS Silver sẽ sinh rất nhiều file Parquet nhỏ và lỗi API sẽ kéo sập cả luồng lưu trữ lõi. Tách riêng giúp đạt độ trễ feed `p95 = 2,688 ms` trong khi đường HDFS/Gold vẫn an toàn độc lập khi `live-api` ngừng.

### Phần TV2 (Schema, Tỷ giá VCB, Spark Streaming, `S2-02`, Q5/Q7/Q9)
6. **Nếu một dòng vừa có `Is Fraud? = Yes` vừa có `Errors? = Bad PIN` thì xếp vào đâu?**
   - Theo thứ tự ưu tiên trong `schemas/README.md`, `FRAUD` ưu tiên cao hơn `POS_ERROR` khi định tuyến vào Quarantine (nhánh chính `FRAUD`, không đếm trùng). Tuy nhiên ở phân tích **Q9**, cả hai cờ nguyên bản đều được giữ để không bỏ sót lỗi POS đi kèm giao dịch gian lận.
7. **Vì sao phải có cả API và Web Scraping cho tỷ giá Vietcombank? Nếu cả hai cùng lỗi thì sao?**
   - API/XML là nguồn chính vì nhanh và chuẩn cấu trúc; Web Scraping là phương án dự phòng khi XML lỗi. Nếu cả hai đều lỗi, hệ thống log `ERROR` và dùng `cached_last_valid` gần nhất; nếu cache trống thì thoát khác `0` để Airflow chặn các task phụ thuộc (`tests/S1-13-run.md`).
8. **Checkpoint trong Spark Structured Streaming có tác dụng gì?**
   - Lưu Kafka offsets, trạng thái micro-batch và phiên bản tỷ giá ghim theo `batch_id` tại `/credit_card/checkpoints`; khi khởi động lại, Spark đọc tiếp đúng offset kế tiếp (`7→8` Silver, `6→7` Quarantine trong `tests/S1-17-run.md`).
9. **Vì sao Sprint 2 thêm bảng `transaction_results` (`S2-02`) mà không thêm cột `User` trực tiếp vào Silver?**
   - Để không phá vỡ hợp đồng 6 cột của Silver (`S1-02`) và toàn bộ pipeline Gold/Power BI đã ổn định, đồng thời lưu đầy đủ `18` cột (gồm `user_id`, `card`, `merchant_*`, `amount_usd` và 2 cờ độc lập `is_fraud`, `has_pos_error`) cho Q5, Q7, Q9.
10. **Trong Q5, quản trị viên muốn đổi cửa sổ 5 phút thành 3 phút có phải sửa code không? Kết quả trên tập gốc thế nào?**
   - Không cần sửa code — chỉ sửa biến `Q5_WINDOW_MINUTES` / `Q5_MIN_TRANSACTIONS` trong `.env` (hoặc truyền CLI `--window-minutes`). Giá trị sai làm job thoát sớm với mã lỗi `2` trước khi mở Spark. Trên tập gốc, cửa sổ `3` phút bắt được `28` chuỗi (`0.43%`), còn `5` phút bắt được `54` chuỗi (`0.86%`, trong đó `46/54` bắt đầu ở giờ `13`).
11. **Ở Q9, tại sao phải phân biệt `overall_fraud_rate_pct` với `mean_user_fraud_rate_pct`?**
   - `overall_fraud_rate_pct` chia tổng fraud cho tổng giao dịch toàn tập (phản ánh đúng trọng số khối lượng), còn `mean_user_fraud_rate_pct` tính trung bình cộng tỷ lệ của từng user nên dễ bị kéo lệch bởi user chỉ có 1–2 giao dịch. Vì vậy nhãn `ABNORMAL_REVIEW` luôn so với `overall_*`.

### Phần TV3 (Dữ liệu mẫu, Spark Batch, Gold CSV, Phân tích mở rộng Q1–Q10)
12. **Làm sao đảm bảo số liệu Gold chính xác và không bị nhân đôi khi Airflow chạy lại Batch trong ngày?**
    - `aggregate_merchant_totals.py` dùng `decimal(28,0)` → `decimal(38,0)` (không dùng float), bật `spark.sql.ansi.enabled=true` chống tràn số, đối soát tự động `SUM`/`COUNT` cả 3 cấp `day`/`month`/`year` với Silver trước khi xuất, và ghi vào thư mục tạm rồi `rename` nguyên tử thay thế đúng 1 file `/credit_card/gold/merchant_totals.csv` (idempotent).
13. **Tại sao không dùng trực tiếp `df.write.csv(...)` ghi thẳng ra `/credit_card/gold/merchant_totals.csv`?**
    - `write.csv` tạo ra **thư mục** chứa `part-00000-*.csv` và `_SUCCESS`. Đổi tên nguyên tử ra 1 file đơn giúp WebHDFS `op=OPEN` và Power BI đọc trực tiếp ổn định.
14. **Tại sao Q4 phải dùng mẫu số trước lọc và ngưỡng cỡ mẫu tối thiểu (`min_tx_threshold = 20`)?**
    - Silver đã loại hết fraud nên mẫu số bắt buộc là tổng giao dịch hợp lệ cấu trúc trước lọc (`valid + fraud + pos_error`). Ngưỡng cỡ mẫu tối thiểu tránh báo động giả ở các điểm chỉ có 1–3 giao dịch: trên tập gốc `19,963` dòng, `Claremont` (`3/3 = 100%`) và `Chula Vista` (`1/1 = 100%`) được tách sang `INSUFFICIENT_SAMPLE`, làm nổi bật đúng điểm nóng thực sự là **`ONLINE` (`15/1,317 = 1.14%`, gấp 8.4× baseline `0.14%`)**.
15. **Tại sao Q6 phải loại giao dịch số tiền âm, còn Gold/Q1/Q2/Q3/Q8 thì giữ?**
    - Ở Gold và tổng hợp doanh số ròng, `642` giao dịch hoàn tiền (`-2.19` tỷ VNĐ) phải giữ dấu để khớp tổng tiền thực. Riêng Q6 định nghĩa "giao dịch mua giá trị lớn" theo phân vị (`P95 = 4.36M`, `P99 = 10.66M`); giữ số âm sẽ kéo lệch phân vị xuống thấp và sai tỷ trọng doanh số mua.
16. **Tại sao Q8 phải chuẩn hóa theo số ngày dương lịch thực tế (`observed_days`)?**
    - Một tuần có `5` ngày trong tuần và chỉ `2` ngày cuối tuần. Trên tập gốc, nếu nhìn tổng thô thì cuối tuần thấp hơn `-59.66%` VNĐ, nhưng sau khi chia cho số ngày quan sát (`4,446` vs `1,780` ngày), bình quân cuối tuần thực chất **cao hơn nhẹ** (`+1.94%` GD/ngày, `+0.76%` VNĐ/ngày).
17. **Tại sao trong Q2, `La Verne` (`31k` dân) lại vượt xa `San Diego` (`1.39M` dân)?**
    - Tập CSV gốc chỉ gồm giao dịch của `1` chủ thẻ (`User 0`) sinh sống tại cụm phía Đông Los Angeles (`La Verne`, `Mira Loma`, `Monterey Park` chiếm `85.46%` giá trị vật lý). Nhóm chỉ rõ giới hạn dữ liệu này thay vì suy diễn sai quy luật nhân khẩu học chung.

### Phần TV4 (Power BI, Refresh tự động & Dashboard Realtime)
18. **Vì sao trong Power BI phải ép `merchant_name` thành kiểu Text, dùng `HASONEVALUE` và lọc 1 `period_grain`?**
    - `Merchant Name` có mã 19 chữ số âm (`-727612092139916043`), nếu để kiểu số sẽ bị mất độ chính xác; còn Gold CSV gom chung 3 cấp `day`/`month`/`year` nên trong `S1-11`, mọi measure DAX đều bọc `IF(HASONEVALUE(gold_merchant_totals[period_grain]), ...)` kết hợp slicer Single Select để tuyệt đối không cộng dồn 3 lần.
19. **Vì sao cần thêm `127.0.0.1 namenode datanode` vào `hosts` Windows và chuyển sang Web connector (`Web.Contents` WebHDFS `?op=OPEN`) trên Power BI Service?**
    - WebHDFS redirect từ `namenode:9870` sang `datanode:9864` (hostname nội bộ Docker); ngoài ra Power BI Service từ chối refresh truy vấn `Hdfs.Files` từ `S1-11`, nên ở `S1-14` TV4 chuyển sang Web connector đọc trực tiếp `merchant_totals.csv?op=OPEN` qua Personal Gateway và đã kiểm chứng refresh thành công (`10,084,500 → 11,084,500 VND`).
20. **Xử lý tích hợp Airflow làm mới Power BI thế nào khi tài khoản trường không cấp Service Principal?**
    - Đã xác minh ở `S1-04`: Refresh API chạy thành công với tài khoản người dùng (`MicrosoftPowerBIMgmt`), còn với vận hành tự động không tương tác thì kết hợp **Scheduled refresh** ngay sau khung giờ DAG Airflow (`06:00` → `07:00 UTC+7`) cùng task ghi nhận trạng thái trong DAG.
