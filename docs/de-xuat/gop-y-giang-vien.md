# Góp ý của giảng viên và hướng xử lý

> Tất cả góp ý đã được xử lý trong [đề xuất bản 2](de-xuat-v2.md).

Nguồn: comment của cô Trịnh Vũ Tuyết trên bản đề xuất Google Docs, ngày 19/10/2026 (4 comment).

**Ý chung từ các comment:** môn học là *Lưu trữ và xử lý dữ liệu lớn*, nên trọng tâm là **tổ chức lưu trữ và xử lý**,
không phải mô hình học máy. Phần phân tích chỉ cần một phương pháp, và phải giải thích được phương pháp đó
**ảnh hưởng thế nào đến cách tổ chức lưu trữ**.

| # | Cô comment vào đoạn | Nội dung comment | Cách hiểu | Việc cần làm | Trạng thái |
|---|---|---|---|---|---|
| 1 | Mục 1, bốn "bài toán thực tế": theo dõi xu hướng, phát hiện sự kiện bất thường, gom bài cùng sự kiện, đánh giá thái độ độc giả | `?` | Chưa rõ cô hỏi gì: có thể bốn bài toán quá nhiều và quá rộng, hoặc chưa rõ dữ liệu nào phục vụ bài toán nào. Bài toán 4 (thái độ độc giả) cần bình luận, mà crawler hiện **không thu thập bình luận**. | Thu gọn còn 2 bài toán chính, đúng tên đề tài: (1) xu hướng theo thời gian, (2) phát hiện bùng phát. Gom bài cùng sự kiện là phần mở rộng. Bỏ sentiment. **Nên hỏi lại cô** dấu `?` này nghĩa là gì. | Đã sửa trong bản 2 (mục 1, 12); vẫn nên hỏi lại cô |
| 2 | Mục 3, thách thức trùng lặp: "một bài được nhiều RSS liệt kê" | "là trên các nguồn khác nhau?" | Câu văn đang lẫn hai loại trùng lặp. | Viết lại cho tách bạch: **(a) trong cùng một báo**, một bài nằm ở nhiều feed RSS (trang chủ, chuyên mục), xử lý bằng `article_id` theo mã số bài (crawler đã làm). **(b) giữa các báo khác nhau**, cùng một tin được đăng lại gần như nguyên văn, xử lý bằng so khớp nội dung (MinHash LSH). | Đã sửa trong bản 2 (mục 3.3) |
| 3 | Mục 6.1, vector hóa: TF-IDF, thử thêm PhoBERT / sentence-embedding | "có thể lựa chọn không 1 pp và tập trung cho phần tổ chức lưu trữ, phân tích yc phân tích tác động đến tổ chức lưu trữ ntn" | Chỉ chọn **một** phương pháp. Dồn sức cho tổ chức lưu trữ, và phần phân tích phải nêu rõ nó đòi hỏi gì ở tầng lưu trữ. | Chỉ dùng **TF-IDF** (hoặc đếm từ khóa/n-gram), bỏ PhoBERT. Thêm mục "Tác động của phân tích tới tổ chức lưu trữ", xem bên dưới. | Đã sửa trong bản 2 (mục 3, 6, 8, 9) |
| 4 | Mục 6.4, topic modeling (LDA, chọn K theo coherence, huấn luyện lại hằng tuần) | "không phải trọng tâm môn học, k nên ưu tiên" | LDA là phần học máy, không phải trọng tâm môn. | Bỏ LDA khỏi phạm vi chính (để thành phần tùy chọn nếu còn thời gian). Dùng **chuyên mục đã chuẩn hóa + từ khóa/n-gram** làm "chủ đề" cho xu hướng và bùng phát. | Đã sửa trong bản 2 (bỏ LDA) |

## Gợi ý mục mới cho đề xuất: tác động của phân tích tới tổ chức lưu trữ

Đây là phần cô yêu cầu (comment 3). Mỗi phép phân tích kéo theo một quyết định lưu trữ:

| Phân tích | Cách truy cập dữ liệu | Quyết định lưu trữ |
|---|---|---|
| Đếm từ khóa / n-gram theo ngày × báo × chuyên mục | Quét theo khoảng thời gian, chỉ đọc vài cột | Parquet (lưu theo cột), **phân vùng theo ngày đăng** `published_date=`, lọc phân vùng khi truy vấn |
| TF-IDF | Cần document frequency trên toàn kho | Bảng trung gian `term_df` tính bằng MapReduce/Spark, cập nhật tăng dần theo ngày thay vì tính lại toàn bộ |
| Bùng phát z-score: so cửa sổ hiện tại với baseline 14 ngày cùng khung giờ | Đọc chuỗi thời gian theo từ khóa | Bảng tổng hợp sẵn `term_counts_hourly` (từ khóa, giờ, số bài, số báo). Không đọc lại văn bản gốc. Speed layer giữ state 14 ngày |
| Khử trùng lặp giữa các báo (MinHash LSH) | Tra cứu chữ ký theo bucket trong 48 giờ | Lưu chữ ký MinHash cạnh bài, phân vùng theo ngày để chỉ so trong cửa sổ gần |
| Sửa / gỡ bài | Lấy phiên bản mới nhất mỗi bài | Master dataset trên HDFS **chỉ ghi thêm** (giữ mọi phiên bản: `version_no`, `is_removed`). Batch view chỉ lấy bản mới nhất |
| Dashboard thời gian thực + tìm kiếm toàn văn | Truy vấn ngẫu nhiên, độ trễ thấp | Elasticsearch: index theo ngày (`articles-YYYY.MM.DD`), tách index batch view / realtime view |

Nên thêm phần so sánh, có số đo thực tế: định dạng (JSON gzip vs Parquet), cách phân vùng (theo giờ crawl vs theo ngày đăng vs theo báo), kích thước file trên HDFS (tránh nhiều file nhỏ).

## Chênh lệch giữa đề xuất và crawler hiện có (`ingestion/news-crawler`)

| Mục | Đề xuất ghi | Crawler hiện tại | Đề nghị |
|---|---|---|---|
| Danh sách báo | Có Dân trí, Znews, Lao Động, Người Lao Động, CafeF | Chạy 10 báo: VnExpress, Tuổi Trẻ, Thanh Niên, VietnamNet, Nhân Dân, VietnamPlus, Tiền Phong, VTC News, SGGP, VOV. Dân trí và Lao Động đang tắt (bị chặn) | Sửa bảng nguồn trong đề xuất theo danh sách thật |
| Bình luận độc giả | Có (bảng `comments`, ~20.000/ngày) | Không thu thập | Bỏ khỏi đề xuất (khớp với việc bỏ sentiment) |
| Dữ liệu lịch sử | Crawl ngược 2–3 năm (~2,9 triệu bài, ~88 GB) | Cấu hình crawl ngược 6 tháng | Tính lại ước lượng dung lượng (mục 4) theo số liệu crawl thật; cần thì bổ sung corpus công khai |
| Công cụ crawl | Scrapy + trafilatura | httpx + selectolax + trafilatura | Sửa mô tả |
| Phân vùng dữ liệu thô | `source/yyyy/mm/dd` | `dt=YYYY-MM-DD/hour=HH` theo **giờ thu thập** | Giữ landing theo giờ thu thập (append-only), vùng clean phân vùng theo ngày đăng |
| Kafka | Topic `raw_articles`, `comments`, `alerts` | Chỉ ghi file (`FileSink`), chưa có `KafkaSink` | Viết `KafkaSink` trong `ingestion/kafka_producer/` |
