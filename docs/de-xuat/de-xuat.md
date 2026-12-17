> Bản chuyển từ Google Docs ngày 17/12/2026 (bản gốc: `de-xuat.docx`, có comment của giảng viên). Góp ý xem ở [gop-y-giang-vien.md](gop-y-giang-vien.md).

# Đề xuất BTL Big Data: Xu hướng và sự kiện bất thường trên báo chí Việt Nam

## 1. Tên đề tài và mục tiêu

Tên đề tài: Phân tích xu hướng và phát hiện sự kiện bất thường trên báo chí Việt Nam (Vietnamese News Trend Analysis and Event Burst Detection).

Bối cảnh. Mỗi ngày các báo điện tử Việt Nam đăng hàng nghìn bài viết. Người đọc, doanh nghiệp, cơ quan truyền thông và nhà nghiên cứu khó nắm được chủ đề nào đang nổi lên, bùng phát lúc nào và những bài nào cùng nói về một sự kiện.

Bài toán thực tế mà hệ thống giải quyết:

Theo dõi xu hướng dư luận theo thời gian (chủ đề nào tăng, giảm, có tính mùa vụ).

Phát hiện sớm sự kiện bất thường: thiên tai, sự cố, biến động thị trường, vụ việc gây chú ý.

Gom các bài viết từ nhiều báo về cùng một sự kiện, xác định báo đưa tin đầu tiên.

Đánh giá thái độ của độc giả đối với từng chủ đề, sự kiện.

Mục tiêu của bài tập lớn:

Xây dựng và cài đặt đầy đủ kiến trúc Lambda theo sơ đồ của môn học: Flume/Kafka, HDFS, MapReduce, Spark, Elasticsearch, Spark SQL, Hive, Impala, Spark MLlib, Tableau, Matlab, Radoop.

Thu thập và lưu trữ dữ liệu báo chí đáp ứng 3V (volume, velocity, variety).

Áp dụng thống kê và học máy (topic modeling, phát hiện bùng phát, phân cụm, sentiment) để khai phá thông tin ẩn trong dữ liệu.

Xây dựng dashboard cho biết chủ đề nào đang tăng mạnh, thời điểm bùng phát và các bài viết liên quan.

## 2. Nguồn dữ liệu

Dữ liệu được crawl từ khoảng 10 báo điện tử lớn, kết hợp ba cách thu thập: RSS (dữ liệu mới), trang chuyên mục và sitemap (dữ liệu lịch sử), trang bình luận (dữ liệu độc giả).

| Báo | URL | Chuyên mục nổi bật |
|---|---|---|
| VnExpress | https://vnexpress.net | Thời sự, kinh doanh, khoa học |
| Tuổi Trẻ | https://tuoitre.vn | Thời sự, xã hội |
| Thanh Niên | https://thanhnien.vn | Thời sự, đời sống |
| Dân trí | https://dantri.com.vn | Xã hội, giáo dục |
| VietnamNet | https://vietnamnet.vn | Chính trị, công nghệ |
| Znews | https://znews.vn | Giải trí, công nghệ |
| Lao Động | https://laodong.vn | Lao động, việc làm |
| Người Lao Động | https://nld.com.vn | Thời sự, pháp luật |
| VTC News | https://vtcnews.vn | Thời sự, thể thao |
| CafeF | https://cafef.vn | Tài chính, chứng khoán |

Nhóm sẽ khảo sát từng báo trong tuần đầu để xác định báo nào có RSS, sitemap và bình luận công khai, rồi chốt danh sách cuối cùng.

Dữ liệu lịch sử bổ sung cho batch layer: crawl ngược 2–3 năm qua sitemap và trang chuyên mục; có thể dùng thêm các corpus tin tức tiếng Việt công khai trên GitHub/Kaggle (ví dụ bộ news-corpus của binhvq), sau khi kiểm tra giấy phép.

Nguyên tắc crawl: tôn trọng robots.txt, giới hạn 1 request/giây cho mỗi báo, chỉ dùng cho mục đích học tập.

## 3. Dữ liệu thu thập và thách thức

Bài báo (bảng articles):

| Trường | Kiểu | Mô tả |
|---|---|---|
| article_id | string | Hash của URL chuẩn hóa |
| url | string | Đường dẫn gốc |
| source | string | Tên báo |
| category_raw | string | Chuyên mục theo cách đặt tên của báo |
| category | string | Chuyên mục đã chuẩn hóa (khoảng 12 nhóm chung) |
| title | text | Tiêu đề |
| sapo | text | Đoạn tóm tắt đầu bài |
| content | text | Nội dung đã làm sạch |
| author | string | Tác giả (có thể thiếu) |
| tags | array | Từ khóa do báo gắn (có thể thiếu) |
| published_at | timestamp | Thời gian đăng |
| crawled_at | timestamp | Thời gian thu thập |
| image_count, word_count | int | Thống kê bài viết |
| raw_html | binary | HTML gốc, chỉ lưu ở HDFS |

Bình luận (bảng comments, nếu báo cho phép): comment_id, article_id, content, likes, created_at.

Thông tin được sinh ra trong quá trình xử lý: tokens, topic_id, topic_prob, event_id, sentiment, is_duplicate.

Các thách thức về dữ liệu:

Không đồng nhất (heterogeneity): mỗi báo một cấu trúc HTML, cách đặt tên chuyên mục và định dạng thời gian khác nhau. Giải pháp: parser riêng cho từng báo kết hợp thư viện trích xuất tổng quát (trafilatura), bảng ánh xạ chuyên mục.

Thiếu dữ liệu: thiếu tác giả, tag, sapo; một số bài chỉ có video hoặc ảnh. Giải pháp: cho phép null, loại bài có nội dung dưới 50 từ khỏi phân tích NLP.

Trùng lặp: một bài được nhiều RSS liệt kê; một tin được nhiều báo đăng lại gần như nguyên văn. Giải pháp: khử trùng theo URL và theo nội dung (MinHash LSH).

Dữ liệu thay đổi: bài bị sửa hoặc gỡ sau khi đăng. Giải pháp: lưu mọi phiên bản trong HDFS (dữ liệu bất biến), view chỉ lấy bản mới nhất.

Xử lý tiếng Việt: cần tách từ ("thành phố" là một từ), chuẩn hóa dấu và Unicode, loại stopword.

Bị chặn khi crawl: giới hạn tốc độ, đổi user-agent hợp lệ, lịch crawl lệch nhau giữa các báo.

## 4. Yêu cầu lưu trữ và đặc trưng 3V

Hệ thống dự kiến lưu khoảng 130 GB dữ liệu trên HDFS (khoảng 260 GB với hệ số nhân bản 2), cộng khoảng 35 GB index Elasticsearch. Các con số dưới đây là ước lượng ban đầu, giả định 10 báo × khoảng 400 bài/ngày; nhóm sẽ đo lại sau tuần crawl thử đầu tiên.

| Thành phần | Số bản ghi | Dung lượng ước tính |
|---|---|---|
| Dữ liệu mới mỗi ngày (HTML nén + text + bình luận) | ~4.000 bài, ~20.000 bình luận | ~160 MB/ngày |
| Dữ liệu mới trong 3 tháng thực hiện | ~360.000 bài | ~14 GB |
| Dữ liệu lịch sử crawl ngược 2 năm (HTML nén gzip) | ~2,9 triệu bài | ~88 GB |
| Text đã làm sạch, token, kết quả xử lý (Parquet) | ~3,3 triệu bài | ~25 GB |
| Index Elasticsearch (text, batch view, realtime view) | ~3,3 triệu tài liệu | ~35 GB |

Volume: hàng triệu bài viết và bình luận, hơn 100 GB dữ liệu thô, vượt khả năng xử lý thuận tiện trên một máy bằng công cụ thông thường.

Velocity: dữ liệu đến liên tục cả ngày, trung bình khoảng 170 bài/giờ, cao điểm buổi sáng có thể gấp 2–3 lần, cộng thêm bình luận. Crawler poll RSS mỗi 2–5 phút. Khi demo, có chế độ phát lại dữ liệu lịch sử với tốc độ x100 để mô phỏng một đợt bùng phát tin tức.

Variety: HTML bán cấu trúc với 10 cấu trúc khác nhau, văn bản tự do tiếng Việt, metadata có cấu trúc (thời gian, chuyên mục, tác giả), bình luận ngắn và không chuẩn (teencode, viết tắt), dữ liệu sinh ra (vector, chủ đề, sự kiện).

Định dạng lưu trữ: HTML thô dạng JSON Lines nén gzip, phân vùng source/yyyy/mm/dd; dữ liệu đã xử lý dạng Parquet, phân vùng theo ngày, làm bảng external cho Hive và Impala.

## 5. Kiến trúc hệ thống

Hệ thống theo kiến trúc Lambda: dữ liệu đi song song qua batch layer (chính xác, trên toàn bộ lịch sử) và speed layer (độ trễ thấp), hai view được hợp nhất ở Elasticsearch.

![Kiến trúc Lambda](kien-truc-lambda.png)

Đọc từ trên xuống; đường nét đứt bên trái là vòng phản hồi đưa cảnh báo và mô hình mới quay lại hệ thống.

### 5.1. Vai trò từng thành phần

| Tầng | Thành phần | Vai trò trong đề tài |
|---|---|---|
| Thu thập | Crawler (Scrapy, trafilatura) | Poll RSS, crawl trang chuyên mục, sitemap, bình luận |
| Thu thập | Kafka | Hàng đợi trung tâm, topic raw_articles, comments, alerts |
| Thu thập | Flume | Agent Kafka Source → HDFS Sink, ghi dữ liệu thô xuống HDFS |
| Batch layer | HDFS | Master dataset bất biến: HTML thô, Parquet đã xử lý |
| Batch layer | MapReduce | Đếm từ, n-gram, document frequency theo ngày × chuyên mục × báo |
| Batch layer | Spark (batch) | Tiền xử lý, huấn luyện LDA, KMeans, Kleinberg burst |
| Speed layer | Spark Structured Streaming | Xử lý bài mới: tách từ, khử trùng lặp, gán chủ đề, phân cụm sự kiện, burst z-score |
| Serving layer | Elasticsearch | Lưu batch view, realtime view, sự kiện; tìm kiếm toàn văn tiếng Việt |
| Truy vấn | Hive | Bảng external trên Parquet, truy vấn lịch sử bằng SQL |
| Truy vấn | Impala | Truy vấn tương tác nhanh, dùng chung metastore với Hive, nguồn cho Tableau |
| Truy vấn | Spark SQL | Truy vấn và chuẩn bị dữ liệu huấn luyện mô hình |
| Phân tích | Spark MLlib | LDA, KMeans, phân loại chuyên mục, sentiment baseline |
| Phân tích | Matlab | Phân rã mùa vụ, tương quan chủ đề, kiểm định thống kê |
| Phân tích | Radoop | Workflow trực quan so sánh các mô hình phân loại trên Hadoop |
| Trực quan | Kibana, Tableau | Dashboard thời gian thực và lịch sử |
| Phản hồi | Kafka alerts + bot Telegram | Gửi cảnh báo bùng phát; người dùng xác nhận đúng/sai để chỉnh ngưỡng |

### 5.2. Luồng dữ liệu

Crawler lấy bài mới mỗi 2–5 phút và đẩy vào Kafka; dữ liệu lịch sử được đẩy theo lô qua cùng đường.

Flume đọc Kafka và ghi toàn bộ dữ liệu thô xuống HDFS, phân vùng theo báo và ngày.

Nhánh batch: hằng giờ chạy MapReduce và Spark trên HDFS, tạo batch view (thống kê, chủ đề, sự kiện đã chuẩn hóa), ghi vào Elasticsearch và bảng Hive.

Nhánh speed: Spark Streaming đọc Kafka, tạo realtime view, ghi vào Elasticsearch; bùng phát được ghi vào topic alerts.

Truy vấn hợp nhất batch view và realtime view; khi batch view mới hoàn thành, realtime view tương ứng được xóa.

Phân tích, dashboard và cảnh báo quay về hệ thống qua vòng phản hồi: mô hình mới, ngưỡng mới, stopword mới.

## 6. Xử lý và phân tích dữ liệu

Phân tích gồm ba nhóm: thống kê mô tả, phân tích xu hướng, và các mô hình học máy để phát hiện sự kiện.

### 6.1. Tiền xử lý

Trích xuất nội dung từ HTML, chuẩn hóa Unicode và dấu tiếng Việt.

Chuẩn hóa chuyên mục về khoảng 12 nhóm chung (Thời sự, Kinh tế, Thế giới, Giáo dục, Sức khỏe, Pháp luật, Thể thao, Giải trí, Công nghệ, Đời sống, Du lịch, Xe).

Tách từ tiếng Việt (underthesea hoặc VnCoreNLP), loại stopword, trích n-gram.

Khử trùng lặp bằng URL chuẩn hóa và MinHash LSH trên nội dung (ngưỡng Jaccard khoảng 0,8).

Vector hóa bằng TF-IDF; thử nghiệm thêm embedding câu tiếng Việt (PhoBERT hoặc mô hình sentence-embedding đa ngôn ngữ).

### 6.2. Thống kê mô tả (batch)

Số bài theo báo, chuyên mục, giờ trong ngày, ngày trong tuần, tháng.

Độ dài trung bình, tỷ lệ bài có ảnh/video, số bình luận trung bình theo chuyên mục.

Top từ khóa, n-gram theo ngày, tuần, tháng (MapReduce).

Độ phủ chủ đề của từng báo: mỗi báo tập trung vào chủ đề nào.

### 6.3. Phân tích xu hướng

Chuỗi thời gian số bài và tỷ lệ phần trăm theo chủ đề, từ khóa (dùng tỷ lệ để loại ảnh hưởng của tổng số bài thay đổi theo ngày).

Trung bình trượt 7 ngày, phân rã chuỗi thời gian thành xu hướng và mùa vụ (STL) để tìm chủ đề có tính chu kỳ (tuyển sinh, Tết, mùa bão).

Xếp hạng chủ đề tăng nhanh nhất theo tốc độ tăng so với tuần trước.

### 6.4. Topic modeling

LDA trên Spark MLlib cho toàn bộ dữ liệu lịch sử, chọn số chủ đề K (khoảng 30–60) theo độ đo coherence.

Gán nhãn chủ đề bằng các từ khóa nổi bật; mỗi bài nhận phân phối chủ đề và chủ đề chính.

Huấn luyện lại định kỳ (hằng tuần) ở batch layer; speed layer dùng mô hình mới nhất để gán chủ đề cho bài mới.

### 6.5. Phát hiện bùng phát (burst detection)

Với mỗi từ khóa và chủ đề, so sánh tần suất trong cửa sổ hiện tại (1 giờ, 6 giờ) với baseline cùng khung giờ của 14 ngày trước.

Tính z-score = (giá trị hiện tại − trung bình baseline) / độ lệch chuẩn baseline. Đánh dấu bùng phát khi z-score vượt ngưỡng (ví dụ 3) và ít nhất 3 báo cùng đưa tin.

Nâng cao: thuật toán burst của Kleinberg ở batch layer để xác định chính xác thời điểm bắt đầu và kết thúc bùng phát trong lịch sử.

Đánh giá: đối chiếu với danh sách sự kiện lớn đã biết (bão, kỳ thi, sự kiện kinh tế) để tính precision, recall.

### 6.6. Phân cụm sự kiện

Phân cụm trực tuyến (single-pass clustering): mỗi bài mới so độ tương đồng cosine với tâm các cụm trong 48 giờ gần nhất; vượt ngưỡng thì gán vào cụm, không thì tạo cụm mới.

Ở batch layer, chạy lại KMeans hoặc phân cụm theo ngày để gộp các cụm bị tách nhầm.

Mỗi sự kiện có: tên (từ khóa chính), thời điểm bắt đầu, số bài, số báo, báo đưa tin đầu tiên, độ trễ đưa tin giữa các báo, vòng đời sự kiện.

### 6.7. Phân tích cảm xúc (sentiment)

Áp dụng chủ yếu cho bình luận độc giả, vì nội dung bài báo thường trung tính.

Gán nhãn khoảng 3.000 bình luận (tích cực, tiêu cực, trung tính) với sự hỗ trợ của LLM và kiểm tra thủ công; fine-tune PhoBERT; so sánh với baseline Logistic Regression trên TF-IDF bằng Spark MLlib.

Kết quả: sentiment theo chủ đề, theo sự kiện, theo thời gian.

### 6.8. Phân tích bổ sung

Phân loại chuyên mục tự động cho bài không có chuyên mục rõ ràng (Naive Bayes, Logistic Regression).

Tương quan giữa các chủ đề (ví dụ giá vàng và tin chứng khoán) bằng Matlab.

So sánh tốc độ đưa tin và độ phủ chủ đề giữa các báo.

## 7. Dashboard và trực quan hóa

Hệ thống có hai dashboard: Kibana cho giám sát thời gian thực, Tableau cho phân tích lịch sử.

Dashboard thời gian thực (Kibana, đọc từ Elasticsearch):

Top 10 chủ đề và từ khóa đang tăng mạnh nhất trong 1 giờ và 24 giờ, kèm z-score.

Danh sách cảnh báo bùng phát mới nhất.

Thẻ sự kiện: tên sự kiện, thời điểm bắt đầu, số bài, số báo, báo đưa tin đầu tiên, danh sách bài liên quan.

Số bài mới theo phút, theo báo (giám sát pipeline).

Ô tìm kiếm toàn văn trên toàn bộ kho bài viết.

Dashboard lịch sử (Tableau, kết nối Impala/Hive):

Timeline tỷ lệ bài theo chủ đề, có đánh dấu các thời điểm bùng phát.

Heatmap chuyên mục × giờ trong ngày, chuyên mục × báo.

Word cloud theo tuần, tháng.

Sentiment theo chủ đề và theo sự kiện.

Xếp hạng báo theo tốc độ đưa tin và độ phủ chủ đề.

Biểu đồ phân tích thêm bằng Matlab: phân rã mùa vụ của chủ đề, ma trận tương quan giữa các chủ đề.

## 8. Triển khai, kế hoạch và rủi ro

### 8.1. Môi trường triển khai

Cluster 3 node (máy hoặc VM của các thành viên), mỗi node 8–16 GB RAM, tổng dung lượng đĩa khoảng 300 GB; các dịch vụ chạy bằng Docker Compose.

Phân bổ dự kiến: node 1 chạy NameNode, ResourceManager, Kafka, Flume; node 2 chạy DataNode, Spark, Hive, Impala; node 3 chạy DataNode, Elasticsearch, Kibana.

Ngôn ngữ: Python (crawler, PySpark, NLP), Java (job MapReduce), SQL (Hive, Impala, Spark SQL).

### 8.2. Kế hoạch thực hiện

| Giai đoạn | Thời gian | Công việc chính | Kết quả |
|---|---|---|---|
| 1 | Tuần 1–2 | Khảo sát nguồn báo, viết crawler, dựng cluster Hadoop và Kafka | Crawler chạy ổn định, dữ liệu vào HDFS |
| 2 | Tuần 3–4 | Crawl ngược dữ liệu lịch sử, tiền xử lý, job MapReduce, bảng Hive/Impala | Batch view đầu tiên |
| 3 | Tuần 5–6 | Spark Streaming, khử trùng lặp, burst detection, Elasticsearch | Realtime view và cảnh báo |
| 4 | Tuần 7–8 | LDA, phân cụm sự kiện, sentiment, Matlab, Radoop | Mô hình và đánh giá |
| 5 | Tuần 9–10 | Dashboard Kibana, Tableau, feedback loop, kiểm thử, báo cáo | Hệ thống hoàn chỉnh, demo |

### 8.3. Kết quả kỳ vọng

Hệ thống Lambda chạy đầy đủ các thành phần trong sơ đồ môn học.

Kho dữ liệu khoảng 3 triệu bài báo tiếng Việt có gán chủ đề, sự kiện, sentiment.

Phát hiện bùng phát trong vòng 15 phút kể từ khi tin xuất hiện trên ít nhất 3 báo.

Hai dashboard và một bot Telegram gửi cảnh báo sự kiện.

### 8.4. Rủi ro và phương án dự phòng

| Rủi ro | Mức độ | Phương án dự phòng |
|---|---|---|
| Báo chặn crawler hoặc đổi cấu trúc HTML | Cao | Giảm tốc độ, dùng RSS, dùng corpus công khai cho dữ liệu lịch sử |
| Máy không đủ RAM chạy cùng lúc toàn bộ dịch vụ | Cao | Chia dịch vụ ra 3 node, chỉ bật Impala và Radoop khi cần |
| Impala khó cài đặt | Trung bình | Thử sớm từ tuần 2; nếu không được, báo giảng viên và dùng Spark SQL |
| License Matlab, Radoop | Trung bình | Dùng license của trường; kiểm tra license Radoop từ tuần 1 |
| Sentiment kém do thiếu dữ liệu gán nhãn | Trung bình | Gán nhãn thêm, dùng baseline TF-IDF làm phương án tối thiểu |
| Velocity thấp vào ban đêm | Thấp | Chế độ phát lại dữ liệu lịch sử để demo |
