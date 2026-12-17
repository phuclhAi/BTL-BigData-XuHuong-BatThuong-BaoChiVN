# Dashboard

Superset (hoặc Tableau) kết nối Presto qua JDBC. Gồm 3 nhóm biểu đồ:

- Thời gian thực: top từ khóa tăng mạnh 1 giờ / 24 giờ kèm z-score, bùng phát mới nhất, số bài mới theo phút và theo báo.
- Lịch sử: timeline từ khóa / chuyên mục có đánh dấu bùng phát, heatmap chuyên mục × giờ và chuyên mục × báo.
- Dữ liệu đầu vào: khối lượng, độ trễ đăng → thu thập, tỷ lệ thiếu dữ liệu theo báo.
