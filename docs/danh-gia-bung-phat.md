# Đánh giá phát hiện bùng phát (batch layer, 18/12/2026)

Đầu vào: kết quả `batch/spark/07_burst.py` trên 42.125 bài (34 ngày có dữ liệu, 23/11–18/12 đủ điều kiện baseline),
878 đợt gộp thành 524 sự kiện. Báo cáo gốc: `batch/reports/burst_latest.json`.

## Cách đánh giá

Đề xuất (mục 8) định đối chiếu với danh sách sự kiện lớn đã biết trong 6 tháng. Dữ liệu hiện có chỉ phủ khoảng 4 tuần
và không có danh sách sự kiện độc lập cho giai đoạn này, nên nhóm đo **precision@k** bằng gán nhãn thủ công:
xếp sự kiện theo z giảm dần, đọc các từ của sự kiện và tiêu đề bài đầu tiên, gán một trong ba nhãn:

- **Đúng**: một sự kiện thời sự cụ thể, nhận ra được (vụ việc, chuyến thăm, thiên tai, kỳ họp, công bố chính sách...);
- **Một phần**: có sự kiện thật nhưng bị gộp với tin không liên quan, hoặc từ bùng phát quá chung;
- **Sai**: không ứng với sự kiện nào (từ chung, nhãn định dạng, tin thường kỳ).

Recall chưa đo được vì thiếu danh sách sự kiện độc lập. Phần thay thế cho tầng speed: E8 đo tỷ lệ đợt của batch mà speed
layer cũng phát hiện.

## Kết quả

| | Đúng | Đúng + một phần |
|---|---|---|
| Precision@10 | **10/10 (100%)** | 10/10 |
| Precision@20 | **19/20 (95%)** | 20/20 |
| Precision@40 | **27/40 (68%)** | 30/40 (75%) |

Trong 27 sự kiện đúng có 4 lần lặp của sự kiện kéo dài nhiều ngày (Triển lãm Quốc phòng 3 đợt, 80 năm Toàn quốc kháng
chiến 2 đợt, kỳ họp HĐND TP.HCM 2 đợt): **23 sự kiện khác nhau** trong top 40.

| # | Bắt đầu | Từ bùng phát | Bài / báo | z | Nhãn | Sự kiện |
|---|---|---|---|---|---|---|
| 1 | 18/12 08:00 | bắt, khởi_tố, hiền, hiếu | 48 / 10 | 13,4 | Đúng | Khởi tố nhóm diễn viên phim giang hồ |
| 2 | 24/11 10:00 | nổ, nguyễn_văn_tuyết, phố, tử_vong | 52 / 5 | 12,9 | Đúng | Nổ bình gas phố Nguyễn Văn Tuyết, Hà Nội |
| 3 | 10/12 07:00 | triển_lãm, quốc_phòng, khai_mạc | 98 / 8 | 9,2 | Đúng | Khai mạc Triển lãm Quốc phòng quốc tế |
| 4 | 02/12 20:00 | belarus, aleksandr, lukashenko | 25 / 5 | 8,9 | Đúng | Tổng thống Belarus thăm Việt Nam |
| 5 | 07/12 17:00 | séc, andrej_babis, czech | 34 / 8 | 8,9 | Đúng | Thủ tướng hội đàm Thủ tướng Séc |
| 6 | 11/12 17:00 | triển_lãm, quốc_phòng, tham_quan | 21 / 8 | 8,7 | Đúng (lặp #3) | Triển lãm Quốc phòng, ngày thứ hai |
| 7 | 18/12 07:00 | ung_thư, hoàng, qua_đời, hậu | 42 / 10 | 8,6 | Đúng | Diễn viên Hậu Hoàng qua đời |
| 8 | 10/12 20:00 | liên_bang, nga, trần_thanh_mẫn | 56 / 8 | 8,6 | Đúng | Chủ tịch Quốc hội thăm Nga |
| 9 | 09/12 10:00 | nhiệm_kỳ, hđnd, kiều_bào, họp | 118 / 8 | 8,5 | Đúng | Kỳ họp cuối năm HĐND các tỉnh (gộp cả tin gặp kiều bào) |
| 10 | 10/12 20:00 | triển_lãm, quốc_phòng | 98 / 8 | 8,4 | Đúng (lặp #3) | Triển lãm Quốc phòng |
| 11 | 07/12 18:00 | án, bị_can, khởi_tố, gas | 47 / 8 | 8,4 | Một phần | Vụ án Shark Thủy, gộp với nhiều tin pháp luật khác |
| 12 | 16/12 20:00 | cháy, đại_nam, tử_vong | 10 / 7 | 8,3 | Đúng | Cháy khu du lịch Đại Nam |
| 13 | 05/12 09:00 | nổ, xô_viết, nghệ_tĩnh, bị_thương | 16 / 6 | 8,3 | Đúng | Nổ gas đường Xô Viết Nghệ Tĩnh, TP.HCM |
| 14 | 18/12 08:00 | kháng_chiến, kỷ_niệm, lăng, viếng | 87 / 10 | 8,0 | Đúng | 80 năm Ngày Toàn quốc kháng chiến |
| 15 | 08/12 09:00 | hđnd, họp, nghị_quyết, khai_mạc | 39 / 8 | 8,0 | Đúng | Kỳ họp HĐND TP.HCM |
| 16 | 15/12 21:00 | thượng_đỉnh, g20 | 54 / 8 | 8,0 | Đúng | Hội nghị thượng đỉnh G20 |
| 17 | 14/12 06:00 | miami, tô_lâm, hoa_kỳ | 74 / 8 | 7,8 | Đúng | Tổng Bí thư thăm Hoa Kỳ |
| 18 | 01/12 15:00 | danh_sách, unesco, mo, mường | 20 / 8 | 7,8 | Đúng | Mo Mường vào danh sách di sản UNESCO |
| 19 | 08/12 17:00 | kiều_bào, nước_ngoài | 35 / 8 | 7,6 | Đúng | Thủ tướng gặp đoàn kiều bào |
| 20 | 17/12 14:00 | thuế, biện_pháp, xuất_cảnh, hoãn | 8 / 6 | 7,2 | Đúng | Đề xuất dừng tạm hoãn xuất cảnh vì nợ thuế |
| 21 | 28/11 22:00 | đà_nẵng, bỏng, nổ | 7 / 6 | 7,0 | Sai | Gộp tin ngập Đà Nẵng với tin cháy nổ |
| 22 | 28/11 19:00 | clmv | 7 / 3 | 6,9 | Đúng | Việt Nam, Lào, Campuchia, Myanmar lập cơ sở sản xuất chung |
| 23 | 09/12 18:00 | tajikistan | 26 / 8 | 6,9 | Đúng | Quan hệ Việt Nam – Tajikistan |
| 24 | 01/12 22:00 | thăm, tổng_bí_thư, nhân_dịp | 66 / 8 | 6,9 | Sai | Từ ngoại giao chung, gộp nhiều tin |
| 25 | 03/12 14:00 | quân | 7 / 4 | 6,9 | Sai | Từ chung |
| 26 | 27/11 19:00 | lào, saleumxay_kommasith | 8 / 4 | 6,8 | Đúng | Thủ tướng hội đàm Thủ tướng Lào |
| 27 | 28/11 20:00 | quảng_ngãi, sạt_lở, ngập, lũ | 62 / 6 | 6,8 | Đúng | Ngập lụt Quảng Ngãi |
| 28 | 30/11 16:00 | tù, thanh, chuyện | 12 / 4 | 6,8 | Một phần | Bỏ án tử hình một số tội, từ bùng phát quá chung |
| 29 | 06/12 22:00 | league, lpbank, hải_phòng | 12 / 5 | 6,7 | Sai | Vòng đấu V-League (tin thường kỳ) |
| 30 | 07/12 09:00 | chở, voi, công_nhân, đồng_nai | 10 / 6 | 6,6 | Sai | Gộp nhiều tin không liên quan |
| 31 | 16/12 17:00 | kháng_chiến, toàn_quốc | 11 / 6 | 6,6 | Đúng (lặp #14) | 80 năm Toàn quốc kháng chiến |
| 32 | 30/11 22:00 | quốc_hội | 7 / 4 | 6,6 | Đúng | Chủ tịch Quốc hội hội kiến Thủ tướng Vanuatu |
| 33 | 26/11 14:00 | dầu | 12 / 4 | 6,6 | Sai | Từ chung |
| 34 | 04/12 10:00 | tin_tức | 7 / 3 | 6,6 | Sai | Nhãn định dạng ("Tin tức giá xe") |
| 35 | 26/11 17:00 | thuế | 7 / 4 | 6,6 | Một phần | Đàm phán thuế với Mỹ, từ quá chung |
| 36 | 08/12 17:00 | quốc_phòng | 32 / 7 | 6,5 | Sai | Phần đuôi của Triển lãm Quốc phòng, gộp tin khác |
| 37 | 10/12 17:00 | âm_nhạc | 13 / 5 | 6,5 | Sai | Từ chung |
| 38 | 02/12 19:00 | khởi_tố, mua_bán | 9 / 6 | 6,5 | Đúng | Khởi tố nhóm dùng kiếm chém người ở Huế |
| 39 | 08/12 09:00 | khóa | 13 / 7 | 6,5 | Đúng (lặp #15) | Kỳ họp HĐND TP.HCM |
| 40 | 12/12 19:00 | huế | 7 / 5 | 6,4 | Sai | Từ chung (địa danh) |

## Nhận xét

1. **Top đầu chính xác.** 10 sự kiện mạnh nhất đều đúng, phần lớn là tin nóng (vụ nổ, vụ cháy, khởi tố, nghệ sĩ qua
   đời) và sự kiện đối ngoại. Từ khóa của chúng là tên riêng (`nguyễn_văn_tuyết`, `lukashenko`, `andrej_babis`,
   `đại_nam`): đúng loại từ mà ngưỡng idf giữ lại.
2. **Kiểu sai rõ ràng:** 6/10 mục sai là sự kiện **chỉ có một từ** bùng phát, và từ đó hơi chung (`quân`, `dầu`,
   `tin_tức`, `âm_nhạc`, `huế`, `quốc_phòng`). Sự kiện thật thường làm **nhiều từ cùng bùng phát**: 24/27 sự kiện đúng
   có ≥ 2 từ. Nếu chỉ giữ các sự kiện có ≥ 2 từ, trong top 40 còn 30 mục, 24 mục đúng (80%). Dashboard dùng tiêu chí này
   để xếp hạng; bảng `bursts` vẫn giữ mọi đợt.
3. **Gộp sự kiện theo bài chung** (≥ 50% số bài) đúng ở phần lớn trường hợp (#1: 20 đợt của 1 vụ khởi tố), nhưng đôi
   khi gộp nhầm các tin cùng chủ đề rộng (#9, #11, #30). Tăng ngưỡng chung bài giảm gộp nhầm nhưng tách một sự kiện
   thành nhiều mảnh; giữ 50%.
4. **Sự kiện định kỳ** (kỳ họp HĐND, ngày kỷ niệm) được tính là đúng: chúng là bùng phát thật về lượng tin, dù có thể
   biết trước.
