"""Ánh xạ chuyên mục của từng báo (category_raw) về 12 nhóm chung (đề xuất bản 2, mục 3.3 / 7.1).

category_raw rất không đồng nhất: mỗi báo một bộ tên, có báo ghi nhiều nhãn cách nhau dấu phẩy
("Tin chung,Đồng bằng sông Cửu Long"), có báo viết HOA ("CHÍNH TRỊ"). Cách làm:

1. Tách nhãn theo dấu phẩy, đưa về chữ thường NFC, dấu thanh kiểu mới ("khoẻ" -> "khỏe").
2. Nhãn nào có trong EXACT thì lấy luôn (xử lý các nhãn dễ nhầm như "Thế giới sao").
3. Duyệt các nhóm theo thứ tự ưu tiên trong RULES; nhóm đầu tiên có từ khóa khớp với một nhãn bất kỳ được chọn.
   Nhóm cụ thể (Thể thao, Pháp luật, Giáo dục...) đứng trước nhóm rộng (Thời sự), nên "Xã hội,Pháp luật"
   thành Pháp luật.
4. Không khớp gì: "Khác". Tỷ lệ "Khác" theo từng báo được in ra ở job làm sạch để bổ sung từ khóa.
"""

from __future__ import annotations

import re
import unicodedata

from common.text import normalize_tone_style

GROUPS = [
    "Thời sự", "Kinh tế", "Thế giới", "Giáo dục", "Sức khỏe", "Pháp luật",
    "Thể thao", "Giải trí", "Công nghệ", "Đời sống", "Du lịch", "Xe",
]
OTHER = "Khác"

# Nhãn dễ nhầm, xét trước các quy tắc từ khóa
EXACT = {
    "thế giới sao": "Giải trí",
    "tốc độ": "Thể thao",
    "các môn khác": "Thể thao",
    "ai": "Công nghệ",
    "vtc tech": "Công nghệ",
    "tâm sự": "Đời sống",
    "vne-go": "Thể thao",           # chuyên mục chạy bộ của VnExpress
    "tuổi trẻ cuộc sống": "Đời sống",
}

# Thứ tự = độ ưu tiên. Mỗi mẫu là regex, so trên từng nhãn đã chuẩn hóa.
RULES: list[tuple[str, list[str]]] = [
    ("Thể thao", [r"thể thao", r"bóng đá", r"bóng chuyền", r"quần vợt", r"tennis", r"golf", r"võ thuật",
                  r"premier league", r"la liga", r"serie a", r"bundesliga", r"quả bóng vàng", r"lịch thi đấu"]),
    ("Pháp luật", [r"pháp luật", r"an ninh", r"bản tin 113", r"vụ án", r"pháp đình", r"hình sự"]),
    ("Giáo dục", [r"giáo dục", r"học đường", r"tuyển sinh", r"nhà trường", r"du học", r"đào tạo"]),
    ("Sức khỏe", [r"sức khỏe", r"y tế", r"sống khỏe", r"bệnh", r"biết để khỏe", r"an toàn thực phẩm",
                  r"khỏe đẹp", r"dinh dưỡng"]),
    ("Công nghệ", [r"công nghệ", r"khoa học", r"nhịp sống số", r"chuyển đổi số", r"\bai\b", r"\btech\b"]),
    ("Xe", [r"^xe\b", r"\bxe\b", r"ô ?tô", r"ôtô", r"xe máy"]),
    ("Du lịch", [r"du lịch", r"điểm đến", r"vivu", r"đi đâu chơi"]),
    ("Thế giới", [r"thế giới", r"quốc tế", r"châu âu", r"châu á", r"châu mỹ", r"châu phi", r"trung đông",
                  r"asean", r"bốn phương", r"người việt bốn phương"]),
    ("Kinh tế", [r"kinh tế", r"kinh doanh", r"tài chính", r"chứng khoán", r"thị trường", r"doanh nghiệp",
                 r"doanh nhân", r"đầu tư", r"ngân hàng", r"bất động sản", r"địa ốc", r"nhà đất", r"dự án",
                 r"giá vàng", r"^giá ", r"tiêu dùng", r"hàng hóa", r"net zero", r"kinh tế xanh", r"thương hiệu"]),
    ("Giải trí", [r"giải trí", r"văn hóa", r"phim", r"nhạc", r"hậu trường", r"nghệ sĩ", r"hoa hậu",
                  r"điện ảnh", r"nghệ thuật", r"truyền hình", r"di sản", r"truyền thông", r"mỹ thuật",
                  r"sân khấu", r"văn hiến"]),
    ("Đời sống", [r"đời sống", r"gia đình", r"giới trẻ", r"nhịp sống", r"bạn đọc", r"cộng đồng", r"dân sinh",
                  r"xổ số", r"ẩm thực", r"thời tiết", r"làm đẹp", r"thời trang", r"sống đẹp", r"sống xanh",
                  r"an sinh", r"cần biết", r"môi trường", r"lao động", r"công đoàn", r"người sống quanh ta",
                  r"tấm lòng vàng", r"hơi thở cuộc sống", r"phụ nữ", r"nhân ái", r"kỹ năng",
                  r"tư vấn", r"hỏi - đáp"]),
    ("Thời sự", [r"thời sự", r"chính trị", r"xã hội", r"đối ngoại", r"quốc phòng", r"quân sự",
                 r"xây dựng đảng", r"quốc hội", r"tin tức", r"tin chung", r"tin nóng", r"giao thông", r"đô thị",
                 r"nhân sự", r"chính sách", r"sự kiện", r"bình luận", r"dân tộc", r"tôn giáo", r"tin chính thức",
                 # chuyên đề chính trị - xã hội (Nhân Dân, SGGP)
                 r"đổi mới", r"kháng chiến", r"sức sống cơ sở", r"xã phường", r"luận bàn",
                 r"tổng bí thư", r"người lính", r"tuần việt nam", r"^miền (bắc|trung|nam)$", r"đồng bằng sông cửu long"]),
]
_COMPILED = [(g, [re.compile(p) for p in pats]) for g, pats in RULES]


def _labels(category_raw: str | None) -> list[str]:
    if not category_raw:
        return []
    s = normalize_tone_style(unicodedata.normalize("NFC", category_raw)).lower()
    return [x.strip() for x in s.split(",") if x.strip()]


def map_category(category_raw: str | None) -> str:
    labels = _labels(category_raw)
    if not labels:
        return OTHER
    for lb in labels:
        if lb in EXACT:
            return EXACT[lb]
    for group, pats in _COMPILED:
        for lb in labels:
            if any(p.search(lb) for p in pats):
                return group
    return OTHER
