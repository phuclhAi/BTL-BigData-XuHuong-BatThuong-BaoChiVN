import unicodedata

import pytest

from common.categories import GROUPS, OTHER, map_category
from common.text import normalize_text, normalize_tone_style


@pytest.mark.parametrize("raw, expected", [
    # nhãn đơn của từng báo (lấy từ dữ liệu thật 17/12/2026)
    ("Thời sự", "Thời sự"),
    ("CHÍNH TRỊ", "Thời sự"),                          # VOV viết HOA
    ("Thời sự quốc tế", "Thế giới"),                   # VTC News
    ("Bóng đá Việt Nam", "Thể thao"),
    ("Học đường", "Giáo dục"),
    ("Bệnh và thuốc", "Sức khỏe"),
    ("Xổ số miền Nam", "Đời sống"),
    ("Tin giá vàng", "Kinh tế"),
    ("Ô tô - Xe máy", "Xe"),
    ("Tâm sự", "Đời sống"),
    ("Thế giới sao", "Giải trí"),                      # không phải Thế giới
    ("Nhịp sống số", "Công nghệ"),                     # không phải Đời sống
    # nhiều nhãn: nhóm cụ thể thắng nhóm rộng
    ("Xã hội,Pháp luật", "Pháp luật"),
    ("Xã hội,Giáo dục", "Giáo dục"),
    ("Tin chung,Đồng bằng sông Cửu Long", "Thời sự"),
    ("Bóng đá quốc tế,Thể thao,La Liga", "Thể thao"),   # "quốc tế" không kéo sang Thế giới
    ("Kinh doanh,Kinh tế", "Kinh tế"),
    ("Hàng không - Du lịch", "Du lịch"),
    ("Hậu trường sao,Giải trí", "Giải trí"),
    ("Tốc độ,Thể thao", "Thể thao"),
    ("Vững tin một con đường,40 năm đổi mới", "Thời sự"),
    ("Chuyển động xã phường,Sức sống cơ sở", "Thời sự"),
    ("Sức khoẻ", "Sức khỏe"),                          # kiểu bỏ dấu cũ (VTC News)
    ("Mỹ thuật - Sân khấu", "Giải trí"),
    ("Sông nước miệt vườn,Đồng bằng sông Cửu Long", "Thời sự"),
    # trống / lạ
    ("", OTHER),
    (None, OTHER),
    ("Nội dung chuyên đề", OTHER),
])
def test_map_category(raw, expected):
    assert map_category(raw) == expected


def test_groups_are_twelve():
    assert len(GROUPS) == 12


def test_map_category_handles_decomposed_unicode():
    decomposed = unicodedata.normalize("NFD", "Pháp luật")
    assert map_category(decomposed) == "Pháp luật"


def test_normalize_text():
    nfd = unicodedata.normalize("NFD", "Hà  Nội mưa")
    assert normalize_text(nfd) == "Hà Nội mưa"
    assert normalize_text(nfd) == unicodedata.normalize("NFC", "Hà Nội mưa")
    assert normalize_text(None) is None


@pytest.mark.parametrize("old, new", [
    ("Sức khoẻ", "Sức khỏe"), ("văn hoá", "văn hóa"), ("Thuỷ lợi", "Thủy lợi"), ("HOÀ BÌNH", "HÒA BÌNH"),
    ("quý", "quý"), ("hoàng", "hoàng"), ("toán", "toán"), ("khỏe", "khỏe"),
])
def test_normalize_tone_style(old, new):
    assert normalize_tone_style(old) == new


def test_tokenize_vi():
    from common.tokenize_vi import tokenize
    toks = tokenize("Bão số 3 đổ bộ vào Quảng Ninh, Hải Phòng. Thủ tướng cho biết sẽ khắc phục; tăng 1,5%.")
    assert "đổ_bộ" in toks and "quảng_ninh" in toks and "khắc_phục" in toks     # từ ghép
    assert not {"vào", "cho", "biết", "sẽ", ",", ";", "3", "1,5"} & set(toks)     # từ dừng, dấu câu, số
    assert tokenize("Văn hoá") == tokenize("Văn hóa")                              # kiểu bỏ dấu
    assert tokenize(None) == [] and tokenize("") == []
