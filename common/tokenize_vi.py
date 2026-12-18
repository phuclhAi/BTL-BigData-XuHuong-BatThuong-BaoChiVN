"""Tách từ tiếng Việt cho batch layer (bước 4) và speed layer.

pyvi nối âm tiết của một từ ghép bằng "_" ("đổ_bộ", "Quảng_Ninh"). Sau khi tách:
  chữ thường, dấu thanh kiểu mới ("hoá" -> "hóa"), bỏ dấu câu / số / ký hiệu, bỏ từ dừng (common/stopwords_vi.txt),
  bỏ âm tiết đơn quá ngắn (1 ký tự).
"""

from __future__ import annotations

import os
import re
import unicodedata

from common.text import normalize_tone_style

_HERE = os.path.dirname(os.path.abspath(__file__))
with open(os.path.join(_HERE, "stopwords_vi.txt"), encoding="utf-8") as _f:
    STOPWORDS = frozenset(ln.strip() for ln in _f if ln.strip() and not ln.startswith("#"))

# Từ hợp lệ: chữ cái (kể cả tiếng Việt), chữ số, "_" ; phải có ít nhất một chữ cái
_TOKEN = re.compile(r"^[^\W_](?:[\w]*[^\W_])?$")
_HAS_LETTER = re.compile(r"[^\W\d_]")

# Cùng một thực thể, nhiều cách viết -> một token (pyvi giữ nguyên từ đã nối "_").
# "Hồ Chí Minh" đứng một mình không gộp: có thể là tên người (Chủ tịch Hồ Chí Minh).
_ALIASES = [
    (re.compile(r"\b(?:TP\.?\s?HCM|TPHCM|Tp\.?\s?HCM|(?:Thành phố|TP\.?)\s+Hồ Chí Minh)\b", re.IGNORECASE), " TP_HCM "),
]
_TOKEN_ALIASES = {"hcm": "tp_hcm", "tphcm": "tp_hcm"}

_tok = None


def _tokenizer():
    global _tok
    if _tok is None:
        from pyvi import ViTokenizer  # nạp model CRF một lần mỗi tiến trình
        _tok = ViTokenizer
    return _tok


def clean_tokens(raw: list[str]) -> list[str]:
    out = []
    for t in raw:
        t = t.lower()
        if len(t) < 2 or not _TOKEN.match(t) or not _HAS_LETTER.search(t) or t in STOPWORDS:
            continue
        out.append(_TOKEN_ALIASES.get(t, t))
    return out


def tokenize(text: str | None) -> list[str]:
    if not text:
        return []
    text = normalize_tone_style(unicodedata.normalize("NFC", text))
    for pat, rep in _ALIASES:
        text = pat.sub(rep, text)
    return clean_tokens(_tokenizer().tokenize(text).split())
