"""Chuẩn hóa văn bản tiếng Việt dùng chung cho các job."""

from __future__ import annotations

import re
import unicodedata

_WS = re.compile(r"\s+")


def normalize_text(s: str | None) -> str | None:
    """Unicode NFC (gộp dấu tổ hợp "a" + "̀" thành "à") và gộp khoảng trắng.

    Cùng một chữ có thể được báo lưu ở dạng dựng sẵn hoặc tổ hợp; không chuẩn hóa thì "Hà Nội" ở hai báo
    là hai chuỗi khác nhau khi đếm từ khóa hay so trùng lặp.
    """
    if s is None:
        return None
    s = unicodedata.normalize("NFC", s).replace(" ", " ")
    return _WS.sub(" ", s).strip()


# Kiểu bỏ dấu cũ ("hoá", "khoẻ", "thuỷ") -> kiểu mới ("hóa", "khỏe", "thủy"): dấu thanh đặt trên nguyên âm chính
# khi vần oa/oe/uy không có phụ âm cuối. "quý" là chuẩn ở cả hai kiểu nên bỏ qua "qu".
_TONES = {"̀": "grave", "́": "acute", "̉": "hook", "̃": "tilde", "̣": "dot"}
_OLD_STYLE = re.compile(r"(?<![qQ])([oO])([àáảãạÀÁẢÃẠèéẻẽẹÈÉẺẼẸ])(?!\w)|(?<![qQ])([uU])([ỳýỷỹỵỲÝỶỸỴ])(?!\w)")


def _move_tone(m: re.Match) -> str:
    first, second = (m.group(1), m.group(2)) if m.group(1) else (m.group(3), m.group(4))
    base = unicodedata.normalize("NFD", second)
    tone = base[1:]
    return unicodedata.normalize("NFC", first + tone) + base[0]


def normalize_tone_style(s: str | None) -> str | None:
    """Đưa dấu thanh về kiểu mới để "Sức khoẻ" và "Sức khỏe" là cùng một chuỗi."""
    if s is None:
        return None
    return _OLD_STYLE.sub(_move_tone, unicodedata.normalize("NFC", s))
