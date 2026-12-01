"""Logic đối chiếu thuần (không I/O) — dễ test.

Key đối chiếu: Xí nghiệp (xn_quydoi) – Tổ (to_quy_doi) – Ngày SX – Mã hàng.
- Bravo8: cm_daily có thể nhiều dòng cùng key (tách lô) → SUM. 1 tổ/ngày có 2 mã hàng → 2 dòng.
- Chuyền treo: mỗi MONo đã được gán mã hàng + tổ (tPlanMaster). Nhiều MONo cùng mã/tổ/ngày → SUM.
- Tổ: LineNo chuyền treo (số) được dò trong cột "to" gốc của Bravo8 (vd "4/2,7/2" chứa 4 và 7)
  để ra to_quy_doi ("U2 - L7"). Không thấy → mặc định "<XN> - L<n>".
"""
from __future__ import annotations

import re
from collections import Counter, defaultdict
from datetime import date
from typing import Iterable

_TO_TOKEN_RE = re.compile(r"(\d+[A-Za-z]?)\s*/")
# Mã hàng của đơn hàng thường là 6 chữ số: "PL-26-360326-SS27" / "TMBDES-351265" -> 360326 / 351265
_STYLE_CODE_RE = re.compile(r"(?<!\d)(\d{6})(?!\d)")


def parse_unit_map(raw: str) -> dict[str, str]:
    """'XN1-V1:U1,XN2:U2' -> {'XN1-V1': 'U1', 'XN2': 'U2'} (key viết hoa)."""
    out: dict[str, str] = {}
    for part in (raw or "").split(","):
        if ":" not in part:
            continue
        k, v = part.split(":", 1)
        if k.strip() and v.strip():
            out[k.strip().upper()] = v.strip()
    return out


def visible_units(user: dict | None, unit_map: dict[str, str], full_access_units: str) -> set[str] | None:
    """Phạm vi XN (xn_quydoi) tài khoản được xem trong đối chiếu sản lượng.

    None = mọi XN (admin hoặc đơn vị trong full_access_units). Tài khoản thuộc 1 XN có chuyền treo
    (don_vi là key của unit_map, vd "XN2") chỉ thấy XN đó. Đơn vị khác -> tập rỗng (không được xem).
    """
    if not user:
        return set()
    if str(user.get("role") or "").strip().lower() == "admin":
        return None
    don_vi = str(user.get("don_vi") or "").strip().upper()
    if not don_vi:
        return set()
    full = {u.strip().upper() for u in (full_access_units or "").split(",") if u.strip()}
    if don_vi in full:
        return None
    return {unit_map[don_vi]} if don_vi in unit_map else set()


def normalize_style(value: str | None) -> str:
    """'#352847 ' -> '352847'; bỏ '#', khoảng trắng, đưa về chữ hoa."""
    s = (value or "").strip().upper().lstrip("#").strip()
    return re.sub(r"\s+", "", s)


def extract_style_code(*values: str | None) -> str | None:
    """Lấy mã hàng 6 chữ số từ giá trị đầu tiên chứa đúng 1 mã như vậy; không có -> None."""
    for value in values:
        codes = set(_STYLE_CODE_RE.findall(normalize_style(value)))
        if len(codes) == 1:
            return codes.pop()
    return None


def parse_to_tokens(to_raw: str | None) -> set[str]:
    """'4/2,7/2' -> {'4','7'}; '1A/V2,1B/V2' -> {'1A','1B'}; '4/2+7/2' -> {'4','7'}."""
    return {t.upper() for t in _TO_TOKEN_RE.findall(to_raw or "")}


def _default_to(xn: str, line_no: int | None) -> str | None:
    return f"{xn} - L{line_no}" if line_no is not None else None


def build_line_resolver(b8_rows: Iterable[dict]):
    """Trả về hàm (xn, ngay, line_no) -> to_quy_doi dựa trên dữ liệu Bravo8 cùng khoảng."""
    by_day: dict[tuple[str, date, str], Counter] = defaultdict(Counter)
    by_range: dict[tuple[str, str], Counter] = defaultdict(Counter)
    for r in b8_rows:
        xn, to_qd = r.get("xn_quydoi"), r.get("to_quy_doi")
        if not xn or not to_qd:
            continue
        for tok in parse_to_tokens(r.get("to")):
            by_day[(xn, r["ngay"], tok)][to_qd] += 1
            by_range[(xn, tok)][to_qd] += 1

    def resolve(xn: str, ngay: date, line_no: int | None) -> str | None:
        if line_no is None:
            return None
        tok = str(line_no).upper()
        hit = by_day.get((xn, ngay, tok)) or by_range.get((xn, tok))
        if hit:
            return hit.most_common(1)[0][0]
        return _default_to(xn, line_no)

    return resolve


def build_compare(
    hl_rows: list[dict],
    b8_rows: list[dict],
    unit_map: dict[str, str],
    team_hint_rows: list[dict] | None = None,
) -> list[dict]:
    """Gộp 2 nguồn theo key, chỉ giữ các tổ có chuyền treo.

    hl_rows: {don_vi, mono, style_no, line_no, ngay_sx, qty}
    b8_rows: {xn_quydoi, to, to_quy_doi, ngay, ma_hang, ma_hang_rut_gon, san_luong}
    team_hint_rows: dòng chuyền treo (cùng dạng hl_rows) của thời gian gần đây, dùng để biết
        tổ nào chạy chuyền treo — nhờ vậy XN ngừng đẩy dữ liệu vẫn hiện "thiếu chuyền treo".
    """
    resolve = build_line_resolver(b8_rows)

    # 1. Gán XN / tổ cho dòng chuyền treo + tập tổ chạy chuyền treo
    hl_resolved: list[tuple[dict, str, str, str]] = []
    hl_teams: set[tuple[str, str]] = set()
    for r in hl_rows:
        don_vi = (r.get("don_vi") or "").upper()
        xn = unit_map.get(don_vi, don_vi)
        to_qd = resolve(xn, r["ngay_sx"], r.get("line_no")) or f"{xn} - ?"
        hl_resolved.append((r, don_vi, xn, to_qd))
        hl_teams.add((xn, to_qd))
    for r in team_hint_rows or []:
        don_vi = (r.get("don_vi") or "").upper()
        xn = unit_map.get(don_vi, don_vi)
        to_qd = resolve(xn, r["ngay_sx"], r.get("line_no"))
        if to_qd:
            hl_teams.add((xn, to_qd))

    # 2. Bravo8: SUM theo key, chỉ các tổ chạy chuyền treo
    b8: dict[tuple, dict] = {}
    b8_styles: dict[tuple, set[str]] = defaultdict(set)
    for r in b8_rows:
        xn, to_qd = r.get("xn_quydoi"), r.get("to_quy_doi")
        if (xn, to_qd) not in hl_teams:
            continue  # tổ không chạy chuyền treo
        style_key = (extract_style_code(r.get("ma_hang_rut_gon"), r.get("ma_hang"))
                     or normalize_style(r.get("ma_hang_rut_gon") or r.get("ma_hang")))
        key = (xn, to_qd, r["ngay"], style_key)
        item = b8.setdefault(key, {"qty": 0.0, "ma_hang": r.get("ma_hang") or "", "style": r.get("ma_hang_rut_gon") or ""})
        item["qty"] += float(r.get("san_luong") or 0)
        b8_styles[(xn, to_qd, r["ngay"])].add(style_key)

    # 3. Chuyền treo: SUM theo key. Mã hàng = mã 6 số trong StyleNo (MONo chỉ dùng khi StyleNo
    #    không có mã); còn lại khớp về mã Bravo8 cùng tổ/ngày nếu chứa đúng 1 mã đó
    hl: dict[tuple, dict] = {}
    for r, don_vi, xn, to_qd in hl_resolved:
        raw_style = r.get("style_no") or ""
        base_key = extract_style_code(raw_style, r.get("mono")) or normalize_style(raw_style)
        style_key = _match_style(base_key, normalize_style(r.get("mono")),
                                 b8_styles.get((xn, to_qd, r["ngay_sx"]), set()))
        key = (xn, to_qd, r["ngay_sx"], style_key)
        item = hl.setdefault(key, {"qty": 0, "monos": [], "don_vi": don_vi, "style": style_key, "plan_styles": set()})
        item["qty"] += int(r.get("qty") or 0)
        mono = (r.get("mono") or "").strip()
        if mono and mono not in item["monos"]:
            item["monos"].append(mono)
        if normalize_style(raw_style) != style_key:
            item["plan_styles"].add(raw_style)

    rows = []
    for key in set(hl) | set(b8):
        xn, to_qd, ngay, style_key = key
        h, b = hl.get(key), b8.get(key)
        hl_qty = h["qty"] if h else None
        b8_qty = round(b["qty"]) if b else None
        diff = (hl_qty or 0) - (b8_qty or 0) if (h and b) else None
        rows.append({
            "ngay": ngay.isoformat(),
            "xi_nghiep": xn,
            "to": to_qd,
            "ma_hang": (b["style"] if b else None) or (h["style"] if h else style_key),
            "ma_hang_b8": b["ma_hang"] if b else None,
            # StyleNo trong kế hoạch chuyền treo khác mã Bravo8 nhưng đã tự khớp -> nên sửa kế hoạch
            "style_ke_hoach": sorted(h["plan_styles"]) if h else [],
            "monos": h["monos"] if h else [],
            "don_vi": h["don_vi"] if h else None,
            "hl_qty": hl_qty,
            "b8_qty": b8_qty,
            "diff": diff,
            "diff_pct": round(diff / b8_qty * 100, 1) if diff is not None and b8_qty else None,
            "peer_styles": [],
        })

    # 4. Cùng tổ/ngày mà mỗi bên một mã (vd treo 360263, Bravo8 360326) -> "khác mã hàng"
    by_team_day: dict[tuple, list[dict]] = defaultdict(list)
    for row in rows:
        by_team_day[(row["xi_nghiep"], row["to"], row["ngay"])].append(row)
    for group in by_team_day.values():
        only_hl = [x for x in group if x["b8_qty"] is None]
        only_b8 = [x for x in group if x["hl_qty"] is None]
        if only_hl and only_b8:
            for x in only_hl:
                x["peer_styles"] = [y["ma_hang"] for y in only_b8]
            for y in only_b8:
                y["peer_styles"] = [x["ma_hang"] for x in only_hl]

    rows.sort(key=lambda r: (r["ngay"], r["xi_nghiep"], _to_sort_key(r["to"]), r["ma_hang"] or ""))
    return rows


def _match_style(style_key: str, mono_key: str, b8_keys: set[str]) -> str:
    """Khớp mã chuyền treo với mã Bravo8 cùng tổ/ngày.

    Trùng khớp → giữ. Không trùng: nếu StyleNo (hoặc MONo) chứa đúng 1 mã Bravo8 (>= 5 ký tự)
    → dùng mã đó. Còn lại giữ nguyên để hiện là chênh lệch.
    """
    if style_key in b8_keys or not b8_keys:
        return style_key
    for source in (style_key, mono_key):
        hits = [k for k in b8_keys if len(k) >= 5 and k in source]
        if len(hits) == 1:
            return hits[0]
    return style_key


def _to_sort_key(to_qd: str) -> tuple:
    m = re.search(r"L(\d+)", to_qd or "")
    return (int(m.group(1)) if m else 999, to_qd or "")
