"""Đối chiếu luỹ kế theo kế hoạch sản xuất (thuần, không I/O — dễ test).

- Chuyền treo: 1 kế hoạch = 1 MONo mẹ (bản sao "… - bản sao 1" gộp về MONo mẹ).
- Bravo8: kế hoạch không có tên; nhận diện bằng ngày rải chuyền (ngay_rc) của
  (XN, tổ quy đổi, mã hàng).
- Ghép tương đối trong cùng XN + tổ + mã hàng: có chung ngày sản xuất thì ghép
  (trùng đúng 1 ngày giữa 2 kế hoạch dài = ngày đổi mã, không ghép); không có ngày
  chung nào thì ghép theo ngày bắt đầu gần nhất (<= NEAR_START_DAYS).
- Luỹ kế = tổng từ ngày đầu của kế hoạch tới date_to (dữ liệu đầu vào đã cắt tới date_to).
"""
from __future__ import annotations

import re
from collections import defaultdict
from datetime import date

from app.output_compare.service import (
    _to_sort_key,
    build_line_resolver,
    extract_style_code,
    normalize_style,
)

NEAR_START_DAYS = 7
_COPY_SUFFIX_RE = re.compile(r"\s*-\s*b[aả]n\s*sao(\s*\d+)?\s*$", re.IGNORECASE)


def parent_mono(mono: str | None) -> str:
    """'#360326 - bản sao 1' -> '#360326'; giữ nguyên MONo thường."""
    return _COPY_SUFFIX_RE.sub("", (mono or "").strip()).strip()


def style_key(*values: str | None) -> str:
    """Mã hàng 6 số nếu có, không thì chuỗi chuẩn hoá của giá trị đầu tiên khác rỗng."""
    code = extract_style_code(*values)
    if code:
        return code
    for v in values:
        if normalize_style(v):
            return normalize_style(v)
    return ""


class _Plan:
    __slots__ = ("source", "name", "qty", "days", "lines", "monos", "ngay_rc")

    def __init__(self, source: str, name: str):
        self.source = source            # "hl" | "b8"
        self.name = name                # MONo mẹ | ngày rải chuyền (iso) | ""
        self.qty = 0
        self.days: dict[date, int] = defaultdict(int)
        self.lines: set[int] = set()
        self.monos: set[str] = set()
        self.ngay_rc: date | None = None

    @property
    def active_days(self) -> list[date]:
        days = sorted(d for d, q in self.days.items() if q)
        return days or sorted(self.days)

    @property
    def first(self) -> date:
        return self.active_days[0]

    @property
    def last(self) -> date:
        return self.active_days[-1]


def _linked(h: _Plan, b: _Plan) -> bool:
    """Có chung ngày sản xuất; trùng đúng 1 ngày giữa 2 kế hoạch dài là ngày đổi mã."""
    common = set(h.active_days) & set(b.active_days)
    if not common:
        return False
    if len(common) == 1 and len(h.active_days) > 3 and len(b.active_days) > 3:
        return False
    return True


def build_plan_cumulative(
    hl_rows: list[dict],
    b8_rows: list[dict],
    unit_map: dict[str, str],
    date_from: date,
    date_to: date,
    hl_data_start: dict[str, date] | None = None,
    team_hint_rows: list[dict] | None = None,
) -> list[dict]:
    """Gộp kế hoạch 2 nguồn và tính luỹ kế tới date_to.

    hl_rows: {don_vi, mono, style_no, line_no, ngay_sx, qty} — mọi ngày của các MONo cần xét (<= date_to)
    b8_rows: {xn_quydoi, to, to_quy_doi, ngay, ma_hang, ma_hang_rut_gon, ngay_rc, san_luong} (<= date_to)
    hl_data_start: XN (U2…) -> ngày sớm nhất có dữ liệu chuyền treo; kế hoạch bắt đầu trước
        ngày này thì luỹ kế chuyền treo bị thiếu đầu kỳ (treo_thieu_dau_ky); khi đó
        luy_ke_b8_cung_ky / chenh_cung_ky chỉ tính Bravo8 từ ngày đó.
    Chỉ trả về nhóm có sản xuất trong [date_from, date_to] và thuộc tổ có chạy chuyền treo.
    """
    resolve = build_line_resolver(b8_rows)
    hl_data_start = hl_data_start or {}

    # 1. Kế hoạch chuyền treo: (xn, tổ, mã, MONo mẹ)
    hl_plans: dict[tuple, _Plan] = {}
    hl_teams: set[tuple[str, str]] = set()
    for r in hl_rows:
        don_vi = (r.get("don_vi") or "").upper()
        xn = unit_map.get(don_vi, don_vi)
        to_qd = resolve(xn, r["ngay_sx"], r.get("line_no")) or f"{xn} - ?"
        style = style_key(r.get("style_no"), r.get("mono"))
        mono = parent_mono(r.get("mono"))
        p = hl_plans.setdefault((xn, to_qd, style, mono), _Plan("hl", mono))
        q = int(r.get("qty") or 0)
        p.qty += q
        p.days[r["ngay_sx"]] += q
        if r.get("line_no") is not None:
            p.lines.add(int(r["line_no"]))
        if r.get("mono"):
            p.monos.add(str(r["mono"]).strip())
        hl_teams.add((xn, to_qd))
    for r in team_hint_rows or []:
        don_vi = (r.get("don_vi") or "").upper()
        xn = unit_map.get(don_vi, don_vi)
        to_qd = resolve(xn, r["ngay_sx"], r.get("line_no"))
        if to_qd:
            hl_teams.add((xn, to_qd))

    # 2. Kế hoạch Bravo8: (xn, tổ, mã, ngày rải chuyền) — chỉ tổ có chạy chuyền treo
    b8_plans: dict[tuple, _Plan] = {}
    for r in b8_rows:
        xn, to_qd = r.get("xn_quydoi"), r.get("to_quy_doi")
        if (xn, to_qd) not in hl_teams:
            continue
        style = style_key(r.get("ma_hang_rut_gon"), r.get("ma_hang"))
        rc = r.get("ngay_rc")
        rc = rc.date() if hasattr(rc, "date") and callable(rc.date) else rc
        p = b8_plans.setdefault((xn, to_qd, style, rc), _Plan("b8", rc.isoformat() if rc else ""))
        p.ngay_rc = rc
        q = round(float(r.get("san_luong") or 0))
        p.qty += q
        p.days[r["ngay"]] += q

    # 3. Ghép trong từng (xn, tổ, mã) bằng union-find
    by_group: dict[tuple, dict[str, list[_Plan]]] = defaultdict(lambda: {"hl": [], "b8": []})
    for (xn, to_qd, style, _), p in hl_plans.items():
        by_group[(xn, to_qd, style)]["hl"].append(p)
    for (xn, to_qd, style, _), p in b8_plans.items():
        by_group[(xn, to_qd, style)]["b8"].append(p)

    out: list[dict] = []
    for (xn, to_qd, style), sides in by_group.items():
        plans = sides["hl"] + sides["b8"]
        parent = list(range(len(plans)))

        def find(i: int) -> int:
            while parent[i] != i:
                parent[i] = parent[parent[i]]
                i = parent[i]
            return i

        def union(i: int, j: int) -> None:
            parent[find(i)] = find(j)

        n_hl = len(sides["hl"])
        hl_idx, b8_idx = range(n_hl), range(n_hl, len(plans))
        near_pairs: set[frozenset] = set()
        matched: set[int] = set()
        for i in hl_idx:
            for j in b8_idx:
                if _linked(plans[i], plans[j]):
                    union(i, j)
                    matched.update((i, j))
        # Chưa ghép được: ngày bắt đầu gần nhau (lệch khai báo vài ngày)
        for i in hl_idx:
            if i in matched:
                continue
            # Bỏ qua cặp có ngày chung (đã bị loại vì là ngày đổi mã)
            gaps = [(abs((plans[i].first - plans[j].first).days), j) for j in b8_idx
                    if j not in matched and not set(plans[i].active_days) & set(plans[j].active_days)]
            gap, j = min(gaps, default=(None, None))
            if gap is not None and gap <= NEAR_START_DAYS:
                union(i, j)
                matched.update((i, j))
                near_pairs.add(frozenset((i, j)))

        groups: dict[int, list[int]] = defaultdict(list)
        for k in range(len(plans)):
            groups[find(k)].append(k)
        for members in groups.values():
            hs = [plans[k] for k in members if k < n_hl]
            bs = [plans[k] for k in members if k >= n_hl]
            all_days = sorted({d for p in hs + bs for d in p.active_days})
            if not any(date_from <= d <= date_to for d in all_days):
                continue
            hl_qty = sum(p.qty for p in hs) if hs else None
            b8_qty = sum(p.qty for p in bs) if bs else None
            diff = hl_qty - b8_qty if hs and bs else None
            match = ("both_near" if any(frozenset((a, b)) in near_pairs for a in members for b in members)
                     else "both") if hs and bs else ("only_hl" if hs else "only_b8")
            start_hl = min(p.first for p in hs) if hs else None
            start_b8 = min(p.first for p in bs) if bs else None
            data_start = hl_data_start.get(xn)
            plan_start = min(x for x in (start_hl, start_b8) if x)
            # Cùng kỳ: chỉ cộng Bravo8 từ ngày chuyền treo có dữ liệu -> so sánh được khi thiếu đầu kỳ
            truncated = bool(data_start and plan_start < data_start)
            b8_same = (sum(q for p in bs for d, q in p.days.items() if d >= data_start)
                       if bs and truncated else b8_qty)
            diff_same = hl_qty - b8_same if hs and bs else None
            out.append({
                "xi_nghiep": xn,
                "to": to_qd,
                "ma_hang": style,
                "ke_hoach_treo": sorted(p.name for p in hs),
                "monos": sorted({m for p in hs for m in p.monos}),
                "lines": sorted({ln for p in hs for ln in p.lines}),
                "ke_hoach_b8": [{"ngay_rc": p.name or None, "bat_dau": p.first.isoformat(),
                                 "ket_thuc": p.last.isoformat(), "luy_ke": p.qty}
                                for p in sorted(bs, key=lambda p: p.first)],
                "bat_dau_treo": start_hl.isoformat() if start_hl else None,
                "ket_thuc_treo": max(p.last for p in hs).isoformat() if hs else None,
                "bat_dau_b8": start_b8.isoformat() if start_b8 else None,
                "ket_thuc_b8": max(p.last for p in bs).isoformat() if bs else None,
                "so_ngay": len(all_days),
                "luy_ke_treo": hl_qty,
                "luy_ke_b8": b8_qty,
                "chenh": diff,
                "chenh_pct": round(diff / b8_qty * 100, 1) if diff is not None and b8_qty else None,
                "ghep": match,
                # Kế hoạch bắt đầu trước khi có dữ liệu chuyền treo -> luỹ kế treo thiếu đầu kỳ
                "treo_thieu_dau_ky": truncated,
                "tinh_tu": data_start.isoformat() if truncated else None,
                "luy_ke_b8_cung_ky": b8_same,
                "chenh_cung_ky": diff_same,
                "dang_chay": all_days[-1] >= date_to,
            })

    out.sort(key=lambda r: (r["xi_nghiep"], _to_sort_key(r["to"]),
                            r["bat_dau_b8"] or r["bat_dau_treo"] or "", r["ma_hang"]))
    return out
