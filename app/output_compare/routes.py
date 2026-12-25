from __future__ import annotations

import hmac
from datetime import date, datetime, timedelta
from urllib.parse import quote

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from sqlalchemy import delete, func, text
from sqlmodel import Session, select

from app.db import avg_salary_engine, get_session
from app.output_compare.export import build_export_workbook
from app.output_compare.models import HangingOutputDaily
from app.output_compare.plans import build_plan_cumulative
from app.output_compare.schemas import ExportRequest
from app.output_compare.service import build_compare, parse_to_tokens, parse_unit_map, visible_units
from app.settings import settings

router = APIRouter(tags=["Output compare"])

PUSH_PATH = "/api/hanging-output/push"
CM_PATH = "/api/hanging-output/cm-daily"   # app chuyền treo đọc doanh thu CM (TV tổng)
MAX_PUSH_DAYS = 62
MAX_VIEW_DAYS = 92
TEAM_HINT_DAYS = 60  # tổ có dữ liệu chuyền treo trong N ngày trước -> vẫn được đối chiếu
PLAN_LOOKBACK_DAYS = 365  # luỹ kế: lấy lịch sử kế hoạch tối đa N ngày trước date_from


def _require_push_key(request: Request) -> None:
    expected = settings.hanging_output_api_key or ""
    sent = request.headers.get("X-API-Key") or ""
    if not expected or not hmac.compare_digest(sent, expected):
        raise HTTPException(status_code=403, detail="API key không hợp lệ")


def user_visible_units(request: Request) -> set[str] | None:
    """XN tài khoản đang đăng nhập được xem; None = tất cả."""
    try:
        user = request.session.get("user")
    except AssertionError:  # chưa có SessionMiddleware (test)
        user = None
    return visible_units(user, parse_unit_map(settings.hanging_unit_map),
                         settings.output_compare_full_access_units)


def _parse_date(value, field: str) -> date:
    try:
        return date.fromisoformat(str(value))
    except (TypeError, ValueError):
        raise HTTPException(status_code=422, detail=f"{field} không hợp lệ")


@router.post(PUSH_PATH)
def push_hanging_output(request: Request, payload: dict, session: Session = Depends(get_session)) -> dict:
    """Nhận sản lượng từ app chuyền treo của 1 XN. Thay thế toàn bộ dữ liệu của XN trong khoảng ngày.

    Body: {"don_vi": "XN2", "date_from": "2026-11-24", "date_to": "2026-11-30",
           "rows": [{"mono", "style_no", "line_no", "ngay_sx", "qty", "defective_qty"}]}
    """
    _require_push_key(request)
    don_vi = str(payload.get("don_vi") or "").strip().upper()
    if not don_vi:
        raise HTTPException(status_code=422, detail="Thiếu don_vi")
    d_from = _parse_date(payload.get("date_from"), "date_from")
    d_to = _parse_date(payload.get("date_to"), "date_to")
    if d_from > d_to or (d_to - d_from).days > MAX_PUSH_DAYS:
        raise HTTPException(status_code=422, detail="Khoảng ngày không hợp lệ")
    rows = payload.get("rows")
    if not isinstance(rows, list):
        raise HTTPException(status_code=422, detail="rows phải là danh sách")

    items: dict[tuple[str, date], HangingOutputDaily] = {}
    now = datetime.utcnow()
    for r in rows:
        if not isinstance(r, dict):
            raise HTTPException(status_code=422, detail="Dòng dữ liệu không hợp lệ")
        mono = str(r.get("mono") or "").strip()
        ngay = _parse_date(r.get("ngay_sx"), "ngay_sx")
        if not mono or not (d_from <= ngay <= d_to):
            raise HTTPException(status_code=422, detail=f"Dòng {mono or '?'} {ngay} ngoài khoảng/thiếu MONo")
        try:
            qty = int(r.get("qty") or 0)
            defective = int(r.get("defective_qty") or 0)
            line_no = int(r["line_no"]) if r.get("line_no") not in (None, "") else None
        except (TypeError, ValueError):
            raise HTTPException(status_code=422, detail=f"Số liệu dòng {mono} không hợp lệ")
        items[(mono, ngay)] = HangingOutputDaily(
            don_vi=don_vi, mono=mono, style_no=str(r.get("style_no") or "").strip(),
            line_no=line_no, ngay_sx=ngay, qty=qty, defective_qty=defective, synced_at=now,
        )

    session.exec(
        delete(HangingOutputDaily).where(
            HangingOutputDaily.don_vi == don_vi,
            HangingOutputDaily.ngay_sx >= d_from,
            HangingOutputDaily.ngay_sx <= d_to,
        )
    )
    session.add_all(items.values())
    session.commit()
    return {"status": "ok", "don_vi": don_vi, "date_from": d_from.isoformat(),
            "date_to": d_to.isoformat(), "rows": len(items)}


def fetch_cm_daily(xn: str, day: date | None) -> tuple[list[dict], date | None, date | None]:
    """Doanh thu CM (USD) Bravo8 của 1 XN trong 1 ngày, gộp theo tổ/cụm + mã hàng.

    `day=None` → ngày mới nhất có số của XN. Trả (rows, ngày thực lấy, ngày mới nhất có số).
    """
    with avg_salary_engine.connect() as conn:
        latest = conn.execute(
            text("SELECT MAX(ngay_chung_tu)::date FROM cm_daily WHERE xn_quydoi = :xn"), {"xn": xn}
        ).scalar()
        day = day or latest
        if day is None:
            return [], None, None
        rows = conn.execute(
            text(
                'SELECT "to", to_quy_doi, ma_hang, ma_hang_rut_gon, '
                "       SUM(doanh_thu_cm) AS cm_usd, SUM(san_luong) AS san_luong "
                "FROM cm_daily "
                "WHERE xn_quydoi = :xn AND ngay_chung_tu >= :d AND ngay_chung_tu < :d_next "
                'GROUP BY "to", to_quy_doi, ma_hang, ma_hang_rut_gon'
            ),
            {"xn": xn, "d": day, "d_next": day + timedelta(days=1)},
        ).mappings().all()
    return [dict(r) for r in rows], day, latest


@router.get(CM_PATH)
def hanging_cm_daily(
    request: Request,
    don_vi: str = Query(..., min_length=1, max_length=20),
    day: date | None = Query(None, alias="date"),
) -> dict:
    """Doanh thu CM ngày theo tổ/cụm cho app chuyền treo (TV tổng). Xác thực X-API-Key như push.

    `doanh_thu_cm` là USD. 1 cụm tổ có thể chạy 2 mã hàng → nhiều dòng; `tokens` = số tổ trong cụm
    ("2/2,8/2" → ["2", "8"]) để bên chuyền treo ghép vào từng tổ. Không truyền `date` → ngày mới nhất
    Bravo đã có số (app chuyền treo lấy lúc 9h sáng).
    """
    _require_push_key(request)
    unit_map = parse_unit_map(settings.hanging_unit_map)
    xn = unit_map.get(don_vi.strip().upper())
    if not xn:
        raise HTTPException(status_code=422, detail=f"Đơn vị {don_vi} chưa có trong HANGING_UNIT_MAP")
    rows, day, latest = fetch_cm_daily(xn, day)
    out = []
    for r in rows:
        cm = r.get("cm_usd")
        out.append({
            "to": r.get("to"), "to_quy_doi": r.get("to_quy_doi"),
            "tokens": sorted(parse_to_tokens(r.get("to")), key=lambda t: (len(t), t)),
            "ma_hang": r.get("ma_hang"), "ma_hang_rut_gon": r.get("ma_hang_rut_gon"),
            "cm_usd": float(cm) if cm is not None else None,
            "san_luong": float(r["san_luong"]) if r.get("san_luong") is not None else None,
        })
    first = lambda r: int(r["tokens"][0]) if r["tokens"] and r["tokens"][0].isdigit() else 999  # noqa: E731
    out.sort(key=lambda r: (first(r), r["tokens"], r["ma_hang"] or ""))
    return {
        "don_vi": don_vi.strip().upper(), "xi_nghiep": xn, "date": day.isoformat() if day else None,
        "latest_date": latest.isoformat() if latest else None,
        "total_cm_usd": sum(r["cm_usd"] or 0 for r in out) if out else None,
        "rows": out,
    }


def _latest_b8_date() -> date | None:
    with avg_salary_engine.connect() as conn:
        return conn.execute(text("SELECT MAX(ngay_chung_tu)::date FROM cm_daily")).scalar()


@router.get("/api/output-compare")
def output_compare(
    request: Request,
    date_from: date | None = Query(None),
    date_to: date | None = Query(None),
    session: Session = Depends(get_session),
) -> dict:
    if not date_to:
        date_to = _latest_b8_date() or date.today()
    if not date_from:
        date_from = date_to - timedelta(days=6)
    if date_from > date_to:
        raise HTTPException(status_code=422, detail="Từ ngày phải trước Đến ngày")
    if (date_to - date_from).days > MAX_VIEW_DAYS:
        raise HTTPException(status_code=422, detail=f"Tối đa {MAX_VIEW_DAYS} ngày")

    unit_map = parse_unit_map(settings.hanging_unit_map)
    allowed = user_visible_units(request)
    if allowed is not None and not allowed:
        raise HTTPException(status_code=403, detail="Tài khoản của bạn chưa được cấp quyền xem đối chiếu sản lượng")

    def _in_scope(don_vi: str) -> bool:
        return allowed is None or unit_map.get(don_vi.upper(), don_vi) in allowed

    hint_from = date_from - timedelta(days=TEAM_HINT_DAYS)
    recent = [
        {"don_vi": r.don_vi, "mono": r.mono, "style_no": r.style_no, "line_no": r.line_no,
         "ngay_sx": r.ngay_sx, "qty": r.qty}
        for r in session.exec(
            select(HangingOutputDaily).where(
                HangingOutputDaily.ngay_sx >= hint_from, HangingOutputDaily.ngay_sx <= date_to
            )
        ).all()
    ]
    recent = [r for r in recent if _in_scope(r["don_vi"])]
    hl_rows = [r for r in recent if r["ngay_sx"] >= date_from]
    # Gợi ý tổ: 1 dòng / (đơn vị, tổ) là đủ
    hints = list({(r["don_vi"], r["line_no"]): r for r in recent if r["ngay_sx"] < date_from}.values())

    units = sorted({unit_map.get(r["don_vi"].upper(), r["don_vi"]) for r in recent})
    b8_rows: list[dict] = []
    if units:
        with avg_salary_engine.connect() as conn:
            result = conn.execute(
                text(
                    'SELECT xn_quydoi, "to", to_quy_doi, ngay_chung_tu::date AS ngay, '
                    "       ma_hang, ma_hang_rut_gon, SUM(san_luong) AS san_luong "
                    "FROM cm_daily "
                    "WHERE ngay_chung_tu >= :d_from AND ngay_chung_tu < :d_to_next "
                    "  AND xn_quydoi = ANY(:units) "
                    'GROUP BY xn_quydoi, "to", to_quy_doi, ngay_chung_tu::date, ma_hang, ma_hang_rut_gon'
                ),
                {"d_from": date_from, "d_to_next": date_to + timedelta(days=1), "units": units},
            ).mappings().all()
        b8_rows = [dict(r) for r in result]

    rows = build_compare(hl_rows, b8_rows, unit_map, team_hint_rows=hints)

    sync = session.exec(
        select(
            HangingOutputDaily.don_vi,
            func.max(HangingOutputDaily.synced_at),
            func.max(HangingOutputDaily.ngay_sx),
        ).group_by(HangingOutputDaily.don_vi)
    ).all()
    sync_status = [
        {"don_vi": d, "xi_nghiep": unit_map.get(d.upper(), d),
         "synced_at": (s.isoformat() + "Z") if s else None, "max_date": m.isoformat() if m else None}
        for d, s, m in sorted(sync) if _in_scope(d)
    ]

    return {
        "date_from": date_from.isoformat(),
        "date_to": date_to.isoformat(),
        "units": units,
        "scope": sorted(allowed) if allowed is not None else None,
        "sync_status": sync_status,
        "rows": rows,
    }


@router.post("/api/output-compare/export.xlsx")
def export_output_compare(req: ExportRequest) -> Response:
    """Xuất bảng chi tiết theo bộ lọc hiện tại (client gửi các dòng đang hiển thị)."""
    if req.date_from > req.date_to:
        raise HTTPException(status_code=422, detail="Từ ngày phải trước Đến ngày")
    filename = f"doi_chieu_san_luong_{req.date_from:%Y%m%d}_{req.date_to:%Y%m%d}.xlsx"
    return Response(
        content=build_export_workbook(req),
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f"attachment; filename*=UTF-8''{quote(filename)}"},
    )


@router.get("/api/output-compare/plans")
def output_compare_plans(
    request: Request,
    date_from: date | None = Query(None),
    date_to: date | None = Query(None),
    session: Session = Depends(get_session),
) -> dict:
    """Luỹ kế theo kế hoạch: XN – Tổ – Kế hoạch (MONo mẹ / ngày rải chuyền) – luỹ kế treo vs Bravo8.

    Lấy các kế hoạch có sản xuất trong [date_from, date_to], cộng dồn toàn bộ lịch sử của chúng tới date_to.
    """
    if not date_to:
        date_to = _latest_b8_date() or date.today()
    if not date_from:
        date_from = date_to - timedelta(days=6)
    if date_from > date_to:
        raise HTTPException(status_code=422, detail="Từ ngày phải trước Đến ngày")
    if (date_to - date_from).days > MAX_VIEW_DAYS:
        raise HTTPException(status_code=422, detail=f"Tối đa {MAX_VIEW_DAYS} ngày")

    unit_map = parse_unit_map(settings.hanging_unit_map)
    allowed = user_visible_units(request)
    if allowed is not None and not allowed:
        raise HTTPException(status_code=403, detail="Tài khoản của bạn chưa được cấp quyền xem đối chiếu sản lượng")
    dv_in_scope = [d for d, xn in unit_map.items() if allowed is None or xn in allowed]
    units = sorted({unit_map[d] for d in dv_in_scope})
    history_from = date_from - timedelta(days=PLAN_LOOKBACK_DAYS)

    def _row(r: HangingOutputDaily) -> dict:
        return {"don_vi": r.don_vi, "mono": r.mono, "style_no": r.style_no, "line_no": r.line_no,
                "ngay_sx": r.ngay_sx, "qty": r.qty}

    # Chuyền treo: mọi ngày (<= date_to) của các MONo có sản xuất trong khoảng xem
    active = session.exec(
        select(HangingOutputDaily.don_vi, HangingOutputDaily.mono).distinct().where(
            HangingOutputDaily.don_vi.in_(dv_in_scope),
            HangingOutputDaily.ngay_sx >= date_from, HangingOutputDaily.ngay_sx <= date_to,
        )
    ).all()
    active_keys = {(d.upper(), m) for d, m in active}
    hl_rows = [
        _row(r) for r in session.exec(
            select(HangingOutputDaily).where(
                HangingOutputDaily.mono.in_([m for _, m in active_keys] or [""]),
                HangingOutputDaily.ngay_sx >= history_from, HangingOutputDaily.ngay_sx <= date_to,
            )
        ).all()
        if (r.don_vi.upper(), r.mono) in active_keys
    ]
    hints = list({(r.don_vi, r.line_no): _row(r) for r in session.exec(
        select(HangingOutputDaily).where(
            HangingOutputDaily.don_vi.in_(dv_in_scope),
            HangingOutputDaily.ngay_sx >= date_from - timedelta(days=TEAM_HINT_DAYS),
            HangingOutputDaily.ngay_sx < date_from,
        )
    ).all()}.values())
    data_start = {
        unit_map.get(d.upper(), d): m
        for d, m in session.exec(
            select(HangingOutputDaily.don_vi, func.min(HangingOutputDaily.ngay_sx))
            .where(HangingOutputDaily.don_vi.in_(dv_in_scope)).group_by(HangingOutputDaily.don_vi)
        ).all()
    }

    # Bravo8: mọi dòng (<= date_to) của các kế hoạch (tổ, mã, ngày rải chuyền) có sản xuất trong khoảng xem
    b8_rows: list[dict] = []
    if units:
        with avg_salary_engine.connect() as conn:
            result = conn.execute(
                text(
                    "WITH act AS ("
                    "  SELECT DISTINCT xn_quydoi, to_quy_doi, ma_hang_rut_gon, ngay_rc FROM cm_daily"
                    "  WHERE ngay_chung_tu >= :d_from AND ngay_chung_tu < :d_to_next AND xn_quydoi = ANY(:units)) "
                    'SELECT c.xn_quydoi, c."to", c.to_quy_doi, c.ngay_chung_tu::date AS ngay, c.ma_hang, '
                    "       c.ma_hang_rut_gon, c.ngay_rc::date AS ngay_rc, SUM(c.san_luong) AS san_luong "
                    "FROM cm_daily c JOIN act a ON c.xn_quydoi = a.xn_quydoi "
                    "  AND c.to_quy_doi IS NOT DISTINCT FROM a.to_quy_doi "
                    "  AND c.ma_hang_rut_gon IS NOT DISTINCT FROM a.ma_hang_rut_gon "
                    "  AND c.ngay_rc IS NOT DISTINCT FROM a.ngay_rc "
                    "WHERE c.ngay_chung_tu >= :h_from AND c.ngay_chung_tu < :d_to_next "
                    'GROUP BY c.xn_quydoi, c."to", c.to_quy_doi, c.ngay_chung_tu::date, c.ma_hang, '
                    "         c.ma_hang_rut_gon, c.ngay_rc::date"
                ),
                {"d_from": date_from, "d_to_next": date_to + timedelta(days=1), "units": units,
                 "h_from": history_from},
            ).mappings().all()
        b8_rows = [dict(r) for r in result]

    plans = build_plan_cumulative(hl_rows, b8_rows, unit_map, date_from, date_to,
                                  hl_data_start=data_start, team_hint_rows=hints)
    return {
        "date_from": date_from.isoformat(),
        "date_to": date_to.isoformat(),
        "scope": sorted(allowed) if allowed is not None else None,
        "hl_data_start": {k: v.isoformat() for k, v in data_start.items()},
        "plans": plans,
    }
