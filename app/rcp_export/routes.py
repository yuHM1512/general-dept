"""Xuất Excel theo từng chart / bảng trên dashboard RCP (/rcp/dashboard/rcp).

Mỗi file gồm sheet tổng hợp (đúng số đang hiển thị trên chart/bảng) + sheet chi tiết
từng nhân viên đứng sau số đó. Bộ lọc giống hệt API mà chart/bảng đang dùng.
"""
from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Query, Request, Response
from sqlalchemy import func
from sqlmodel import Session, select

from app.db import get_session
from app.models import IngestJob, PayrollRow
from app.rcp_export.xlsx import Column, Report, Sheet, build_workbook
from app.settings import settings
from app.stats import _apply_csv_in, _exclude_management_departments, _hanging_only_filter, _split_multi, metric_insights

router = APIRouter(tags=["RCP export"])

Section = Literal["bu-luong", "theo-nhom", "theo-thang", "khong-dat"]
_TZ_VN = timezone(timedelta(hours=7))
_XLSX = "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"


@dataclass
class Scope:
    year: int
    month: int | None
    group_name: str | None
    co_so: str | None
    don_vi: str | None
    department: str | None
    hanging_only: bool
    target_vnd: int


def _scope(
    year: int = Query(..., ge=2000, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    group_name: str | None = Query(None),
    co_so: str | None = Query(None),
    don_vi: str | None = Query(None),
    department: str | None = Query(None),
    hanging_only: bool = Query(False),
    target: int | None = Query(None, ge=1, le=1_000_000_000),
) -> Scope:
    return Scope(year, month, group_name, co_so, don_vi, department, hanging_only, target or settings.target_salary_vnd)


@router.get("/api/export/rcp/{section}.xlsx")
def export_rcp_section(
    section: Section,
    request: Request,
    scope: Scope = Depends(_scope),
    session: Session = Depends(get_session),
) -> Response:
    active = session.exec(select(func.count()).select_from(IngestJob).where(IngestJob.status.in_(["pending", "running"]))).one()
    if int(active or 0) > 0:
        raise HTTPException(status_code=409, detail="Đang nạp dữ liệu, vui lòng chờ hoàn tất rồi xuất lại.")

    builders = {
        "bu-luong": _bu_luong,
        "theo-nhom": _theo_nhom,
        "theo-thang": _theo_thang,
        "khong-dat": _khong_dat,
    }
    sheets, scope_text = builders[section](session, scope)
    report = Report(scope=scope_text, exported=_exported_line(request), sheets=sheets)
    content = build_workbook(report)

    m_label = f"{scope.month:02d}" if scope.month else "ca-nam"
    filename = f"rcp_{section}_{scope.year}_{m_label}.xlsx"
    return Response(content, media_type=_XLSX, headers={"Content-Disposition": f'attachment; filename="{filename}"'})


# ---------------------------------------------------------------------------
# Bù lương — chart "Tỷ lệ CN nhận bù lương theo tháng" + "Bảng bù lương"
# (cùng logic /api/bu-luong-ratio: chỉ lọc năm/tháng/đơn vị/bộ phận)
# ---------------------------------------------------------------------------
def _bu_luong(session: Session, s: Scope) -> tuple[list[Sheet], str]:
    def base(q):
        q = q.where(PayrollRow.year == s.year)
        if s.month:
            q = q.where(PayrollRow.month == s.month)
        q = _apply_csv_in(q, PayrollRow.don_vi, s.don_vi)
        return _apply_csv_in(q, PayrollRow.department, s.department)

    bu_flag = PayrollRow.bu_du_luong_toi_thieu > 0
    by_unit = session.exec(
        base(select(
            PayrollRow.month, func.trim(PayrollRow.don_vi).label("dv"), func.trim(PayrollRow.department).label("dep"),
            func.count().label("total"), func.count().filter(bu_flag).label("bu"),
        )).group_by(PayrollRow.month, func.trim(PayrollRow.don_vi), func.trim(PayrollRow.department))
        .order_by(PayrollRow.month, func.trim(PayrollRow.don_vi), func.trim(PayrollRow.department))
    ).all()

    months: dict[int, list[int]] = {}
    for r in by_unit:
        agg = months.setdefault(int(r.month), [0, 0])
        agg[0] += int(r.total)
        agg[1] += int(r.bu)
    month_rows = [[_ym(m, s.year), t, b, _ratio(b, t)] for m, (t, b) in sorted(months.items())]
    tot_t = sum(t for t, _ in months.values())
    tot_b = sum(b for _, b in months.values())

    detail = session.exec(
        base(select(PayrollRow)).where(bu_flag)
        .order_by(PayrollRow.month, PayrollRow.don_vi, PayrollRow.department, PayrollRow.full_name)
    ).all()

    sheets = [
        Sheet(
            "Tổng hợp theo tháng", "Tỷ lệ công nhân nhận bù lương theo tháng",
            [Column("Tháng", 12, "center"), Column("Tổng CN", 14, "int"), Column("CN bù lương", 14, "int"), Column("Tỷ lệ", 12, "pct")],
            month_rows, total=["Tổng", tot_t, tot_b, _ratio(tot_b, tot_t)],
            note="Tỷ lệ = CN có bù đủ lương tối thiểu > 0 / tổng CN xuất hiện trong tháng",
        ),
        Sheet(
            "Theo đơn vị - bộ phận", "Bù lương theo đơn vị / bộ phận",
            [Column("Tháng", 12, "center"), Column("Đơn vị", 16), Column("Bộ phận", 30), Column("Tổng CN", 12, "int"),
             Column("CN bù lương", 13, "int"), Column("Tỷ lệ", 10, "pct")],
            [[_ym(r.month, s.year), r.dv, r.dep, int(r.total), int(r.bu), _ratio(int(r.bu), int(r.total))] for r in by_unit],
            total=["Tổng", "", "", tot_t, tot_b, _ratio(tot_b, tot_t)],
        ),
        Sheet(
            "Chi tiết CN bù lương", "Danh sách công nhân nhận bù lương",
            [Column("Tháng", 10, "center"), Column("Mã NV", 12, "center"), Column("Họ tên", 28), Column("Đơn vị", 14),
             Column("Bộ phận", 26), Column("Chức danh", 22), Column("Lương trong giờ", 15, "vnd"),
             Column("Bù đủ lương tối thiểu", 15, "vnd"), Column("Lương tính mục tiêu", 16, "vnd")],
            [[_ym(r.month, s.year), r.manv, r.full_name, r.don_vi.strip(), r.department.strip(), r.job_title,
              r.lgtrgio, r.bu_du_luong_toi_thieu, r.metric_vnd] for r in detail],
            total=["Tổng", f"{len(detail):,} lượt".replace(",", "."), "", "", "", "",
                   sum(r.lgtrgio for r in detail), sum(r.bu_du_luong_toi_thieu for r in detail), sum(r.metric_vnd for r in detail)],
        ),
    ]
    return sheets, _scope_text(s, fields=("month", "don_vi", "department"), with_target=False)


# ---------------------------------------------------------------------------
# Theo nhóm — chart "Bình quân lương trong giờ - theo nhóm" + bảng "Insight theo nhóm"
# ---------------------------------------------------------------------------
def _theo_nhom(session: Session, s: Scope) -> tuple[list[Sheet], str]:
    by_group, by_month = metric_insights(
        session, year=s.year, month=s.month, target_salary_vnd=s.target_vnd, group_filter=s.group_name,
        co_so=s.co_so, don_vi=s.don_vi, department=s.department, hanging_only=s.hanging_only,
    )
    by_group = sorted(by_group, key=lambda g: g["group"] or "")
    group_rows = [
        [g["group"], g["count"], g["min_vnd"], g["max_vnd"], g["median_vnd"], g["avg_vnd"], *_vs_target(g["avg_vnd"], s.target_vnd)]
        for g in by_group
    ]
    n = sum(g["count"] for g in by_group)
    avg_all = round(sum(g["avg_vnd"] * g["count"] for g in by_group) / n) if n else 0
    total = ["Tất cả nhóm", n, min((g["min_vnd"] for g in by_group), default=0), max((g["max_vnd"] for g in by_group), default=0),
             None, avg_all, *_vs_target(avg_all, s.target_vnd)]

    sheets = [Sheet(
        "Theo nhóm", "Bình quân lương trong giờ theo nhóm",
        [Column("Nhóm", 24), Column("Số lượt CN", 12, "int"), Column("Min", 14, "vnd"), Column("Max", 14, "vnd"),
         Column("Trung vị", 14, "vnd"), Column("Trung bình", 14, "vnd"), *_TARGET_COLS],
        group_rows, total=total,
        note="Lương = lương trong giờ + bù đủ LTT + tiền CM thai 7T/VSPN + F/L/H/R/GL + tiền E; không gồm bộ phận lãnh đạo",
    )]
    if s.month is None and by_month:
        sheets.append(_month_sheet(by_month, s, "Theo tháng", "Bình quân lương trong giờ theo tháng (phạm vi nhóm đang chọn)"))
    sheets.append(_detail_sheet(session, s, month=s.month))
    return sheets, _scope_text(s)


# ---------------------------------------------------------------------------
# Theo tháng — chart "Bình quân lương trong giờ - theo tháng" + "Bảng theo tháng"
# (luôn cả năm, bỏ qua bộ lọc Tháng — giống chart trên dashboard)
# ---------------------------------------------------------------------------
def _theo_thang(session: Session, s: Scope) -> tuple[list[Sheet], str]:
    _, by_month = metric_insights(
        session, year=s.year, month=None, target_salary_vnd=s.target_vnd, group_filter=s.group_name,
        co_so=s.co_so, don_vi=s.don_vi, department=s.department, hanging_only=s.hanging_only,
    )
    q = select(
        PayrollRow.month, func.trim(PayrollRow.don_vi).label("dv"), func.trim(PayrollRow.department).label("dep"),
        func.count().label("cnt"), func.avg(PayrollRow.metric_vnd).label("avg"),
    )
    q = _scoped(q, s, month=None).group_by(PayrollRow.month, func.trim(PayrollRow.don_vi), func.trim(PayrollRow.department))
    q = q.order_by(PayrollRow.month, func.trim(PayrollRow.don_vi), func.trim(PayrollRow.department))
    units = session.exec(q).all()

    # Đơn vị = bình quân gia quyền theo số lượt (giống phần "Chi tiết" trên bảng theo tháng)
    dv_agg: dict[tuple[int, str], list[float]] = {}
    for r in units:
        a = dv_agg.setdefault((int(r.month), r.dv), [0.0, 0])
        a[0] += float(r.avg) * int(r.cnt)
        a[1] += int(r.cnt)
    dv_rows = []
    for (m, dv), (total, cnt) in sorted(dv_agg.items()):
        avg = round(total / cnt) if cnt else 0
        dv_rows.append([_ym(m, s.year), dv, cnt, avg, *_vs_target(avg, s.target_vnd)])

    dep_rows = []
    for r in units:
        avg = round(float(r.avg or 0))
        dep_rows.append([_ym(r.month, s.year), r.dv, r.dep, int(r.cnt), avg, *_vs_target(avg, s.target_vnd)])

    sheets = [
        _month_sheet(by_month, s, "Theo tháng", "Bình quân lương trong giờ theo tháng"),
        Sheet("Theo đơn vị", "Bình quân lương theo tháng – đơn vị",
              [Column("Tháng", 10, "center"), Column("Đơn vị", 16), Column("Số lượt CN", 12, "int"), Column("Lương BQ", 14, "vnd"), *_TARGET_COLS],
              dv_rows),
        Sheet("Theo bộ phận", "Bình quân lương theo tháng – đơn vị / bộ phận",
              [Column("Tháng", 10, "center"), Column("Đơn vị", 16), Column("Bộ phận", 28), Column("Số lượt CN", 12, "int"),
               Column("Lương BQ", 14, "vnd"), *_TARGET_COLS],
              dep_rows),
        _detail_sheet(session, s, month=None),
    ]
    return sheets, _scope_text(s, month_note="Tất cả (chart theo tháng luôn hiển thị cả năm)")


# ---------------------------------------------------------------------------
# Không đạt — donut "Số lượng nhân sự không đạt" + "Bảng không đạt (Đơn vị / Bộ phận)"
# (cùng logic /api/below-target/breakdown nhưng đầy đủ, không cắt top)
# ---------------------------------------------------------------------------
def _khong_dat(session: Session, s: Scope) -> tuple[list[Sheet], str]:
    below = PayrollRow.metric_vnd < s.target_vnd
    q = select(
        PayrollRow.month, func.trim(PayrollRow.don_vi).label("dv"), func.trim(PayrollRow.department).label("dep"),
        func.count(func.distinct(PayrollRow.manv)).label("cnt"),
    )
    q = _scoped(q, s, month=None).where(below)
    q = q.group_by(PayrollRow.month, func.trim(PayrollRow.don_vi), func.trim(PayrollRow.department))
    rows = session.exec(q).all()

    months = sorted({int(r.month) for r in rows})
    matrix: dict[tuple[str, str], dict[int, int]] = {}
    for r in rows:
        matrix.setdefault((r.dv or "(Trống)", r.dep or "(Trống)"), {})[int(r.month)] = int(r.cnt)

    def value(per_month: dict[int, int]) -> int:
        return per_month.get(s.month, 0) if s.month else sum(per_month.values())

    dep_items = [(dv, dep, value(pm), pm) for (dv, dep), pm in matrix.items() if value(pm) > 0]
    total = sum(v for *_x, v, _pm in dep_items)
    dv_tot: dict[str, int] = {}
    for dv, _dep, v, _pm in dep_items:
        dv_tot[dv] = dv_tot.get(dv, 0) + v
    dv_rows = [[dv, v, _ratio(v, total)] for dv, v in sorted(dv_tot.items(), key=lambda x: (-x[1], x[0]))]
    dep_items.sort(key=lambda x: (-dv_tot[x[0]], x[0], -x[2], x[1]))
    month_cols = [Column(f"T{m}", 8, "int") for m in months]
    dep_rows = [[dv, dep, v, _ratio(v, total), *[pm.get(m) or None for m in months]] for dv, dep, v, pm in dep_items]

    scope_label = f"tháng {s.month}/{s.year}" if s.month else f"cả năm {s.year} (cộng dồn các tháng)"
    detail_q = _scoped(select(PayrollRow), s, month=s.month).where(below)
    detail = session.exec(detail_q.order_by(PayrollRow.month, PayrollRow.don_vi, PayrollRow.department, PayrollRow.metric_vnd)).all()

    sheets = [
        Sheet("Theo đơn vị", f"Nhân sự không đạt mục tiêu theo đơn vị – {scope_label}",
              [Column("Đơn vị", 18), Column("Không đạt", 12, "int"), Column("Tỉ trọng", 11, "pct")],
              dv_rows, total=["Tổng", total, 1 if total else 0],
              note="Không đạt = số NV (đếm không trùng trong tháng) có lương tính mục tiêu < mục tiêu"),
        Sheet("Theo bộ phận", f"Nhân sự không đạt theo đơn vị / bộ phận – {scope_label}",
              [Column("Đơn vị", 16), Column("Bộ phận", 28), Column("Không đạt", 11, "int"), Column("Tỉ trọng", 10, "pct"), *month_cols],
              dep_rows,
              total=["Tổng", "", total, 1 if total else 0,
                     *[sum(pm.get(m, 0) for *_x, pm in dep_items) or None for m in months]],
              note="Các cột T1, T2… là xu hướng số NV không đạt theo từng tháng trong năm"),
        Sheet("Chi tiết NV không đạt", f"Danh sách nhân sự không đạt mục tiêu – {scope_label}",
              [Column("Tháng", 10, "center"), Column("Mã NV", 12, "center"), Column("Họ tên", 28), Column("Đơn vị", 14),
               Column("Bộ phận", 26), Column("Nhóm", 18), Column("Lương tính mục tiêu", 16, "vnd"),
               Column("Thiếu so với mục tiêu", 16, "vnd")],
              [[_ym(r.month, s.year), r.manv, r.full_name, r.don_vi.strip(), r.department.strip(), r.group_name,
                r.metric_vnd, s.target_vnd - r.metric_vnd] for r in detail]),
    ]
    return sheets, _scope_text(s)


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------
_TARGET_COLS = [Column("Mục tiêu", 13, "vnd"), Column("Chênh lệch", 13, "vnd"), Column("Chênh lệch %", 12, "pct"), Column("Đánh giá", 12, "status")]


def _vs_target(avg_vnd: int, target_vnd: int) -> list[Any]:
    diff = avg_vnd - target_vnd
    return [target_vnd, diff, (diff / target_vnd) if target_vnd else 0, "Đạt" if avg_vnd >= target_vnd else "Không đạt"]


def _month_sheet(by_month: list[dict], s: Scope, name: str, title: str) -> Sheet:
    rows = [[_ym(m["month"], s.year), m["count"], m["avg_vnd"], *_vs_target(m["avg_vnd"], s.target_vnd)] for m in by_month]
    n = sum(m["count"] for m in by_month)
    avg = round(sum(m["avg_vnd"] * m["count"] for m in by_month) / n) if n else 0
    return Sheet(
        name, title,
        [Column("Tháng", 10, "center"), Column("Số lượt CN", 12, "int"), Column("Lương BQ trong giờ", 16, "vnd"), *_TARGET_COLS],
        rows, total=["Cả năm", n, avg, *_vs_target(avg, s.target_vnd)],
    )


def _detail_sheet(session: Session, s: Scope, *, month: int | None) -> Sheet:
    q = _scoped(select(PayrollRow), s, month=month).order_by(
        PayrollRow.month, PayrollRow.don_vi, PayrollRow.department, PayrollRow.full_name
    )
    rows = session.exec(q).all()
    data = []
    for r in rows:
        diff = r.metric_vnd - s.target_vnd
        data.append([
            _ym(r.month, s.year), r.manv, r.full_name, r.co_so, r.don_vi.strip(), r.department.strip(), r.job_title, r.group_name,
            r.lgtrgio, r.bu_du_luong_toi_thieu, r.tien_cm_thai_7t_vspn, r.tien_f_l_h_r_gl, r.tien_e, r.metric_vnd,
            diff, "Đạt" if diff >= 0 else "Không đạt",
        ])
    return Sheet(
        "Chi tiết NV", "Chi tiết lương từng nhân viên trong phạm vi lọc",
        [Column("Tháng", 10, "center"), Column("Mã NV", 11, "center"), Column("Họ tên", 26), Column("Cơ sở", 12),
         Column("Đơn vị", 13), Column("Bộ phận", 24), Column("Chức danh", 20), Column("Nhóm", 16),
         Column("Lương trong giờ", 14, "vnd"), Column("Bù đủ LTT", 12, "vnd"), Column("Tiền CM thai 7T/VSPN", 13, "vnd"),
         Column("Tiền F/L/H/R/GL", 13, "vnd"), Column("Tiền E", 11, "vnd"), Column("Lương tính mục tiêu", 15, "vnd"),
         Column("Chênh lệch vs mục tiêu", 15, "vnd"), Column("Đánh giá", 11, "status")],
        data,
        note="Mỗi dòng = 1 nhân viên trong 1 tháng; không gồm bộ phận lãnh đạo",
    )


def _scoped(q, s: Scope, *, month: int | None):
    """Bộ lọc chung của dashboard (trừ bù lương): năm, tháng, nhóm, cơ sở, đơn vị, bộ phận, chuyền treo, bỏ lãnh đạo."""
    q = q.where(PayrollRow.year == s.year)
    if month is not None:
        q = q.where(PayrollRow.month == month)
    q = _exclude_management_departments(q)
    q = _hanging_only_filter(q, hanging_only=s.hanging_only)
    q = _apply_csv_in(q, PayrollRow.group_name, s.group_name)
    if s.co_so:
        q = q.where(PayrollRow.co_so == s.co_so)
    q = _apply_csv_in(q, PayrollRow.don_vi, s.don_vi)
    return _apply_csv_in(q, PayrollRow.department, s.department)


def _ym(month: int, year: int) -> str:
    return f"{int(month):02d}/{year}"


def _ratio(part: int, whole: int) -> float:
    return part / whole if whole else 0.0


def _vnd(n: int) -> str:
    return f"{n:,}".replace(",", ".")


def _scope_text(s: Scope, *, fields: tuple[str, ...] = ("month", "group_name", "co_so", "don_vi", "department"),
                with_target: bool = True, month_note: str | None = None) -> str:
    def multi(v: str | None) -> str:
        parts = _split_multi(v)
        return ", ".join(parts) if parts else "Tất cả"

    parts = [f"Năm {s.year}"]
    if "month" in fields:
        parts.append(f"Tháng: {month_note or (str(s.month) if s.month else 'Tất cả')}")
    if "group_name" in fields:
        parts.append(f"Nhóm: {multi(s.group_name)}")
    if "co_so" in fields:
        parts.append(f"Cơ sở: {s.co_so or 'Tất cả'}")
    if "don_vi" in fields:
        parts.append(f"Đơn vị: {multi(s.don_vi)}")
    if "department" in fields:
        parts.append(f"Bộ phận: {multi(s.department)}")
    if s.hanging_only and "group_name" in fields:
        parts.append("Chỉ chuyền treo")
    if with_target:
        parts.append(f"Mục tiêu: {_vnd(s.target_vnd)} VND")
    return "Phạm vi: " + " · ".join(parts)


def _exported_line(request: Request) -> str:
    now = datetime.now(_TZ_VN).strftime("%d/%m/%Y %H:%M")
    try:
        user = request.session.get("user") or {}
    except AssertionError:
        user = {}
    who = " – ".join(x for x in (str(user.get("ma_nv") or ""), str(user.get("ho_ten") or "")) if x)
    return f"Xuất lúc {now}" + (f" bởi {who}" if who else "")
