from __future__ import annotations

import io
import json
import re as _re
import shutil
import threading
from pathlib import Path
from datetime import date, datetime
from uuid import UUID, uuid4
from concurrent.futures import ThreadPoolExecutor
from urllib.parse import quote

from fastapi import Depends, FastAPI, File, Form, HTTPException, Query, UploadFile
from fastapi.responses import HTMLResponse, JSONResponse, RedirectResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from sqlalchemy import delete, func, text
from sqlalchemy import exists
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlmodel import Session, select
from starlette.middleware.sessions import SessionMiddleware
from starlette.requests import Request

from app.compression import TextGZipMiddleware
from app.db import avg_salary_engine, create_db_and_tables, engine, get_session
from app.ingest import ingest_workbook_with_progress
from app.models import AvgSalaryNote, GeneralEmployee, HangingLine, IngestJob, PayrollRow
from app.audit_models import (
    AuditDonVi, AuditBoPhan, AuditLinhVuc, AuditBien, AuditTieuChi, AuditApDung,
    AuditDotKiemTra, AuditPhieuKiemTra, AuditChiTietDiem, AuditHdkp, AuditReminderLog,
)
from app.ia_models import IaDotKiemTra, IaPhieuKiemTra, IaChiTiet, IaCap
from app.survey_models import SurveyResponse, SurveySyncJob
from app.survey_schemas import (
    SurveyComparisonResponse,
    SurveyLastSyncInfo,
    SurveySyncJobStart,
    SurveySyncJobStatus,
)
from app.survey_stats import internal_comparison
from app.survey_sync import start_sync_in_background
from app.mtcl.routes import router as mtcl_router
from app.pccc.routes import router as pccc_router
from app.ldnt.routes import router as ldnt_router
from app.check_cong.routes import router as check_cong_router
from app.hdkp.routes import router as hdkp_router
from app.output_compare.routes import CM_PATH as OUTPUT_CM_PATH, PUSH_PATH as OUTPUT_PUSH_PATH, router as output_compare_router
from app.rcp_export.routes import router as rcp_export_router
from app.customer.routes import is_public as is_public_customer, router as customer_router
from app.schemas import (
    HdkpEvidenceResponse,
    IngestJobResponse,
    IngestJobStatus,
    FilterOptionsResponse,
    MonthlyDetailsResponse,
    ParticipationResponse,
    HeadcountResponse,
    InsightsResponse,
    PayrollListResponse,
    PayrollRowOut,
    StatsResponse,
    TimeseriesResponse,
    EmployeeBelowTargetResponse,
    EmployeeBelowTargetItem,
    BelowTargetCountResponse,
    BelowTargetBreakdownResponse,
    BelowTargetDonutItem,
    BelowTargetTableRow,
    HeadcountUniqueResponse,
    HangingLineItem,
    HangingLineListResponse,
)
from app.settings import settings
from app.stats import month_stats, year_timeseries
from app.stats import headcount_by_month, metric_insights

from openpyxl import Workbook
from openpyxl.styles import Alignment, Font, PatternFill

app = FastAPI(title=settings.app_name)
executor = ThreadPoolExecutor(max_workers=2)
CO_SO_OPTIONS = ["Mẹ Nhu", "Duy Trung"]

BASE_DIR = Path(__file__).resolve().parent.parent
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))
static_dir = BASE_DIR / "static"
static_dir.mkdir(exist_ok=True)
app.mount("/static", StaticFiles(directory=str(static_dir)), name="static")

uploads_dir = BASE_DIR / "data" / "uploads"
uploads_dir.mkdir(parents=True, exist_ok=True)


def _current_user(request: Request) -> dict | None:
    try:
        return request.session.get("user")  # type: ignore[attr-defined]
    except Exception:
        return None


def _normalize_role(role: str | None) -> str:
    return str(role or "user").strip().lower() or "user"


def _employee_user_payload(employee: GeneralEmployee) -> dict:
    return {
        "ma_nv": employee.ma_nv,
        "ho_ten": employee.ho_ten,
        "chuc_vu": employee.chuc_vu,
        "don_vi": employee.don_vi,
        "bo_phan": employee.bo_phan,
        "role": _normalize_role(employee.role),
    }


def _refresh_current_user(request: Request) -> dict | None:
    user = _current_user(request)
    if not user:
        return None
    ma_nv = str(user.get("ma_nv") or "").strip().upper()
    if not ma_nv:
        return user
    try:
        with Session(engine) as session:
            employee = session.get(GeneralEmployee, ma_nv)
            if not employee:
                return user
            fresh_user = _employee_user_payload(employee)
            if fresh_user != user:
                request.session["user"] = fresh_user  # type: ignore[attr-defined]
            return fresh_user
    except Exception:
        return user


def _is_admin(request: Request) -> bool:
    user = _current_user(request)
    return user is not None and _normalize_role(user.get("role")) == "admin"


_AUDIT_DON_VI_ALIASES = {
    "XNDT": {"XNDT", "XN Duy Trung", "Duy Trung"},
    "XN Duy Trung": {"XNDT", "XN Duy Trung", "Duy Trung"},
    "Duy Trung": {"XNDT", "XN Duy Trung", "Duy Trung"},
}


def _audit_user_don_vi_values(user: dict | None) -> set[str]:
    if not user:
        return set()
    raw = str(user.get("don_vi") or "").strip()
    if not raw:
        return set()
    return {raw, *_AUDIT_DON_VI_ALIASES.get(raw, set())}


def _audit_visible_don_vi_ids(user: dict | None, session: Session) -> set[int] | None:
    if user and _normalize_role(user.get("role")) == "admin":
        return None
    values = _audit_user_don_vi_values(user)
    if not values:
        return set()
    don_vis = session.exec(select(AuditDonVi)).all()
    return {dv.id for dv in don_vis if dv.id and (dv.ma in values or dv.ten in values)}


def _audit_visible_bo_phan_ids(user: dict | None, session: Session) -> set[int] | None:
    don_vi_ids = _audit_visible_don_vi_ids(user, session)
    if don_vi_ids is None:
        return None
    if not don_vi_ids:
        return set()
    bo_phans = session.exec(select(AuditBoPhan).where(AuditBoPhan.don_vi_id.in_(list(don_vi_ids)))).all()
    return {bp.id for bp in bo_phans if bp.id}


@app.middleware("http")
async def _require_login(request: Request, call_next):
    path = request.url.path

    if path == "/health" or path.startswith("/static"):
        return await call_next(request)
    # App chuyền treo các XN đẩy sản lượng — xác thực bằng X-API-Key trong route
    if path == OUTPUT_PUSH_PATH and request.method == "POST":
        return await call_next(request)
    if path == OUTPUT_CM_PATH and request.method == "GET":   # TV tổng đọc doanh thu CM, cùng key
        return await call_next(request)

    # Khách hàng không có mã NV: phản hồi và xem tổng hợp không cần đăng nhập
    if is_public_customer(request.method, path):
        return await call_next(request)

    needs_auth = (
        path == "/"
        or path.startswith("/rcp")
        or path.startswith("/internal-audit")
        or path.startswith("/survey")
        or path.startswith("/mtcl")
        or path.startswith("/check-cong")
        or path.startswith("/hdkp")
        or path.startswith("/customer")
        or path.startswith("/api")
    )
    if needs_auth:
        if path == "/login" or path == "/logout" or path.startswith("/rcp/login") or path == "/rcp/logout":
            return await call_next(request)

        user = _current_user(request)
        if not user:
            if path.startswith("/api"):
                return JSONResponse({"detail": "Not authenticated"}, status_code=401)

            next_url = path
            if request.url.query:
                next_url = f"{path}?{request.url.query}"
            request.session["post_login_next"] = next_url  # type: ignore[attr-defined]
            return RedirectResponse(url=f"/login?next={quote(next_url)}", status_code=303)
        _refresh_current_user(request)

    return await call_next(request)


# Nén HTML/JSON/CSS/JS > 1 KB; không nén video, ảnh
app.add_middleware(TextGZipMiddleware, minimum_size=1000, compresslevel=6)
app.add_middleware(
    SessionMiddleware,
    secret_key=settings.session_secret,
    same_site="lax",
    https_only=False,
)
app.include_router(mtcl_router)
app.include_router(pccc_router)
app.include_router(ldnt_router)
app.include_router(check_cong_router)
app.include_router(hdkp_router)
app.include_router(output_compare_router)
app.include_router(rcp_export_router)
app.include_router(customer_router)


def _ensure_no_active_ingest(session: Session) -> None:
    active = session.exec(
        select(func.count())
        .select_from(IngestJob)
        .where(IngestJob.status.in_(["pending", "running"]))
    ).one()
    if int(active or 0) > 0:
        raise HTTPException(status_code=409, detail="Ingest is still running. Please wait until it completes.")


def _apply_hanging_only(query, *, hanging_only: bool) -> any:
    if not hanging_only:
        return query
    sub = (
        select(HangingLine.id)
        .where(HangingLine.don_vi == PayrollRow.don_vi)
        .where(HangingLine.department == PayrollRow.department)
        .limit(1)
    )
    return query.where(exists(sub))


def _split_multi(value: str | None) -> list[str] | None:
    if not value:
        return None
    parts = [p.strip() for p in value.split(",") if p.strip()]
    return parts or None


def _apply_csv_in(query, column, csv_value: str | None):
    values = _split_multi(csv_value)
    if not values:
        return query
    # Some source values contain stray spaces; use trim() for string columns so
    # filters match what the UI displays (labels are already stripped).
    try:
        py_type = getattr(getattr(column, "type", None), "python_type", None)
    except Exception:
        py_type = None
    col_expr = func.trim(column) if py_type is str else column
    return query.where(col_expr.in_(values))


@app.on_event("startup")
def _startup() -> None:
    if settings.create_tables_on_startup:
        create_db_and_tables()
    from app.audit_reminders import start_audit_reminder_scheduler
    start_audit_reminder_scheduler()
    # Nạp sẵn cache LDNT ở luồng nền để lần đối chiếu công đầu tiên khỏi chờ Google Sheet.
    import threading

    from app.check_cong.service import warm_ldnt_cache
    threading.Thread(target=warm_ldnt_cache, name="ldnt-warmup", daemon=True).start()


@app.get("/health")
def health() -> dict:
    return {"status": "ok", "env": settings.app_env}


def _resolve_target(target: int | None) -> int:
    """Per-request target override from the dashboard filter; falls back to the saved target."""
    return target if target else settings.target_salary_vnd


def _persist_target_salary_vnd(value: int) -> None:
    env_path = BASE_DIR / ".env"
    key = "TARGET_SALARY_VND"
    line = f"{key}={value}"
    try:
        text = env_path.read_text(encoding="utf-8")
    except FileNotFoundError:
        env_path.write_text(f"{line}\n", encoding="utf-8")
        return

    pattern = rf"(?m)^{key}\s*=.*$"
    if _re.search(pattern, text):
        text = _re.sub(pattern, line, text, count=1)
    else:
        text = text.rstrip() + f"\n{line}\n"
    env_path.write_text(text, encoding="utf-8")


@app.get("/api/rcp/target-salary")
def get_rcp_target_salary() -> dict:
    return {
        "target_salary_vnd": settings.target_salary_vnd,
        "target_salary_vnd_fmt": _fmt_vnd(settings.target_salary_vnd),
    }


@app.put("/api/rcp/target-salary")
async def update_rcp_target_salary(request: Request) -> dict:
    if not _is_admin(request):
        raise HTTPException(status_code=403, detail="Chỉ admin mới có thể cập nhật mục tiêu RCP")

    raw_value = request.query_params.get("target_salary_vnd") or request.query_params.get("value")
    if raw_value is None:
        try:
            data = await request.json()
        except Exception:
            data = {}
        raw_value = data.get("target_salary_vnd", data.get("value"))

    try:
        value = int(str(raw_value).replace(".", "").replace(",", "").strip())
    except Exception as exc:
        raise HTTPException(status_code=422, detail="target_salary_vnd không hợp lệ") from exc
    if value <= 0:
        raise HTTPException(status_code=422, detail="target_salary_vnd phải lớn hơn 0")

    object.__setattr__(settings, "target_salary_vnd", value)
    _persist_target_salary_vnd(value)
    return {
        "ok": True,
        "target_salary_vnd": settings.target_salary_vnd,
        "target_salary_vnd_fmt": _fmt_vnd(settings.target_salary_vnd),
    }


@app.get("/", response_class=HTMLResponse)
def homepage(request: Request) -> HTMLResponse:
    # Department homepage (portal)
    return templates.TemplateResponse(
        "homepage.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "target_salary_vnd_fmt": _fmt_vnd(settings.target_salary_vnd),
            "now_year": datetime.utcnow().year,
            "active_nav": "homepage",
            "user": _current_user(request),
            "department_name": "Phòng Tổng hợp",
        },
    )


@app.get("/login", response_class=HTMLResponse)
def login_page(
    request: Request,
    next: str | None = Query(default=None),
    session: Session = Depends(get_session),
) -> HTMLResponse:
    # Ensure tables exist so login can work even on a fresh DB.
    create_db_and_tables()

    saved_next = request.session.get("post_login_next")  # type: ignore[attr-defined]
    next_url = next or saved_next or "/rcp"
    if not next_url.startswith("/") or next_url.startswith("//"):
        next_url = "/rcp"

    if _current_user(request):
        return RedirectResponse(url=next_url, status_code=303)

    return templates.TemplateResponse(
        "login_rcp.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "target_salary_vnd_fmt": _fmt_vnd(settings.target_salary_vnd),
            "next_url": next_url,
            "error": None,
        },
    )


@app.get("/rcp/login", response_class=HTMLResponse)
def rcp_login_page(
    request: Request,
    next: str | None = Query(default=None),
) -> RedirectResponse:
    return RedirectResponse(url=f"/login?next={quote(next or '/rcp')}", status_code=303)


@app.post("/login")
def login_submit(
    request: Request,
    ma_nv: str = Form(...),
    next: str | None = Query(default=None),
    session: Session = Depends(get_session),
):
    create_db_and_tables()
    saved_next = request.session.get("post_login_next")  # type: ignore[attr-defined]
    next_url = next or saved_next or "/"
    if not next_url.startswith("/") or next_url.startswith("//"):
        next_url = "/"

    code = (ma_nv or "").strip().upper()
    if not code:
        return templates.TemplateResponse(
            "login_rcp.html",
            {
                "request": request,
                "app_name": settings.app_name,
                "now_year": datetime.utcnow().year,
                "target_salary_vnd_fmt": _fmt_vnd(settings.target_salary_vnd),
                "next_url": next_url,
                "error": "Vui lòng nhập mã nhân viên.",
            },
            status_code=400,
        )

    employee = session.get(GeneralEmployee, code)
    if not employee:
        return templates.TemplateResponse(
            "login_rcp.html",
            {
                "request": request,
                "app_name": settings.app_name,
                "now_year": datetime.utcnow().year,
                "target_salary_vnd_fmt": _fmt_vnd(settings.target_salary_vnd),
                "next_url": next_url,
                "error": "Mã nhân viên không hợp lệ hoặc chưa được cấp quyền.",
            },
            status_code=401,
        )

    request.session["user"] = _employee_user_payload(employee)  # type: ignore[attr-defined]
    request.session.pop("post_login_next", None)  # type: ignore[attr-defined]

    return RedirectResponse(url=next_url, status_code=303)


@app.post("/rcp/login")
def rcp_login_submit(
    request: Request,
    ma_nv: str = Form(...),
    next: str | None = Query(default=None),
    session: Session = Depends(get_session),
):
    return login_submit(request=request, ma_nv=ma_nv, next=next, session=session)


@app.get("/logout")
def logout(request: Request, next: str | None = Query(default=None)) -> RedirectResponse:
    try:
        request.session.clear()  # type: ignore[attr-defined]
    except Exception:
        pass
    target = next or "/"
    return RedirectResponse(url=f"/login?next={quote(target)}", status_code=303)


@app.get("/rcp/logout")
def rcp_logout(request: Request) -> RedirectResponse:
    return logout(request)


@app.get("/rcp", response_class=HTMLResponse)
def rcp_home(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(
        "home_rcp.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "target_salary_vnd_fmt": _fmt_vnd(settings.target_salary_vnd),
            "now_year": datetime.utcnow().year,
            "active_nav": "rcp",
            "user": _current_user(request),
        },
    )


@app.get("/rcp/data", response_class=HTMLResponse)
def data_page(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(
        "data_rcp.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "target_salary_vnd_fmt": _fmt_vnd(settings.target_salary_vnd),
            "target_salary_vnd": settings.target_salary_vnd,
            "now_year": datetime.utcnow().year,
            "active_nav": "rcp_data",
            "user": _current_user(request),
        },
    )


@app.get("/rcp/dashboard", response_class=HTMLResponse)
def dashboard_hub_page(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(
        "hub_rcp.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "target_salary_vnd_fmt": _fmt_vnd(settings.target_salary_vnd),
            "wage_threshold_fmt": _fmt_vnd(settings.wage_threshold),
            "now_year": datetime.utcnow().year,
            "active_nav": "rcp_dashboard",
            "user": _current_user(request),
        },
    )


@app.get("/rcp/dashboard/demo", response_class=HTMLResponse)
def dashboard_demo_page(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(
        "dashboard_demo.html",
        {
            "request": request,
            "app_name": settings.app_name,
            # Mock scenario approved for the customer-sharing dashboard.
            "target_salary_vnd_fmt": _fmt_vnd(5_678_789),
            "now_year": datetime.utcnow().year,
            "active_nav": "rcp_dashboard",
            "demo_mode": True,
            "user": _current_user(request),
        },
    )


@app.get("/rcp/dashboard/rcp", response_class=HTMLResponse)
def dashboard_rcp_page(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(
        "dashboard_rcp.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "target_salary_vnd_fmt": _fmt_vnd(settings.target_salary_vnd),
            "now_year": datetime.utcnow().year,
            "active_nav": "rcp_dashboard",
            "target_salary_vnd": settings.target_salary_vnd,
            "user": _current_user(request),
        },
    )


@app.get("/rcp/dashboard/avg-salary", response_class=HTMLResponse)
def dashboard_avg_salary_page(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(
        "dashboard_avg_salary.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "wage_threshold": settings.wage_threshold,
            "wage_threshold_fmt": _fmt_vnd(settings.wage_threshold),
            "target_salary_vnd_fmt": _fmt_vnd(settings.target_salary_vnd),
            "now_year": datetime.utcnow().year,
            "active_nav": "rcp_dashboard",
            "user": _current_user(request),
        },
    )


@app.get("/rcp/dashboard/output-compare", response_class=HTMLResponse)
def dashboard_output_compare_page(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(
        "dashboard_output_compare.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "target_salary_vnd_fmt": _fmt_vnd(settings.target_salary_vnd),
            "now_year": datetime.utcnow().year,
            "active_nav": "rcp_dashboard",
            "user": _current_user(request),
        },
    )


@app.get("/rcp/preview/below-target", response_class=HTMLResponse)
def preview_below_target_page(
    request: Request,
    year: int = Query(..., ge=2000, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    view: str = Query("month", pattern="^(month|year_avg|year_sum)$"),
    group_name: str | None = Query(None),
    co_so: str | None = Query(None),
    don_vi: str | None = Query(None),
    department: str | None = Query(None),
    exclude_don_vi: str | None = Query(None, description="CSV, exact match"),
    exclude_department: str | None = Query(None, description="CSV, exact match"),
    hanging_only: bool = Query(False),
    target: int | None = Query(None, ge=1, le=1_000_000_000, description="Mục tiêu lương (VND); bỏ trống = mục tiêu đã lưu"),
    session: Session = Depends(get_session),
) -> HTMLResponse:
    """
    A print-friendly, continuous preview (PDF-like) of employees below target.
    Intended to be opened from the dashboard modal via "Xem đầy đủ".
    """
    target_vnd = _resolve_target(target)
    _ensure_no_active_ingest(session)
    if view in ("year_avg", "year_sum"):
        month = None
    elif month is None:
        raise HTTPException(status_code=400, detail="month is required when view=month")

    max_rows = int(settings.preview_max_rows or 20000)
    dept_lc = func.lower(PayrollRow.department)
    ex_dv = _split_multi(exclude_don_vi)
    ex_dep = _split_multi(exclude_department)

    def _common_filters(q):
        q = q.where(~(dept_lc.like("%lãnh đạo%") | dept_lc.like("%lanh dao%")))
        q = _apply_hanging_only(q, hanging_only=hanging_only)
        q = _apply_csv_in(q, PayrollRow.group_name, group_name)
        if co_so:
            q = q.where(PayrollRow.co_so == co_so)
        q = _apply_csv_in(q, PayrollRow.don_vi, don_vi)
        q = _apply_csv_in(q, PayrollRow.department, department)
        if ex_dv:
            q = q.where(~func.trim(PayrollRow.don_vi).in_(ex_dv))
        if ex_dep:
            q = q.where(~func.trim(PayrollRow.department).in_(ex_dep))
        return q

    rows: list[EmployeeBelowTargetItem] = []
    total = 0
    truncated = False

    if month is not None:
        base = select(func.count()).select_from(PayrollRow).where(
            PayrollRow.year == year,
            PayrollRow.month == month,
            PayrollRow.metric_vnd < target_vnd,
        )
        base = _common_filters(base)
        total = int(session.exec(base).one() or 0)

        q = (
            select(
                PayrollRow.manv,
                PayrollRow.full_name,
                PayrollRow.don_vi,
                PayrollRow.department,
                PayrollRow.metric_vnd,
            )
            .where(
                PayrollRow.year == year,
                PayrollRow.month == month,
                PayrollRow.metric_vnd < target_vnd,
            )
        )
        q = _common_filters(q)
        q = q.order_by(PayrollRow.metric_vnd.asc(), PayrollRow.full_name.asc()).limit(max_rows + 1)
        raw = session.exec(q).all()
        if len(raw) > max_rows:
            truncated = True
            raw = raw[:max_rows]
        rows = [
            EmployeeBelowTargetItem(
                manv=str(r.manv or ""),
                full_name=str(r.full_name or ""),
                don_vi=str(r.don_vi or ""),
                department=str(r.department or ""),
                month=int(month or 0),
                metric_vnd=int(r.metric_vnd or 0),
            )
            for r in raw
        ]
    elif view == "year_avg":
        grouped = (
            select(
                PayrollRow.manv.label("manv"),
                func.max(PayrollRow.full_name).label("full_name"),
                func.max(PayrollRow.don_vi).label("don_vi"),
                func.max(PayrollRow.department).label("department"),
                func.avg(PayrollRow.metric_vnd).label("avg_vnd"),
            )
            .where(PayrollRow.year == year)
        )
        grouped = _common_filters(grouped)
        grouped = grouped.group_by(PayrollRow.manv).having(func.avg(PayrollRow.metric_vnd) < target_vnd)
        subq = grouped.subquery()
        total = int(session.exec(select(func.count()).select_from(subq)).one() or 0)

        page = session.exec(
            select(subq.c.manv, subq.c.full_name, subq.c.don_vi, subq.c.department, subq.c.avg_vnd)
            .order_by(subq.c.avg_vnd.asc(), subq.c.full_name.asc())
            .limit(max_rows + 1)
        ).all()
        if len(page) > max_rows:
            truncated = True
            page = page[:max_rows]
        rows = [
            EmployeeBelowTargetItem(
                manv=str(r.manv or ""),
                full_name=str(r.full_name or ""),
                don_vi=str(r.don_vi or ""),
                department=str(r.department or ""),
                month=None,
                metric_vnd=int(round(float(r.avg_vnd or 0.0))),
            )
            for r in page
        ]
    else:
        q = (
            select(
                PayrollRow.manv,
                PayrollRow.full_name,
                PayrollRow.don_vi,
                PayrollRow.department,
                PayrollRow.month,
                PayrollRow.metric_vnd,
            )
            .where(PayrollRow.year == year, PayrollRow.metric_vnd < target_vnd)
        )
        q = _common_filters(q)
        total = int(session.exec(select(func.count()).select_from(q.subquery())).one() or 0)
        raw = session.exec(
            q.order_by(PayrollRow.month.asc(), PayrollRow.metric_vnd.asc(), PayrollRow.full_name.asc()).limit(max_rows + 1)
        ).all()
        if len(raw) > max_rows:
            truncated = True
            raw = raw[:max_rows]
        rows = [
            EmployeeBelowTargetItem(
                manv=str(r.manv or ""),
                full_name=str(r.full_name or ""),
                don_vi=str(r.don_vi or ""),
                department=str(r.department or ""),
                month=int(r.month or 0) if r.month is not None else None,
                metric_vnd=int(r.metric_vnd or 0),
            )
            for r in raw
        ]

    def _scope_hint() -> str:
        if month is not None:
            return f"tháng {month}/{year}"
        if view == "year_sum":
            return f"năm {year} (tổng các tháng)"
        return f"năm {year} (bình quân theo nhân sự)"

    return templates.TemplateResponse(
        "preview_below_target.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "year": year,
            "month": month,
            "target_salary_vnd": target_vnd,
            "target_salary_vnd_fmt": _fmt_vnd(target_vnd),
            "scope_hint": _scope_hint(),
            "filters": {
                "view": view,
                "group_name": group_name,
                "co_so": co_so,
                "don_vi": don_vi,
                "department": department,
                "hanging_only": hanging_only,
                "exclude_don_vi": exclude_don_vi,
                "exclude_department": exclude_department,
            },
            "total": total,
            "shown": len(rows),
            "truncated": truncated,
            "max_rows": max_rows,
            "rows": rows,
            "user": _current_user(request),
        },
    )


@app.get("/internal-audit", response_class=HTMLResponse)
def internal_audit_home(
    request: Request,
) -> HTMLResponse:
    return templates.TemplateResponse(
        "home_internal.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "user": _current_user(request),
        },
    )


@app.get("/internal-audit/pccc", response_class=HTMLResponse)
@app.get("/internal-audit/pccc/{drill_id}", response_class=HTMLResponse)
def pccc_page(request: Request, drill_id: int | None = None) -> HTMLResponse:
    user = _current_user(request) or {}
    return templates.TemplateResponse(
        "pccc.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "user": user,
            "is_admin": _is_admin(request),
            "drill_id": drill_id,
        },
    )


@app.get("/internal-audit/ewb-guide", response_class=HTMLResponse)
def ewb_guide(
    request: Request,
) -> HTMLResponse:
    return templates.TemplateResponse(
        "ewb_guide.html",
        {"request": request},
    )


@app.get("/internal-audit/5s", response_class=HTMLResponse)
def five_s_admin(
    request: Request,
    page: int = Query(default=1),
    ket_luan: str = Query(default=""),
    don_vi_id: int = Query(default=0),
    session: Session = Depends(get_session),
) -> HTMLResponse:
    create_db_and_tables()
    PAGE_SIZE = 20
    user = _current_user(request)
    visible_bp_ids = _audit_visible_bo_phan_ids(user, session)

    all_phieus_q = select(AuditPhieuKiemTra)
    if visible_bp_ids is not None:
        if visible_bp_ids:
            all_phieus_q = all_phieus_q.where(AuditPhieuKiemTra.bo_phan_id.in_(list(visible_bp_ids)))
        else:
            all_phieus_q = all_phieus_q.where(AuditPhieuKiemTra.id == -1)
    all_phieus = session.exec(all_phieus_q).all()
    tong_phieu = len(all_phieus)
    diem_tb = round(sum(p.ty_le or 0 for p in all_phieus) / tong_phieu * 100, 1) if tong_phieu else 0.0
    dat_count = sum(1 for p in all_phieus if p.ket_luan in ("Tốt", "Đạt"))
    can_ci = sum(1 for p in all_phieus if p.ket_luan == "Cần cải thiện")
    khong_dat = sum(1 for p in all_phieus if p.ket_luan == "Không đạt")

    q = select(AuditPhieuKiemTra).order_by(AuditPhieuKiemTra.created_at.desc())
    if visible_bp_ids is not None:
        if visible_bp_ids:
            q = q.where(AuditPhieuKiemTra.bo_phan_id.in_(list(visible_bp_ids)))
        else:
            q = q.where(AuditPhieuKiemTra.id == -1)
    if ket_luan:
        if ket_luan == "Đạt":
            q = q.where(AuditPhieuKiemTra.ket_luan.in_(["Tốt", "Đạt"]))
        else:
            q = q.where(AuditPhieuKiemTra.ket_luan == ket_luan)
    phieus = session.exec(q).all()

    if don_vi_id:
        bp_ids = {bp.id for bp in session.exec(
            select(AuditBoPhan).where(AuditBoPhan.don_vi_id == don_vi_id)
        ).all()}
        phieus = [p for p in phieus if p.bo_phan_id in bp_ids]

    total_rows = len(phieus)
    total_pages = max(1, (total_rows + PAGE_SIZE - 1) // PAGE_SIZE)
    page = max(1, min(page, total_pages))
    phieus_page = phieus[(page - 1) * PAGE_SIZE: page * PAGE_SIZE]

    bp_cache: dict = {}
    dv_cache: dict = {}

    def _get_bp(bp_id):
        if bp_id not in bp_cache:
            bp_cache[bp_id] = session.get(AuditBoPhan, bp_id)
        return bp_cache[bp_id]

    def _get_dv(dv_id):
        if dv_id not in dv_cache:
            dv_cache[dv_id] = session.get(AuditDonVi, dv_id)
        return dv_cache[dv_id]

    loai_labels = {"5S": "5S", "TRUC_QUAN": "Trực quan", "DAY_DU": "Đầy đủ"}
    rows = []
    for p in phieus_page:
        bp = _get_bp(p.bo_phan_id)
        dv = _get_dv(bp.don_vi_id) if bp else None
        dot = session.get(AuditDotKiemTra, p.dot_id) if p.dot_id else None
        rows.append({
            "id": p.id,
            "bo_phan_ten": bp.ten if bp else "",
            "don_vi_ten": dv.ten if dv else "",
            "don_vi_ma": dv.ma if dv else "",
            "loai": p.loai,
            "loai_label": loai_labels.get(p.loai, p.loai),
            "ty_le_pct": round((p.ty_le or 0) * 100, 1),
            "ket_luan": p.ket_luan or "—",
            "ngay": p.created_at.strftime("%d/%m/%Y") if p.created_at else "",
            "ky": dot.ky if dot else "",
            "nguoi_kiem_tra": p.nguoi_kiem_tra or "",
        })

    visible_don_vi_ids = _audit_visible_don_vi_ids(user, session)
    don_vi_q = select(AuditDonVi).order_by(AuditDonVi.id)
    if visible_don_vi_ids is not None:
        if visible_don_vi_ids:
            don_vi_q = don_vi_q.where(AuditDonVi.id.in_(list(visible_don_vi_ids)))
        else:
            don_vi_q = don_vi_q.where(AuditDonVi.id == -1)
    don_vi_list = session.exec(don_vi_q).all()

    return templates.TemplateResponse(
        "5s_admin.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "user": user,
            "stats": {
                "tong_phieu": tong_phieu,
                "diem_tb": diem_tb,
                "dat": dat_count,
                "can_cai_thien": can_ci,
                "khong_dat": khong_dat,
            },
            "rows": rows,
            "don_vi_list": [{"id": dv.id, "ma": dv.ma, "ten": dv.ten} for dv in don_vi_list],
            "filter": {"ket_luan": ket_luan, "don_vi_id": don_vi_id},
            "pagination": {"page": page, "total_pages": total_pages, "total_rows": total_rows},
        },
    )

@app.delete("/api/audit/5s/phieu/{phieu_id}")
def delete_audit_phieu(
    request: Request,
    phieu_id: int,
    session: Session = Depends(get_session),
):
    if not _is_admin(request):
        raise HTTPException(status_code=403, detail="Only admin can delete audit results")

    create_db_and_tables()
    phieu = session.get(AuditPhieuKiemTra, phieu_id)
    if not phieu:
        raise HTTPException(status_code=404, detail="Phieu khong ton tai")

    session.exec(delete(AuditHdkp).where(AuditHdkp.phieu_id == phieu_id))
    session.exec(delete(AuditChiTietDiem).where(AuditChiTietDiem.phieu_id == phieu_id))
    session.delete(phieu)
    session.commit()

    note_image_dir = static_dir / "audit_notes" / str(phieu_id)
    if note_image_dir.exists() and note_image_dir.is_dir():
        shutil.rmtree(note_image_dir)

    return {"ok": True, "deleted_id": phieu_id}

_LOAI_LABEL = {"5S": "5S", "TRUC_QUAN": "Trực quan", "DAY_DU": "Đầy đủ"}
_AUDIT_NOTE_IMAGE_EXTS = {".jpg", ".jpeg", ".png", ".webp", ".gif"}


def _audit_note_image_urls(raw: str | None) -> list[str]:
    if not raw:
        return []
    try:
        data = json.loads(raw)
    except json.JSONDecodeError:
        return []
    return [str(url) for url in data if str(url).startswith("/static/audit_notes/")]


async def _save_audit_note_images(
    phieu_id: int,
    tieu_chi_id: int,
    files: list,
    max_files: int = 10,
) -> list[str]:
    if not files or max_files <= 0:
        return []
    upload_dir = static_dir / "audit_notes" / str(phieu_id)
    upload_dir.mkdir(parents=True, exist_ok=True)
    saved: list[str] = []
    for file in files[:max_files]:
        suffix = Path(file.filename or "").suffix.lower()
        if suffix not in _AUDIT_NOTE_IMAGE_EXTS:
            continue
        content_type = (getattr(file, "content_type", "") or "").lower()
        if content_type and not content_type.startswith("image/"):
            continue
        data = await file.read()
        if not data or len(data) > 8 * 1024 * 1024:
            continue
        filename = f"tc_{tieu_chi_id}_{uuid4().hex}{suffix}"
        dest = upload_dir / filename
        dest.write_bytes(data)
        saved.append(f"/static/audit_notes/{phieu_id}/{filename}")
    return saved


def _ia_note_image_urls(raw: str | None) -> list[str]:
    """Return trusted IA image URLs, including the legacy shared location."""
    if not raw:
        return []
    try:
        data = json.loads(raw)
    except (json.JSONDecodeError, TypeError):
        return []
    allowed_prefixes = ("/static/ia_notes/", "/static/audit_notes/")
    return [str(url) for url in data if str(url).startswith(allowed_prefixes)]


async def _save_ia_note_images(
    phieu_id: int,
    tieu_chi_id: int,
    files: list,
) -> list[str]:
    """Validate and store IA evidence separately from 5S audit images."""
    if not files:
        return []
    upload_dir = static_dir / "ia_notes" / str(phieu_id)
    upload_dir.mkdir(parents=True, exist_ok=True)
    saved: list[str] = []
    for file in files:
        suffix = Path(file.filename or "").suffix.lower()
        if suffix not in _AUDIT_NOTE_IMAGE_EXTS:
            continue
        content_type = (getattr(file, "content_type", "") or "").lower()
        if content_type and not content_type.startswith("image/"):
            continue
        data = await file.read()
        if not data or len(data) > 8 * 1024 * 1024:
            continue
        filename = f"tc_{tieu_chi_id}_{uuid4().hex}{suffix}"
        dest = upload_dir / filename
        dest.write_bytes(data)
        saved.append(f"/static/ia_notes/{phieu_id}/{filename}")
    return saved


def _delete_audit_note_files(urls: list[str]) -> None:
    bases = [(static_dir / folder).resolve() for folder in ("audit_notes", "ia_notes")]
    for url in urls:
        if not url.startswith(("/static/audit_notes/", "/static/ia_notes/")):
            continue
        rel = url.removeprefix("/static/")
        path = (static_dir / rel).resolve()
        if not any(path.is_relative_to(base) for base in bases):
            continue
        if path.exists() and path.is_file():
            path.unlink()


_HDKP_EVIDENCE_MAX_FILES = 10
_HDKP_EVIDENCE_MAX_BYTES = 8 * 1024 * 1024


async def _update_hdkp_evidence(
    session: Session,
    record: AuditHdkp | IaCap,
    folder: str,
    keep_images: str,
    files: list[UploadFile],
) -> list[str]:
    """Replace the evidence photos of one HĐKP. Rejects bad files instead of silently dropping them."""
    current = _ia_note_image_urls(record.hinh_anh_minh_chung)
    try:
        requested = json.loads(keep_images or "[]")
    except json.JSONDecodeError:
        requested = None
    if not isinstance(requested, list):
        raise HTTPException(status_code=422, detail="Danh sách ảnh giữ lại không hợp lệ.")
    kept = [url for url in current if url in requested]

    if len(kept) + len(files) > _HDKP_EVIDENCE_MAX_FILES:
        raise HTTPException(
            status_code=422, detail=f"Chỉ lưu được tối đa {_HDKP_EVIDENCE_MAX_FILES} ảnh minh chứng."
        )

    # Validate every file before writing any of them.
    pending: list[tuple[str, bytes]] = []
    for file in files:
        name = file.filename or "ảnh"
        suffix = Path(name).suffix.lower()
        content_type = (file.content_type or "").lower()
        if suffix not in _AUDIT_NOTE_IMAGE_EXTS or (content_type and not content_type.startswith("image/")):
            raise HTTPException(status_code=422, detail=f"{name}: chỉ nhận ảnh JPG, PNG, WEBP, GIF.")
        data = await file.read()
        if not data:
            raise HTTPException(status_code=422, detail=f"{name}: file ảnh bị rỗng.")
        if len(data) > _HDKP_EVIDENCE_MAX_BYTES:
            raise HTTPException(status_code=422, detail=f"{name}: ảnh lớn hơn 8 MB.")
        pending.append((f"cap_{record.id}_{uuid4().hex}{suffix}", data))

    # Same per-phieu folder as the note photos, so deleting a phieu removes these too.
    upload_dir = static_dir / folder / str(record.phieu_id)
    if pending:
        upload_dir.mkdir(parents=True, exist_ok=True)
    added: list[str] = []
    for filename, data in pending:
        (upload_dir / filename).write_bytes(data)
        added.append(f"/static/{folder}/{record.phieu_id}/{filename}")

    final = kept + added
    record.hinh_anh_minh_chung = json.dumps(final, ensure_ascii=False) if final else None
    session.add(record)
    try:
        session.commit()
    except Exception:
        _delete_audit_note_files(added)
        raise
    _delete_audit_note_files([url for url in current if url not in kept])
    return final


def _require_visible_phieu(
    request: Request, session: Session, phieu: AuditPhieuKiemTra | IaPhieuKiemTra | None,
) -> None:
    """403 unless the current user may work on the đơn vị that owns this phieu."""
    bo_phan = session.get(AuditBoPhan, phieu.bo_phan_id) if phieu else None
    visible_don_vi_ids = _audit_visible_don_vi_ids(_current_user(request), session)
    if visible_don_vi_ids is not None and (not bo_phan or bo_phan.don_vi_id not in visible_don_vi_ids):
        raise HTTPException(status_code=403, detail="Bạn không có quyền cập nhật HĐKP của đơn vị này.")

@app.get("/internal-audit/5s/hdkp", response_class=HTMLResponse)
def five_s_hdkp(
    request: Request,
    session: Session = Depends(get_session),
    don_vi_id: str = "",
    bo_phan_id: str = "",
    tinh_trang: str = "",
) -> HTMLResponse:
    create_db_and_tables()
    user = _current_user(request)
    if not user:
        return RedirectResponse(url="/login?next=/internal-audit/5s/hdkp", status_code=303)

    from sqlalchemy import text as _text

    visible_don_vi_ids = _audit_visible_don_vi_ids(user, session)
    where_clauses = ["cd.diem = 0"]
    params: dict = {}
    if visible_don_vi_ids is not None:
        if visible_don_vi_ids:
            where_clauses.append("dv.id = ANY(:visible_don_vi_ids)")
            params["visible_don_vi_ids"] = list(visible_don_vi_ids)
        else:
            where_clauses.append("1 = 0")
    if bo_phan_id:
        where_clauses.append("bp.id = :bo_phan_id")
        params["bo_phan_id"] = int(bo_phan_id)
    elif don_vi_id:
        where_clauses.append("dv.id = :don_vi_id")
        params["don_vi_id"] = int(don_vi_id)
    if tinh_trang:
        if tinh_trang == "Chưa tiếp nhận":
            where_clauses.append("(h.tinh_trang IS NULL OR h.tinh_trang = 'Chưa tiếp nhận')")
        else:
            where_clauses.append("h.tinh_trang = :tinh_trang")
            params["tinh_trang"] = tinh_trang

    where_sql = " AND ".join(where_clauses)
    rows = session.execute(_text(f"""
        SELECT
            cd.id                                               AS chi_tiet_diem_id,
            cd.phieu_id,
            COALESCE(p.completed_at, p.created_at)::date       AS phieu_ngay,
            bp.ten                                              AS bo_phan_ten,
            dv.ten                                              AS don_vi_ten,
            dv.ma                                               AS don_vi_ma,
            dv.id                                               AS don_vi_id,
            lv.loai                                             AS loai,
            tc.noi_dung                                         AS tieu_chi_noi_dung,
            COALESCE(cd.ghi_chu, '')                            AS ghi_chu,
            cd.hinh_anh                                         AS hinh_anh,
            b.ten_goi                                           AS bien_ten,
            h.id                                                AS hdkp_id,
            COALESCE(h.hanh_dong_kp, '')                        AS hanh_dong_kp,
            COALESCE(h.nguoi_thuc_hien, '')                     AS nguoi_thuc_hien,
            h.thoi_han,
            COALESCE(h.tinh_trang, 'Chưa tiếp nhận')            AS tinh_trang,
            COALESCE(h.created_by, '')                          AS created_by,
            COALESCE(h.updated_by, '')                          AS updated_by,
            h.updated_at                                        AS hdkp_updated_at,
            h.hinh_anh_minh_chung                               AS hinh_anh_minh_chung
        FROM audit_5s_chi_tiet_diem  cd
        JOIN audit_5s_phieu_kiem_tra p  ON p.id  = cd.phieu_id
        JOIN audit_5s_bo_phan        bp ON bp.id = p.bo_phan_id
        JOIN audit_5s_don_vi         dv ON dv.id = bp.don_vi_id
        JOIN audit_5s_tieu_chi       tc ON tc.id = cd.tieu_chi_id
        JOIN audit_5s_linh_vuc       lv ON lv.id = tc.linh_vuc_id
        LEFT JOIN audit_5s_bien      b  ON b.id  = tc.bien_id
        LEFT JOIN audit_5s_hdkp      h  ON h.chi_tiet_diem_id = cd.id
        WHERE {where_sql}
        ORDER BY phieu_ngay DESC, bp.ten, cd.id
    """), params).mappings().fetchall()

    items = []
    for r in rows:
        items.append({
            "id":                 r["chi_tiet_diem_id"],
            "phieu_id":           r["phieu_id"],
            "phieu_ngay":         r["phieu_ngay"].strftime("%d/%m/%Y") if r["phieu_ngay"] else "",
            "bo_phan_ten":        r["bo_phan_ten"],
            "don_vi_ten":         r["don_vi_ten"],
            "don_vi_ma":          r["don_vi_ma"],
            "loai":               r["loai"],
            "loai_label":         _LOAI_LABEL.get(r["loai"], r["loai"]),
            "tieu_chi_noi_dung":  r["tieu_chi_noi_dung"],
            "ghi_chu":             r["ghi_chu"],
            "hinh_anh":            _audit_note_image_urls(r["hinh_anh"]),
            "minh_chung":         _ia_note_image_urls(r["hinh_anh_minh_chung"]),
            "bien_ten":           r["bien_ten"] or "",
            "hanh_dong_kp":       r["hanh_dong_kp"],
            "nguoi_thuc_hien":    r["nguoi_thuc_hien"],
            "thoi_han":           r["thoi_han"].isoformat() if r["thoi_han"] else "",
            "tinh_trang":         r["tinh_trang"],
            "created_by":          r["created_by"],
            "updated_by":          r["updated_by"],
            "hdkp_updated_at":      r["hdkp_updated_at"].strftime("%d/%m/%Y %H:%M") if r["hdkp_updated_at"] else "",
        })

    # Stats (over full unfiltered set for sidebar counts)
    stats_where = ["cd.diem = 0"]
    stats_params: dict = {}
    if visible_don_vi_ids is not None:
        if visible_don_vi_ids:
            stats_where.append("dv.id = ANY(:visible_don_vi_ids)")
            stats_params["visible_don_vi_ids"] = list(visible_don_vi_ids)
        else:
            stats_where.append("1 = 0")
    stats_where_sql = " AND ".join(stats_where)
    all_rows = session.execute(_text("""
        SELECT COALESCE(h.tinh_trang, 'Chưa tiếp nhận') AS ts
        FROM audit_5s_chi_tiet_diem cd
        JOIN audit_5s_phieu_kiem_tra p ON p.id = cd.phieu_id
        JOIN audit_5s_bo_phan bp ON bp.id = p.bo_phan_id
        JOIN audit_5s_don_vi dv ON dv.id = bp.don_vi_id
        LEFT JOIN audit_5s_hdkp h ON h.chi_tiet_diem_id = cd.id
        WHERE """ + stats_where_sql + """
    """), stats_params).mappings().fetchall()
    chua = sum(1 for r in all_rows if r["ts"] == "Chưa tiếp nhận")
    dang  = sum(1 for r in all_rows if r["ts"] == "Đang thực hiện")
    xong  = sum(1 for r in all_rows if r["ts"] == "Hoàn thành")
    total = len(all_rows)
    pct   = round(xong / total * 100) if total else 0

    don_vi_q = select(AuditDonVi).order_by(AuditDonVi.ma)
    if visible_don_vi_ids is not None:
        if visible_don_vi_ids:
            don_vi_q = don_vi_q.where(AuditDonVi.id.in_(list(visible_don_vi_ids)))
        else:
            don_vi_q = don_vi_q.where(AuditDonVi.id == -1)
    don_vi_list = session.exec(don_vi_q).all()
    bo_phan_list = (
        session.exec(
            select(AuditBoPhan)
            .where(AuditBoPhan.don_vi_id == int(don_vi_id))
            .order_by(AuditBoPhan.ten)
        ).all()
        if don_vi_id and (visible_don_vi_ids is None or int(don_vi_id) in visible_don_vi_ids) else []
    )
    all_bp_q = select(AuditBoPhan).order_by(AuditBoPhan.ten)
    if visible_don_vi_ids is not None:
        if visible_don_vi_ids:
            all_bp_q = all_bp_q.where(AuditBoPhan.don_vi_id.in_(list(visible_don_vi_ids)))
        else:
            all_bp_q = all_bp_q.where(AuditBoPhan.id == -1)
    all_bp = session.exec(all_bp_q).all()
    don_vi_with_bp = [
        {
            "id": dv.id,
            "ma": dv.ma,
            "bo_phan": [{"id": bp.id, "ten": bp.ten} for bp in all_bp if bp.don_vi_id == dv.id],
        }
        for dv in don_vi_list
    ]
    return templates.TemplateResponse("5s_hdkp.html", {
        "request":        request,
        "user":           user,
        "items":          items,
        "stats":          {"chua_xu_ly": chua, "dang_xu_ly": dang, "hoan_thanh": xong, "hoan_thanh_pct": pct},
        "don_vi_list":    don_vi_list,
        "don_vi_with_bp": don_vi_with_bp,
        "bo_phan_list": bo_phan_list,
        "filter":       {"don_vi_id": don_vi_id, "bo_phan_id": bo_phan_id, "tinh_trang": tinh_trang},
    })


@app.post("/api/audit/5s/access-users")
def upsert_access_user(request: Request, payload: dict, session: Session = Depends(get_session)):
    if not _is_admin(request):
        raise HTTPException(status_code=403, detail="Chỉ admin mới có thể thêm user phân công")

    ma_nv = str(payload.get("ma_nv") or "").strip().upper()
    if not ma_nv:
        raise HTTPException(status_code=422, detail="ma_nv required")
    if len(ma_nv) > 16:
        raise HTTPException(status_code=422, detail="Mã nhân viên tối đa 16 ký tự")

    role = _normalize_role(payload.get("role"))
    if role not in {"user", "admin"}:
        raise HTTPException(status_code=422, detail="role must be user or admin")

    email = None
    if "email" in payload:
        email = str(payload.get("email") or "").strip()
        if len(email) > 254 or (email and not _re.fullmatch(r"[^\s@]+@[^\s@]+", email)):
            raise HTTPException(status_code=422, detail="Email không hợp lệ")

    station_raw = payload.get("station")
    if isinstance(station_raw, list):
        station = [str(item).strip() for item in station_raw if str(item).strip()]
    else:
        station_text = str(station_raw or "").strip()
        station = [item.strip() for item in station_text.split(",") if item.strip()]

    employee = session.get(GeneralEmployee, ma_nv)
    created = employee is None
    if not employee:
        employee = GeneralEmployee(ma_nv=ma_nv)

    employee.ho_ten = str(payload.get("ho_ten") or "").strip()
    if email is not None:
        employee.email = email
    employee.chuc_vu = str(payload.get("chuc_vu") or "").strip()
    employee.don_vi = str(payload.get("don_vi") or "").strip()
    employee.bo_phan = str(payload.get("bo_phan") or "").strip()
    employee.role = role
    employee.station = station
    session.add(employee)
    session.commit()

    return {
        "ok": True,
        "created": created,
        "user": {
            "ma_nv": employee.ma_nv,
            "ho_ten": employee.ho_ten,
            "chuc_vu": employee.chuc_vu,
            "don_vi": employee.don_vi,
            "bo_phan": employee.bo_phan,
            "role": _normalize_role(employee.role),
            "station": employee.station or [],
            "email": employee.email,
        },
    }


@app.put("/api/audit/5s/reminder-settings")
def update_reminder_settings(request: Request, payload: dict, session: Session = Depends(get_session)):
    if not _is_admin(request):
        raise HTTPException(status_code=403, detail="Chỉ admin mới có thể cập nhật lịch nhắc email")

    enabled = payload.get("enabled")
    if not isinstance(enabled, bool):
        raise HTTPException(status_code=422, detail="enabled phải là true hoặc false")
    frequency = str(payload.get("frequency") or "").strip().lower()
    if frequency not in {"daily", "weekly"}:
        raise HTTPException(status_code=422, detail="Tần suất phải là daily hoặc weekly")
    try:
        weekday = int(payload.get("weekday", 0))
    except (TypeError, ValueError):
        raise HTTPException(status_code=422, detail="Thứ trong tuần không hợp lệ")
    if weekday not in range(7):
        raise HTTPException(status_code=422, detail="Thứ trong tuần không hợp lệ")
    send_time = str(payload.get("send_time") or "").strip()
    if not _re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", send_time):
        raise HTTPException(status_code=422, detail="Giờ gửi phải có định dạng HH:MM")
    timezone_name = str(payload.get("timezone") or "Asia/Bangkok").strip()
    if timezone_name != "Asia/Bangkok":
        raise HTTPException(status_code=422, detail="Hiện hệ thống chỉ hỗ trợ múi giờ Asia/Bangkok")

    from app.audit_reminders import get_reminder_setting, reminder_setting_payload, smtp_is_configured
    if enabled and not smtp_is_configured():
        raise HTTPException(status_code=422, detail="Chưa cấu hình đầy đủ SMTP trong .env")
    reminder_setting = get_reminder_setting(session)
    reminder_setting.enabled = enabled
    reminder_setting.frequency = frequency
    reminder_setting.weekday = weekday
    reminder_setting.send_time = send_time
    reminder_setting.timezone = timezone_name
    user = _current_user(request) or {}
    reminder_setting.updated_by = str(user.get("ma_nv") or "").strip().upper()
    reminder_setting.updated_at = datetime.utcnow()
    session.add(reminder_setting)
    session.commit()
    session.refresh(reminder_setting)
    return {"ok": True, "settings": reminder_setting_payload(reminder_setting)}


@app.post("/api/audit/5s/reminder-send-now")
def send_reminders_now(request: Request):
    if not _is_admin(request):
        raise HTTPException(status_code=403, detail="Chỉ admin mới có thể gửi email nhắc ngay")
    from app.audit_reminders import run_audit_reminders
    try:
        return {"ok": True, **run_audit_reminders()}
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    except Exception:
        raise HTTPException(status_code=502, detail="Không thể gửi email nhắc; kiểm tra cấu hình SMTP")


@app.post("/api/audit/5s/reminder-test")
def send_reminder_test(request: Request, payload: dict):
    if not _is_admin(request):
        raise HTTPException(status_code=403, detail="Chỉ admin mới có thể gửi email test")
    test_email = str(payload.get("email") or "").strip()
    unit_code = str(payload.get("unit_code") or "P.KDXNK").strip().upper()
    from app.audit_reminders import send_test_reminder
    try:
        return send_test_reminder(test_email, unit_code=unit_code)
    except ValueError as exc:
        raise HTTPException(status_code=422, detail=str(exc))
    except RuntimeError as exc:
        raise HTTPException(status_code=503, detail=str(exc))
    except Exception:
        raise HTTPException(status_code=502, detail="Không thể gửi email test; kiểm tra cấu hình SMTP")


@app.patch("/api/audit/5s/hdkp")
def upsert_hdkp(request: Request, payload: dict, session: Session = Depends(get_session)):
    """Upsert HĐKP record for a zero-score criterion. key = chi_tiet_diem_id."""
    from sqlalchemy import text as _text
    from datetime import date as _date

    cid = int(payload.get("chi_tiet_diem_id", 0))
    if not cid:
        raise HTTPException(status_code=422, detail="chi_tiet_diem_id required")

    # Resolve phieu_id + tieu_chi_id for the new row
    ref = session.execute(
        _text("""
            SELECT cd.phieu_id, cd.tieu_chi_id, dv.id AS don_vi_id
            FROM audit_5s_chi_tiet_diem cd
            JOIN audit_5s_phieu_kiem_tra p ON p.id = cd.phieu_id
            JOIN audit_5s_bo_phan bp ON bp.id = p.bo_phan_id
            JOIN audit_5s_don_vi dv ON dv.id = bp.don_vi_id
            WHERE cd.id = :id
        """),
        {"id": cid},
    ).mappings().fetchone()
    if not ref:
        raise HTTPException(status_code=404, detail="chi_tiet_diem not found")
    visible_don_vi_ids = _audit_visible_don_vi_ids(_current_user(request), session)
    if visible_don_vi_ids is not None and ref["don_vi_id"] not in visible_don_vi_ids:
        raise HTTPException(status_code=403, detail="Not allowed for this don_vi")
    user = _current_user(request) or {}
    actor_ma_nv = str(user.get("ma_nv") or "").strip().upper()

    thoi_han_val = payload.get("thoi_han") or None
    if thoi_han_val:
        try:
            thoi_han_val = _date.fromisoformat(thoi_han_val)
        except ValueError:
            thoi_han_val = None

    session.execute(_text("""
        INSERT INTO audit_5s_hdkp
            (chi_tiet_diem_id, phieu_id, tieu_chi_id,
             hanh_dong_kp, nguoi_thuc_hien, thoi_han, tinh_trang,
             created_by, updated_by, created_at, updated_at)
        VALUES
            (:cid, :pid, :tid,
             :hd, :ntt, :thn, :tt,
             :actor, :actor, NOW(), NOW())
        ON CONFLICT (chi_tiet_diem_id) DO UPDATE SET
            hanh_dong_kp    = COALESCE(NULLIF(:hd,  ''), audit_5s_hdkp.hanh_dong_kp),
            nguoi_thuc_hien = COALESCE(NULLIF(:ntt, ''), audit_5s_hdkp.nguoi_thuc_hien),
            thoi_han        = CASE WHEN :thn IS NOT NULL THEN :thn ELSE audit_5s_hdkp.thoi_han END,
            tinh_trang      = COALESCE(NULLIF(:tt,  ''), audit_5s_hdkp.tinh_trang),
            created_by      = COALESCE(NULLIF(audit_5s_hdkp.created_by, ''), NULLIF(:actor, ''), audit_5s_hdkp.created_by),
            updated_by      = COALESCE(NULLIF(:actor, ''), audit_5s_hdkp.updated_by),
            updated_at      = NOW()
    """), {
        "cid": cid,
        "pid": ref["phieu_id"],
        "tid": ref["tieu_chi_id"],
        "hd":  payload.get("hanh_dong_kp", ""),
        "ntt": payload.get("nguoi_thuc_hien", ""),
        "thn": thoi_han_val,
        "tt":  payload.get("tinh_trang", ""),
        "actor": actor_ma_nv,
    })
    session.commit()
    return {"ok": True}


@app.post("/api/audit/5s/hdkp/{chi_tiet_id}/images", response_model=HdkpEvidenceResponse)
async def update_hdkp_evidence(
    request: Request,
    chi_tiet_id: int,
    keep_images: str = Form(default="[]"),
    images: list[UploadFile] | None = File(default=None),
    session: Session = Depends(get_session),
) -> HdkpEvidenceResponse:
    """Save evidence photos. The modal PATCHes the HĐKP first, so the record and its audit trail exist."""
    record = session.exec(select(AuditHdkp).where(AuditHdkp.chi_tiet_diem_id == chi_tiet_id)).first()
    if not record:
        raise HTTPException(status_code=404, detail="Cần lưu HĐKP trước khi thêm ảnh minh chứng.")
    _require_visible_phieu(request, session, session.get(AuditPhieuKiemTra, record.phieu_id))
    urls = await _update_hdkp_evidence(session, record, "audit_notes", keep_images, images or [])
    return HdkpEvidenceResponse(chi_tiet_id=chi_tiet_id, hinh_anh_minh_chung=urls)


@app.patch("/api/audit/5s/hdkp/score")
def update_hdkp_score(request: Request, payload: dict, session: Session = Depends(get_session)):
    """Update a zero-score detail after re-alignment so it leaves the HDKP queue."""
    cid = int(payload.get("chi_tiet_diem_id", 0) or 0)
    try:
        new_score = int(payload.get("diem"))
    except (TypeError, ValueError):
        raise HTTPException(status_code=422, detail="diem must be 1 or 2")
    if not cid:
        raise HTTPException(status_code=422, detail="chi_tiet_diem_id required")
    if new_score not in (1, 2):
        raise HTTPException(status_code=422, detail="Chỉ được sửa điểm 0 thành 1 hoặc 2")

    detail = session.get(AuditChiTietDiem, cid)
    if not detail:
        raise HTTPException(status_code=404, detail="chi_tiet_diem not found")
    if detail.diem != 0:
        raise HTTPException(status_code=409, detail="Dòng này không còn là điểm 0")

    phieu = session.get(AuditPhieuKiemTra, detail.phieu_id)
    bo_phan = session.get(AuditBoPhan, phieu.bo_phan_id) if phieu else None
    visible_don_vi_ids = _audit_visible_don_vi_ids(_current_user(request), session)
    if visible_don_vi_ids is not None and (not bo_phan or bo_phan.don_vi_id not in visible_don_vi_ids):
        raise HTTPException(status_code=403, detail="Not allowed for this don_vi")

    user = _current_user(request) or {}
    actor_ma_nv = str(user.get("ma_nv") or "").strip().upper()
    changed_at = datetime.utcnow().strftime("%Y-%m-%d %H:%M")
    score_note = f"Đã được sửa điểm: 0 -> {new_score}"
    if actor_ma_nv:
        score_note += f" bởi {actor_ma_nv}"
    score_note += f" lúc {changed_at}"
    extra_note = str(payload.get("ghi_chu") or "").strip()
    if extra_note:
        score_note += f". Ghi chú: {extra_note}"

    current_note = (detail.ghi_chu or "").strip()
    detail.ghi_chu = f"{current_note}\n{score_note}" if current_note else score_note
    detail.diem = new_score
    session.add(detail)

    hdkp = session.exec(
        select(AuditHdkp).where(AuditHdkp.chi_tiet_diem_id == cid)
    ).first()
    if hdkp:
        hdkp.tinh_trang = "Hoàn thành"
        hdkp.updated_by = actor_ma_nv or hdkp.updated_by
        hdkp.updated_at = datetime.utcnow()
        session.add(hdkp)

    if phieu:
        detail_rows = session.exec(
            select(AuditChiTietDiem).where(AuditChiTietDiem.phieu_id == phieu.id)
        ).all()
        scored_values = [row.diem for row in detail_rows if row.diem is not None]
        so_diem = sum(scored_values)
        tong_diem = len(scored_values) * 2
        ty_le = so_diem / tong_diem if tong_diem else 0.0
        if ty_le > 0.90:
            ket_luan = "Tốt"
        elif ty_le >= 0.75:
            ket_luan = "Đạt"
        elif ty_le >= 0.50:
            ket_luan = "Cần cải thiện"
        else:
            ket_luan = "Không đạt"
        phieu.so_diem = so_diem
        phieu.tong_diem = tong_diem
        phieu.ty_le = round(ty_le, 4)
        phieu.ket_luan = ket_luan
        session.add(phieu)

    session.commit()
    return {"ok": True, "chi_tiet_diem_id": cid, "diem": new_score}


@app.get("/internal-audit/5s/new", response_class=HTMLResponse)
def five_s_new(
    request: Request,
    session: Session = Depends(get_session),
) -> HTMLResponse:
    create_db_and_tables()
    from app.audit_seed import CURRENT_FORM_BO_PHAN_IDS

    current_bp_ids = list(CURRENT_FORM_BO_PHAN_IDS)
    current_don_vi_ids = session.exec(
        select(AuditBoPhan.don_vi_id)
        .where(AuditBoPhan.id.in_(current_bp_ids))
        .distinct()
    ).all()
    don_vi_list = session.exec(
        select(AuditDonVi)
        .where(AuditDonVi.id.in_(current_don_vi_ids))
        .order_by(AuditDonVi.id)
    ).all()
    return templates.TemplateResponse(
        "5s_new.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "user": _current_user(request),
            "don_vi_list": [{"id": dv.id, "ma": dv.ma, "ten": dv.ten} for dv in don_vi_list],
        },
    )


@app.get("/internal-audit/5s/settings", response_class=HTMLResponse)
def five_s_settings(
    request: Request,
    session: Session = Depends(get_session),
) -> HTMLResponse:
    if not _is_admin(request):
        return RedirectResponse(url="/internal-audit/5s", status_code=303)
    create_db_and_tables()

    # Build assignment lookup: tieu_chi_id → set of bo_phan_id
    tc_to_bp: dict[int, list[int]] = {}
    for ad in session.exec(select(AuditApDung)).all():
        tc_to_bp.setdefault(ad.tieu_chi_id, []).append(ad.bo_phan_id)

    # Pre-load all bien objects keyed by id
    all_bien = {b.id: b for b in session.exec(select(AuditBien)).all()}

    sections = []
    for lv in session.exec(
        select(AuditLinhVuc).order_by(AuditLinhVuc.loai, AuditLinhVuc.thu_tu)
    ).all():
        all_tc = session.exec(
            select(AuditTieuChi)
            .where(AuditTieuChi.linh_vuc_id == lv.id)
            .order_by(AuditTieuChi.bien_id, AuditTieuChi.so_thu_tu)
        ).all()

        if lv.loai == "TRUC_QUAN":
            bien_ids: list[int] = list(dict.fromkeys(tc.bien_id for tc in all_tc if tc.bien_id))
            biens = []
            for b_id in bien_ids:
                b = all_bien.get(b_id)
                if not b:
                    continue
                b_tc = [tc for tc in all_tc if tc.bien_id == b_id]
                # assigned_count for bien = distinct bo_phan assigned to any of its tc
                bp_set: set[int] = set()
                for tc in b_tc:
                    bp_set.update(tc_to_bp.get(tc.id, []))
                biens.append({
                    "id": b.id,
                    "ten_goi": b.ten_goi,
                    "mo_ta": b.mo_ta,
                    "kich_thuoc": b.kich_thuoc,
                    "assigned_count": len(bp_set),
                    "criteria": [
                        {"id": tc.id, "noi_dung": tc.noi_dung, "active": tc.active}
                        for tc in b_tc
                    ],
                })
            sections.append({
                "id": lv.id, "ma": lv.ma, "ten": lv.ten,
                "loai": lv.loai, "icon": lv.icon or "checklist",
                "criteria": [], "biens": biens,
            })
        else:
            sections.append({
                "id": lv.id, "ma": lv.ma, "ten": lv.ten,
                "loai": lv.loai, "icon": lv.icon or "checklist",
                "biens": [],
                "criteria": [
                    {"id": tc.id, "noi_dung": tc.noi_dung, "huong_dan": tc.huong_dan or "",
                     "active": tc.active,
                     "assigned_count": len(tc_to_bp.get(tc.id, []))}
                    for tc in all_tc
                ],
            })

    # Data for assignment drawer (embedded in page as JS)
    don_vi_list = session.exec(select(AuditDonVi).order_by(AuditDonVi.id)).all()
    bo_phan_list = session.exec(select(AuditBoPhan).order_by(AuditBoPhan.don_vi_id, AuditBoPhan.id)).all()
    import json as _json
    don_vi_json = _json.dumps([{"id": dv.id, "ma": dv.ma, "ten": dv.ten} for dv in don_vi_list])
    bo_phan_json = _json.dumps([{"id": bp.id, "ten": bp.ten, "don_vi_id": bp.don_vi_id} for bp in bo_phan_list])
    tc_assignments_json = _json.dumps({str(k): v for k, v in tc_to_bp.items()})
    access_users = [
        {
            "ma_nv": employee.ma_nv,
            "ho_ten": employee.ho_ten,
            "chuc_vu": employee.chuc_vu,
            "don_vi": employee.don_vi,
            "bo_phan": employee.bo_phan,
            "role": _normalize_role(employee.role),
            "station": employee.station or [],
            "email": employee.email,
        }
        for employee in session.exec(select(GeneralEmployee).order_by(GeneralEmployee.ma_nv)).all()
    ]
    access_users_json = _json.dumps(access_users, ensure_ascii=False)
    from app.audit_reminders import get_reminder_setting, reminder_setting_payload
    reminder_setting = get_reminder_setting(session)
    reminder_settings = reminder_setting_payload(reminder_setting)
    last_reminder_log = session.exec(
        select(AuditReminderLog).order_by(AuditReminderLog.sent_at.desc())
    ).first()
    current_user = _current_user(request) or {}
    current_employee = session.get(GeneralEmployee, str(current_user.get("ma_nv") or "").strip().upper())

    return templates.TemplateResponse(
        "5s_settings.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "user": _current_user(request),
            "sections": sections,
            "don_vi_list": don_vi_list,
            "bo_phan_list": bo_phan_list,
            "don_vi_json": don_vi_json,
            "bo_phan_json": bo_phan_json,
            "tc_assignments_json": tc_assignments_json,
            "access_users": access_users,
            "access_users_json": access_users_json,
            "reminder_settings": reminder_settings,
            "reminder_last_sent": (
                last_reminder_log.sent_at.strftime("%d/%m/%Y %H:%M") if last_reminder_log else "Chưa gửi"
            ),
            "reminder_test_email": current_employee.email if current_employee else "",
        },
    )


@app.post("/api/audit/5s/tieu-chi/{tc_id}/toggle")
def toggle_tieu_chi(
    request: Request,
    tc_id: int,
    session: Session = Depends(get_session),
):
    if not _is_admin(request):
        raise HTTPException(status_code=403, detail="Chỉ admin mới có thể thay đổi tiêu chí")
    tc = session.get(AuditTieuChi, tc_id)
    if not tc:
        raise HTTPException(status_code=404, detail="Tiêu chí không tồn tại")
    tc.active = not tc.active
    session.add(tc)
    session.commit()
    return {"id": tc_id, "active": tc.active}


@app.put("/api/audit/5s/tieu-chi/{tc_id}")
async def update_tieu_chi_text(
    tc_id: int,
    request: Request,
    session: Session = Depends(get_session),
):
    if not _is_admin(request):
        raise HTTPException(status_code=403)
    data = await request.json()
    noi_dung = (data.get("noi_dung") or "").strip()
    if not noi_dung:
        raise HTTPException(status_code=400, detail="Nội dung không được để trống")
    tc = session.get(AuditTieuChi, tc_id)
    if not tc:
        raise HTTPException(status_code=404)
    tc.noi_dung = noi_dung
    if "huong_dan" in data:
        # Empty string (not NULL) so the startup backfill does not refill guidance an admin cleared.
        tc.huong_dan = "\n".join(_huong_dan_items(data.get("huong_dan")))
    session.add(tc)
    session.commit()
    return {"id": tc_id, "noi_dung": tc.noi_dung, "huong_dan": tc.huong_dan or ""}


@app.post("/api/audit/5s/linh-vuc/{lv_id}/tieu-chi")
async def add_tieu_chi(
    lv_id: int,
    request: Request,
    session: Session = Depends(get_session),
):
    if not _is_admin(request):
        raise HTTPException(status_code=403)
    data = await request.json()
    noi_dung = (data.get("noi_dung") or "").strip()
    if not noi_dung:
        raise HTTPException(status_code=400, detail="Nội dung không được để trống")
    lv = session.get(AuditLinhVuc, lv_id)
    if not lv:
        raise HTTPException(status_code=404)
    last = session.exec(
        select(AuditTieuChi)
        .where(AuditTieuChi.linh_vuc_id == lv_id)
        .order_by(AuditTieuChi.so_thu_tu.desc())
    ).first()
    next_stt = (last.so_thu_tu + 1) if last else 1
    huong_dan = "\n".join(_huong_dan_items(data.get("huong_dan")))
    tc = AuditTieuChi(
        linh_vuc_id=lv_id, so_thu_tu=next_stt, noi_dung=noi_dung, huong_dan=huong_dan, active=True,
    )
    session.add(tc)
    session.commit()
    session.refresh(tc)
    return {"id": tc.id, "so_thu_tu": tc.so_thu_tu, "noi_dung": tc.noi_dung,
            "huong_dan": tc.huong_dan or "", "active": True}


@app.post("/api/audit/5s/tieu-chi/{tc_id}/ap-dung/{bp_id}")
def toggle_ap_dung(
    tc_id: int,
    bp_id: int,
    request: Request,
    session: Session = Depends(get_session),
):
    if not _is_admin(request):
        raise HTTPException(status_code=403)
    existing = session.exec(
        select(AuditApDung).where(
            AuditApDung.tieu_chi_id == tc_id,
            AuditApDung.bo_phan_id == bp_id,
        )
    ).first()
    if existing:
        session.delete(existing)
        assigned = False
    else:
        session.add(AuditApDung(tieu_chi_id=tc_id, bo_phan_id=bp_id))
        assigned = True
    session.commit()
    return {"tieu_chi_id": tc_id, "bo_phan_id": bp_id, "assigned": assigned}


@app.put("/api/audit/5s/bien/{bien_id}")
async def update_bien(
    bien_id: int,
    request: Request,
    session: Session = Depends(get_session),
):
    if not _is_admin(request):
        raise HTTPException(status_code=403)
    data = await request.json()
    ten_goi = (data.get("ten_goi") or "").strip()
    mo_ta = (data.get("mo_ta") or "").strip()
    kich_thuoc = (data.get("kich_thuoc") or "").strip()
    if not ten_goi:
        raise HTTPException(status_code=400, detail="Tên gọi không được để trống")
    bien = session.get(AuditBien, bien_id)
    if not bien:
        raise HTTPException(status_code=404)
    bien.ten_goi = ten_goi
    bien.mo_ta = mo_ta
    bien.kich_thuoc = kich_thuoc
    session.add(bien)
    session.commit()
    return {"id": bien_id, "ten_goi": bien.ten_goi, "mo_ta": bien.mo_ta, "kich_thuoc": bien.kich_thuoc}


@app.post("/api/audit/5s/linh-vuc/{lv_id}/bien")
async def add_bien(
    lv_id: int,
    request: Request,
    session: Session = Depends(get_session),
):
    if not _is_admin(request):
        raise HTTPException(status_code=403)
    data = await request.json()
    ten_goi = (data.get("ten_goi") or "").strip()
    mo_ta = (data.get("mo_ta") or "").strip()
    kich_thuoc = (data.get("kich_thuoc") or "").strip()
    if not ten_goi:
        raise HTTPException(status_code=400, detail="Tên gọi không được để trống")
    lv = session.get(AuditLinhVuc, lv_id)
    if not lv:
        raise HTTPException(status_code=404)
    last_bien = session.exec(
        select(AuditBien)
        .where(AuditBien.linh_vuc_id == lv_id)
        .order_by(AuditBien.so_thu_tu.desc())
    ).first()
    next_stt = (last_bien.so_thu_tu + 1) if last_bien else 1
    bien = AuditBien(linh_vuc_id=lv_id, ten_goi=ten_goi, mo_ta=mo_ta, kich_thuoc=kich_thuoc, so_thu_tu=next_stt)
    session.add(bien)
    session.flush()
    last_tc = session.exec(
        select(AuditTieuChi)
        .where(AuditTieuChi.linh_vuc_id == lv_id)
        .order_by(AuditTieuChi.so_thu_tu.desc())
    ).first()
    next_tc_stt = (last_tc.so_thu_tu + 1) if last_tc else 1
    default_criteria = [
        "a. Biển được đặt/treo đúng vị trí quy định",
        "b. Biển còn nguyên vẹn, không rách/bạc màu/mờ nội dung",
        "c. Nội dung trên biển phù hợp với thực tế khu vực",
        "d. Biển có thể nhìn thấy rõ từ khoảng cách quy định",
        "e. Màu sắc/hình dạng đúng theo tiêu chuẩn nhận diện",
    ]
    for i, noi_dung in enumerate(default_criteria):
        tc = AuditTieuChi(
            linh_vuc_id=lv_id, bien_id=bien.id,
            so_thu_tu=next_tc_stt + i, noi_dung=noi_dung, active=True,
        )
        session.add(tc)
    session.commit()
    session.refresh(bien)
    tcs = session.exec(
        select(AuditTieuChi).where(AuditTieuChi.bien_id == bien.id)
        .order_by(AuditTieuChi.so_thu_tu)
    ).all()
    return {
        "id": bien.id,
        "ten_goi": bien.ten_goi,
        "mo_ta": bien.mo_ta,
        "kich_thuoc": bien.kich_thuoc,
        "criteria": [{"id": tc.id, "so_thu_tu": tc.so_thu_tu, "noi_dung": tc.noi_dung} for tc in tcs],
    }


@app.get("/api/audit/bo-phan")
def audit_get_bo_phan(
    don_vi_id: int = Query(...),
    session: Session = Depends(get_session),
) -> list[dict]:
    create_db_and_tables()
    from app.audit_seed import CURRENT_FORM_BO_PHAN_IDS

    items = session.exec(
        select(AuditBoPhan)
        .where(AuditBoPhan.don_vi_id == don_vi_id)
        .where(AuditBoPhan.id.in_(list(CURRENT_FORM_BO_PHAN_IDS)))
        .order_by(AuditBoPhan.id)
    ).all()
    return [{"id": bp.id, "ten": bp.ten} for bp in items]


def _bien_figure(mo_ta: str, kich_thuoc: str) -> dict:
    """Derive CSS properties for a mini sign preview from description text."""
    mo = mo_ta.lower()

    # Background colour
    if "nền xanh dương" in mo:  bg = "#1E40AF"
    elif "nền xanh lá" in mo:   bg = "#16A34A"
    elif "nền đỏ" in mo:        bg = "#DC2626"
    elif "nền vàng" in mo:      bg = "#FFE600"
    elif "nền trắng" in mo:     bg = "#F8FAFC"
    elif "nền xanh" in mo:      bg = "#2563EB"
    else:                        bg = "#94A3B8"

    # Text colour (explicit override takes priority)
    if "chữ trắng" in mo:   fg = "#FFFFFF"
    elif "chữ đỏ" in mo:    fg = "#EF4444"
    elif "chữ đen" in mo:   fg = "#1F2937"
    elif "chữ xanh" in mo:  fg = "#2563EB"
    elif bg in ("#F8FAFC", "#FFE600"):  fg = "#1F2937"   # dark on light/yellow
    else:                   fg = "#FFFFFF"

    # Diagonal stripe overlay
    stripes = ""
    if "sọc xéo" in mo:
        sc = "#1F293788"  # dark stripes work on both red and yellow
        stripes = (
            f"repeating-linear-gradient(45deg, transparent 0px, transparent 7px,"
            f" {sc} 7px, {sc} 14px)"
        )

    # Shape hint for special icons
    if "viền đỏ" in mo and "hình tròn" in mo:   shape = "ban"       # prohibition ⊘
    elif "hình tròn" in mo and "xanh dương" in mo: shape = "mandate" # mandatory ●
    elif "hình tam giác" in mo:                   shape = "warn"      # warning △
    elif "andon" in mo_ta.lower():                shape = "andon"     # traffic lights
    else:                                         shape = "rect"

    # Aspect ratio from kích thước string
    m = _re.search(r'(\d+)\s*[xX×]\s*(\d+)', kich_thuoc)
    if m:
        wv, hv = int(m.group(1)), int(m.group(2))
    elif "tivi" in kich_thuoc.lower():
        wv, hv = 16, 9
    elif "rộng bản" in kich_thuoc.lower():
        wv, hv = 5, 1
    else:
        wv, hv = 2, 1

    dh = 64
    dw = max(32, min(round(dh * wv / hv), 160))

    return {
        "bg": bg, "fg": fg, "stripes": stripes, "shape": shape,
        "w": dw, "h": dh,
        "border": "1px solid #CBD5E1" if bg == "#F8FAFC" else "none",
    }


def _bien_preview_url(bien_id: int) -> str:
    path = static_dir / "bien_preview" / f"bien_{bien_id:02d}.png"
    version = int(path.stat().st_mtime) if path.exists() else 0
    return f"/static/bien_preview/bien_{bien_id:02d}.png?v={version}"


def _huong_dan_items(huong_dan: object) -> list[str]:
    """Split stored guidance (one item per line) into display bullets."""
    if not isinstance(huong_dan, str):
        return []
    items: list[str] = []
    for line in huong_dan.splitlines():
        line = line.strip().lstrip("-•").strip()
        if line:
            items.append(line)
    return items


def _build_checklist_sections(bo_phan_id: int, loai: str, session: Session) -> list[dict]:
    """Return sections with their applicable criteria for a given bo_phan and loai."""
    loai_filter: list[str] = []
    if loai in ("5S", "DAY_DU"):
        loai_filter.append("5S")
    if loai in ("TRUC_QUAN", "DAY_DU"):
        loai_filter.append("TRUC_QUAN")

    # Fetch applicable tieu_chi IDs for this bo_phan
    ap_dung_ids = {
        row.tieu_chi_id
        for row in session.exec(
            select(AuditApDung).where(AuditApDung.bo_phan_id == bo_phan_id)
        ).all()
    }

    sections = []
    for lv in session.exec(
        select(AuditLinhVuc)
        .where(AuditLinhVuc.loai.in_(loai_filter))
        .order_by(AuditLinhVuc.loai, AuditLinhVuc.thu_tu)
    ).all():
        all_tc = [
            tc for tc in session.exec(
                select(AuditTieuChi)
                .where(AuditTieuChi.linh_vuc_id == lv.id, AuditTieuChi.active == True)
                .order_by(AuditTieuChi.bien_id, AuditTieuChi.so_thu_tu)
            ).all()
            if tc.id in ap_dung_ids
        ]
        if not all_tc:
            continue

        flat = [
            {"id": tc.id, "so_thu_tu": tc.so_thu_tu, "noi_dung": tc.noi_dung,
             "huong_dan_items": _huong_dan_items(tc.huong_dan)}
            for tc in all_tc
        ]

        biens: list[dict] = []
        if lv.loai == "TRUC_QUAN":
            # Preserve insertion order (dict dedup by bien_id)
            bien_ids: list[int] = list(dict.fromkeys(tc.bien_id for tc in all_tc if tc.bien_id))
            bien_objs = {
                b.id: b for b in session.exec(
                    select(AuditBien).where(AuditBien.id.in_(bien_ids))
                ).all()
            }
            for b_id in bien_ids:
                b = bien_objs.get(b_id)
                if not b:
                    continue
                biens.append({
                    "id": b.id,
                    "ten_goi": b.ten_goi,
                    "mo_ta": b.mo_ta,
                    "kich_thuoc": b.kich_thuoc,
                    "figure": _bien_figure(b.mo_ta, b.kich_thuoc),
                    "img_url": _bien_preview_url(b.id),
                    "criteria": [
                        {"id": tc.id, "so_thu_tu": tc.so_thu_tu, "noi_dung": tc.noi_dung}
                        for tc in all_tc if tc.bien_id == b_id
                    ],
                })

        sections.append({
            "id": lv.id,
            "ma": lv.ma,
            "ten": lv.ten,
            "loai": lv.loai,
            "icon": lv.icon or "checklist",
            "criteria": flat,
            "biens": biens,
        })
    return sections


@app.get("/internal-audit/5s/checklist", response_class=HTMLResponse)
def five_s_checklist(
    request: Request,
    bo_phan_id: int | None = Query(default=None),
    loai: str = Query(default="DAY_DU"),
    session: Session = Depends(get_session),
) -> HTMLResponse:
    create_db_and_tables()

    if bo_phan_id is None:
        return RedirectResponse(url="/internal-audit/5s/new", status_code=303)

    bo_phan = session.get(AuditBoPhan, bo_phan_id)
    if not bo_phan:
        raise HTTPException(status_code=404, detail="Bộ phận không tồn tại")

    don_vi = session.get(AuditDonVi, bo_phan.don_vi_id)
    sections = _build_checklist_sections(bo_phan_id, loai, session)
    total_criteria = sum(len(s["criteria"]) for s in sections)

    loai_labels = {"5S": "5S", "TRUC_QUAN": "Trực quan", "DAY_DU": "Đầy đủ"}

    return templates.TemplateResponse(
        "5s_checklist.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "user": _current_user(request),
            "bo_phan": {
                "id": bo_phan.id,
                "ten": bo_phan.ten,
                "don_vi_ten": don_vi.ma if don_vi else "",
                "don_vi_id": bo_phan.don_vi_id,
            },
            "loai": loai,
            "loai_label": loai_labels.get(loai, loai),
            "sections": sections,
            "total_criteria": total_criteria,
        },
    )


@app.post("/internal-audit/submit")
async def audit_submit(
    request: Request,
    session: Session = Depends(get_session),
) -> RedirectResponse:
    create_db_and_tables()
    form = await request.form()
    bo_phan_id = int(form.get("bo_phan_id", 0))
    loai = str(form.get("loai", "DAY_DU"))

    if not bo_phan_id:
        raise HTTPException(status_code=400, detail="Thiếu bo_phan_id")

    # Collect scores from form: keys like "score_<tieu_chi_id>".
    # "NA" means the criterion is intentionally excluded from scoring totals.
    scores: dict[int, int | None] = {}
    notes: dict[int, str] = {}
    note_images: dict[int, list[UploadFile]] = {}
    for key, val in form.multi_items():
        if key.startswith("score_"):
            tc_id = int(key[6:])
            score_val = str(val).strip().upper()
            if score_val == "NA":
                scores[tc_id] = None
            else:
                try:
                    scores[tc_id] = int(score_val)
                except (ValueError, TypeError):
                    pass
        elif key.startswith("note_"):
            tc_id = int(key[5:])
            if str(val).strip():
                notes[tc_id] = str(val).strip()
        elif key.startswith("image_") and hasattr(val, "filename") and hasattr(val, "read"):
            tc_id = int(key[6:])
            if val.filename:
                note_images.setdefault(tc_id, []).append(val)

    missing_required_notes = [
        tc_id for tc_id, diem in scores.items()
        if diem in (0, 1) and not notes.get(tc_id)
    ]
    if missing_required_notes:
        raise HTTPException(
            status_code=422,
            detail="Các tiêu chí điểm 0 hoặc 1 bắt buộc phải có ghi chú.",
        )

    scored_values = [diem for diem in scores.values() if diem is not None]
    so_diem = sum(scored_values)
    tong_diem = len(scored_values) * 2
    ty_le = so_diem / tong_diem if tong_diem else 0.0

    if ty_le > 0.90:
        ket_luan = "Tốt"
    elif ty_le >= 0.75:
        ket_luan = "Đạt"
    elif ty_le >= 0.50:
        ket_luan = "Cần cải thiện"
    else:
        ket_luan = "Không đạt"

    user = _current_user(request)
    nguoi_kiem_tra = user.get("ma_nv", "") if user else ""
    now = datetime.utcnow()
    ky = f"{now.year}-{now.month:02d}"

    # Find or create dot_kiem_tra for this period
    dot = session.exec(
        select(AuditDotKiemTra).where(AuditDotKiemTra.ky == ky)
    ).first()
    if not dot:
        dot = AuditDotKiemTra(
            ky=ky,
            ngay_kiem_tra=now.date(),
            nguoi_kiem_tra=nguoi_kiem_tra or None,
        )
        session.add(dot)
        session.commit()
        session.refresh(dot)
    elif not dot.nguoi_kiem_tra and nguoi_kiem_tra:
        dot.nguoi_kiem_tra = nguoi_kiem_tra
        session.add(dot)
        session.commit()

    phieu = AuditPhieuKiemTra(
        dot_id=dot.id,
        bo_phan_id=bo_phan_id,
        loai=loai,
        so_diem=so_diem,
        tong_diem=tong_diem,
        ty_le=round(ty_le, 4),
        ket_luan=ket_luan,
        nguoi_kiem_tra=nguoi_kiem_tra,
        completed_at=now,
    )
    session.add(phieu)
    session.commit()
    session.refresh(phieu)

    saved_images: dict[int, list[str]] = {}
    if note_images:
        for tc_id, files in note_images.items():
            saved_images[tc_id] = await _save_audit_note_images(phieu.id, tc_id, files, max_files=10)

    for tc_id, diem in scores.items():
        session.add(AuditChiTietDiem(
            phieu_id=phieu.id,
            tieu_chi_id=tc_id,
            diem=diem,
            ghi_chu=notes.get(tc_id),
            hinh_anh=json.dumps(saved_images.get(tc_id, []), ensure_ascii=False) if saved_images.get(tc_id) else None,
        ))
    session.commit()

    return RedirectResponse(url=f"/internal-audit/result/{phieu.id}", status_code=303)


@app.patch("/api/audit/5s/note/{chi_tiet_id}")
async def update_audit_note(
    request: Request,
    chi_tiet_id: int,
    ghi_chu: str = Form(default=""),
    keep_images: str = Form(default="[]"),
    images: list[UploadFile] | None = File(default=None),
    session: Session = Depends(get_session),
):
    detail = session.get(AuditChiTietDiem, chi_tiet_id)
    if not detail:
        raise HTTPException(status_code=404, detail="Chi tiet diem khong ton tai")
    phieu = session.get(AuditPhieuKiemTra, detail.phieu_id)
    bo_phan = session.get(AuditBoPhan, phieu.bo_phan_id) if phieu else None
    visible_don_vi_ids = _audit_visible_don_vi_ids(_current_user(request), session)
    if visible_don_vi_ids is not None and (not bo_phan or bo_phan.don_vi_id not in visible_don_vi_ids):
        raise HTTPException(status_code=403, detail="Not allowed for this don_vi")

    current_images = _audit_note_image_urls(detail.hinh_anh)
    try:
        requested_keep = json.loads(keep_images or "[]")
    except json.JSONDecodeError:
        requested_keep = []
    keep_set = {str(url) for url in requested_keep if str(url) in current_images}
    kept_images = [url for url in current_images if url in keep_set]
    new_images = await _save_audit_note_images(
        detail.phieu_id,
        detail.tieu_chi_id,
        images or [],
        max_files=max(0, 10 - len(kept_images)),
    )
    final_images = kept_images + new_images
    removed_images = [url for url in current_images if url not in final_images]
    _delete_audit_note_files(removed_images)

    note_text = (ghi_chu or "").strip()
    detail.ghi_chu = note_text or None
    detail.hinh_anh = json.dumps(final_images, ensure_ascii=False) if final_images else None
    session.add(detail)
    session.commit()

    return {
        "ok": True,
        "chi_tiet_id": chi_tiet_id,
        "ghi_chu": detail.ghi_chu or "",
        "hinh_anh": final_images,
    }


@app.get("/internal-audit/result/{phieu_id}", response_class=HTMLResponse)
def audit_result(
    request: Request,
    phieu_id: int,
    session: Session = Depends(get_session),
) -> HTMLResponse:
    create_db_and_tables()
    phieu = session.get(AuditPhieuKiemTra, phieu_id)
    if not phieu:
        raise HTTPException(status_code=404, detail="Phiếu không tồn tại")

    bo_phan = session.get(AuditBoPhan, phieu.bo_phan_id)
    don_vi = session.get(AuditDonVi, bo_phan.don_vi_id) if bo_phan else None
    visible_don_vi_ids = _audit_visible_don_vi_ids(_current_user(request), session)
    if visible_don_vi_ids is not None and (not don_vi or don_vi.id not in visible_don_vi_ids):
        raise HTTPException(status_code=403, detail="Không có quyền xem phiếu của đơn vị này")

    # Build section-level breakdown
    detail_rows = session.exec(
        select(AuditChiTietDiem).where(AuditChiTietDiem.phieu_id == phieu_id)
    ).all()
    diem_by_tc: dict[int, int | None] = {d.tieu_chi_id: d.diem for d in detail_rows}
    detail_by_tc = {d.tieu_chi_id: d for d in detail_rows}

    loai_filter: list[str] = []
    if phieu.loai in ("5S", "DAY_DU"):
        loai_filter.append("5S")
    if phieu.loai in ("TRUC_QUAN", "DAY_DU"):
        loai_filter.append("TRUC_QUAN")

    all_bien_map = {b.id: b for b in session.exec(select(AuditBien)).all()}

    sections_result = []
    note_items = []
    for lv in session.exec(
        select(AuditLinhVuc)
        .where(AuditLinhVuc.loai.in_(loai_filter))
        .order_by(AuditLinhVuc.loai, AuditLinhVuc.thu_tu)
    ).all():
        all_tc_lv = session.exec(
            select(AuditTieuChi).where(AuditTieuChi.linh_vuc_id == lv.id)
        ).all()
        scored_tc = [tc for tc in all_tc_lv if tc.id in diem_by_tc]
        if not scored_tc:
            continue
        tc_ids = [tc.id for tc in scored_tc]
        counted_scores = [diem_by_tc.get(tc_id) for tc_id in tc_ids if diem_by_tc.get(tc_id) is not None]
        sect_so_diem = sum(counted_scores)
        sect_tong = len(counted_scores) * 2
        zero_items = []
        for tc in scored_tc:
            bien_ten = ""
            if tc.bien_id:
                b = all_bien_map.get(tc.bien_id)
                bien_ten = b.ten_goi if b else ""
            if diem_by_tc.get(tc.id, 0) == 0:
                zero_items.append({"noi_dung": tc.noi_dung, "bien_ten": bien_ten,
                                   "huong_dan_items": _huong_dan_items(tc.huong_dan)})
            detail = detail_by_tc.get(tc.id)
            ghi_chu = (detail.ghi_chu or "").strip() if detail else ""
            hinh_anh = _audit_note_image_urls(detail.hinh_anh if detail else None)
            if ghi_chu or hinh_anh:
                note_items.append({
                    "chi_tiet_id": detail.id if detail else 0,
                    "linh_vuc": lv.ten,
                    "loai": lv.loai,
                    "bien_ten": bien_ten,
                    "noi_dung": tc.noi_dung,
                    "huong_dan_items": _huong_dan_items(tc.huong_dan),
                    "diem": diem_by_tc.get(tc.id),
                    "ghi_chu": ghi_chu,
                    "hinh_anh": hinh_anh,
                })
        sections_result.append({
            "ma": lv.ma,
            "ten": lv.ten,
            "loai": lv.loai,
            "so_diem": sect_so_diem,
            "tong_diem": sect_tong,
            "ty_le": round(sect_so_diem / sect_tong, 4) if sect_tong else 0.0,
            "zero_items": zero_items,
        })

    ty_le_pct = round((phieu.ty_le or 0.0) * 100, 1)
    ket_luan_map = {
        "Tốt": "success",
        "Đạt": "primary",
        "Cần cải thiện": "warning",
        "Không đạt": "error",
    }

    return templates.TemplateResponse(
        "5s_result.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "user": _current_user(request),
            "phieu": {
                "id": phieu.id,
                "loai": phieu.loai,
                "so_diem": phieu.so_diem or 0,
                "tong_diem": phieu.tong_diem or 0,
                "ty_le_pct": ty_le_pct,
                "ket_luan": phieu.ket_luan or "—",
                "nguoi_kiem_tra": phieu.nguoi_kiem_tra or "",
                "ngay": phieu.completed_at.strftime("%d/%m/%Y") if phieu.completed_at else "",
            },
            "bo_phan": {
                "id": bo_phan.id if bo_phan else 0,
                "ten": bo_phan.ten if bo_phan else "",
                "don_vi_ten": don_vi.ma if don_vi else "",
            },
            "sections": sections_result,
            "note_items": note_items,
            "ket_luan_color": ket_luan_map.get(phieu.ket_luan or "", "primary"),
        },
    )


# ─── Internal Audit (IA) — violation-based audit ────────────────────────────

@app.get("/internal-audit/ia", response_class=HTMLResponse)
def ia_home(
    request: Request,
    page: int = Query(default=1),
    don_vi_id: int = Query(default=0),
    ket_luan: str = Query(default=""),
    session: Session = Depends(get_session),
) -> HTMLResponse:
    create_db_and_tables()
    PAGE_SIZE = 20
    user = _current_user(request)
    visible_bp_ids = _audit_visible_bo_phan_ids(user, session)

    all_phieus_q = select(IaPhieuKiemTra)
    if visible_bp_ids is not None:
        if visible_bp_ids:
            all_phieus_q = all_phieus_q.where(IaPhieuKiemTra.bo_phan_id.in_(list(visible_bp_ids)))
        else:
            all_phieus_q = all_phieus_q.where(IaPhieuKiemTra.id == -1)
    all_phieus = session.exec(all_phieus_q).all()
    tong_phieu = len(all_phieus)
    tong_loi_all = sum(p.tong_loi or 0 for p in all_phieus)
    khong_vi_pham = sum(1 for p in all_phieus if (p.tong_loi or 0) == 0)
    co_vi_pham = sum(1 for p in all_phieus if (p.tong_loi or 0) > 0)

    # Count pending HĐKP
    visible_don_vi_ids = _audit_visible_don_vi_ids(user, session)
    from sqlalchemy import text as _text
    hdkp_stats_where = ["cd.so_loi > 0"]
    hdkp_params: dict = {}
    if visible_don_vi_ids is not None:
        if visible_don_vi_ids:
            hdkp_stats_where.append("dv.id = ANY(:visible_don_vi_ids)")
            hdkp_params["visible_don_vi_ids"] = list(visible_don_vi_ids)
        else:
            hdkp_stats_where.append("1 = 0")
    hdkp_stats_where_sql = " AND ".join(hdkp_stats_where)
    all_caps_raw = session.execute(_text("""
        SELECT COALESCE(h.tinh_trang, 'Chưa tiếp nhận') AS ts
        FROM ia_chi_tiet cd
        JOIN ia_phieu_kiem_tra p ON p.id = cd.phieu_id
        JOIN audit_5s_bo_phan bp ON bp.id = p.bo_phan_id
        JOIN audit_5s_don_vi dv ON dv.id = bp.don_vi_id
        LEFT JOIN ia_cap h ON h.chi_tiet_id = cd.id
        WHERE """ + hdkp_stats_where_sql + """
    """), hdkp_params).mappings().fetchall()
    chua_xu_ly = sum(1 for r in all_caps_raw if r["ts"] == "Chưa tiếp nhận")

    q = select(IaPhieuKiemTra).order_by(IaPhieuKiemTra.created_at.desc())
    if visible_bp_ids is not None:
        if visible_bp_ids:
            q = q.where(IaPhieuKiemTra.bo_phan_id.in_(list(visible_bp_ids)))
        else:
            q = q.where(IaPhieuKiemTra.id == -1)
    phieus = session.exec(q).all()

    if don_vi_id:
        bp_ids = {bp.id for bp in session.exec(
            select(AuditBoPhan).where(AuditBoPhan.don_vi_id == don_vi_id)
        ).all()}
        phieus = [p for p in phieus if p.bo_phan_id in bp_ids]

    if ket_luan == "khong_vi_pham":
        phieus = [p for p in phieus if (p.tong_loi or 0) == 0]
    elif ket_luan == "co_vi_pham":
        phieus = [p for p in phieus if (p.tong_loi or 0) > 0]

    total_rows = len(phieus)
    total_pages = max(1, (total_rows + PAGE_SIZE - 1) // PAGE_SIZE)
    page = max(1, min(page, total_pages))
    phieus_page = phieus[(page - 1) * PAGE_SIZE: page * PAGE_SIZE]

    bp_cache: dict = {}
    dv_cache: dict = {}

    def _get_bp(bp_id):
        if bp_id not in bp_cache:
            bp_cache[bp_id] = session.get(AuditBoPhan, bp_id)
        return bp_cache[bp_id]

    def _get_dv(dv_id):
        if dv_id not in dv_cache:
            dv_cache[dv_id] = session.get(AuditDonVi, dv_id)
        return dv_cache[dv_id]

    rows = []
    for p in phieus_page:
        bp = _get_bp(p.bo_phan_id)
        dv = _get_dv(bp.don_vi_id) if bp else None
        dot = session.get(IaDotKiemTra, p.dot_id) if p.dot_id else None
        rows.append({
            "id": p.id,
            "bo_phan_ten": bp.ten if bp else "",
            "don_vi_ten": dv.ten if dv else "",
            "don_vi_ma": dv.ma if dv else "",
            "loai": p.loai,
            "loai_label": _LOAI_LABEL.get(p.loai, p.loai),
            "tong_loi": p.tong_loi or 0,
            "ngay": p.created_at.strftime("%d/%m/%Y") if p.created_at else "",
            "ky": dot.ky if dot else "",
            "nguoi_kiem_tra": p.nguoi_kiem_tra or "",
        })

    don_vi_q = select(AuditDonVi).order_by(AuditDonVi.id)
    if visible_don_vi_ids is not None:
        if visible_don_vi_ids:
            don_vi_q = don_vi_q.where(AuditDonVi.id.in_(list(visible_don_vi_ids)))
        else:
            don_vi_q = don_vi_q.where(AuditDonVi.id == -1)
    don_vi_list = session.exec(don_vi_q).all()

    return templates.TemplateResponse(
        "ia_home.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "user": user,
            "stats": {
                "tong_phieu": tong_phieu,
                "tong_loi": tong_loi_all,
                "khong_vi_pham": khong_vi_pham,
                "co_vi_pham": co_vi_pham,
                "chua_xu_ly": chua_xu_ly,
            },
            "rows": rows,
            "don_vi_list": [{"id": dv.id, "ma": dv.ma, "ten": dv.ten} for dv in don_vi_list],
            "filter": {"don_vi_id": don_vi_id, "ket_luan": ket_luan},
            "pagination": {"page": page, "total_pages": total_pages, "total_rows": total_rows},
        },
    )


@app.get("/internal-audit/ia/new", response_class=HTMLResponse)
def ia_new(
    request: Request,
    session: Session = Depends(get_session),
) -> HTMLResponse:
    create_db_and_tables()
    user = _current_user(request)
    visible_don_vi_ids = _audit_visible_don_vi_ids(user, session)

    don_vi_q = select(AuditDonVi).order_by(AuditDonVi.id)
    if visible_don_vi_ids is not None:
        if visible_don_vi_ids:
            don_vi_q = don_vi_q.where(AuditDonVi.id.in_(list(visible_don_vi_ids)))
        else:
            don_vi_q = don_vi_q.where(AuditDonVi.id == -1)
    don_vi_list = session.exec(don_vi_q).all()

    from app.audit_seed import CURRENT_FORM_BO_PHAN_IDS
    org: list[dict] = []
    for dv in don_vi_list:
        bps = session.exec(
            select(AuditBoPhan).where(AuditBoPhan.don_vi_id == dv.id).order_by(AuditBoPhan.id)
        ).all()
        bps = [bp for bp in bps if bp.id in CURRENT_FORM_BO_PHAN_IDS]
        if bps:
            org.append({
                "id": dv.id, "ma": dv.ma, "ten": dv.ten,
                "bo_phans": [{"id": bp.id, "ten": bp.ten} for bp in bps],
            })

    return templates.TemplateResponse(
        "ia_new.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "user": user,
            "org": org,
        },
    )


@app.get("/internal-audit/ia/checklist", response_class=HTMLResponse)
def ia_checklist(
    request: Request,
    bo_phan_id: int | None = Query(default=None),
    loai: str = Query(default="DAY_DU"),
    session: Session = Depends(get_session),
) -> HTMLResponse:
    create_db_and_tables()

    if bo_phan_id is None:
        return RedirectResponse(url="/internal-audit/ia/new", status_code=303)

    bo_phan = session.get(AuditBoPhan, bo_phan_id)
    if not bo_phan:
        raise HTTPException(status_code=404, detail="Bộ phận không tồn tại")

    don_vi = session.get(AuditDonVi, bo_phan.don_vi_id)
    sections = _build_checklist_sections(bo_phan_id, loai, session)
    total_criteria = sum(len(s["criteria"]) for s in sections)

    loai_labels = {"5S": "5S", "TRUC_QUAN": "Trực quan", "DAY_DU": "Đầy đủ"}

    return templates.TemplateResponse(
        "ia_checklist.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "user": _current_user(request),
            "bo_phan": {
                "id": bo_phan.id,
                "ten": bo_phan.ten,
                "don_vi_ten": don_vi.ma if don_vi else "",
                "don_vi_id": bo_phan.don_vi_id,
            },
            "loai": loai,
            "loai_label": loai_labels.get(loai, loai),
            "sections": sections,
            "total_criteria": total_criteria,
        },
    )


@app.post("/internal-audit/ia/submit")
async def ia_submit(
    request: Request,
    session: Session = Depends(get_session),
) -> RedirectResponse:
    create_db_and_tables()
    form = await request.form()
    bo_phan_id = int(form.get("bo_phan_id", 0))
    loai = str(form.get("loai", "DAY_DU"))

    if not bo_phan_id:
        raise HTTPException(status_code=400, detail="Thiếu bo_phan_id")

    violations: dict[int, int] = {}
    descriptions: dict[int, str] = {}
    note_images: dict[int, list[UploadFile]] = {}
    for key, val in form.multi_items():
        if key.startswith("violations_"):
            tc_id = int(key[11:])
            try:
                violations[tc_id] = max(0, int(str(val).strip() or "0"))
            except (ValueError, TypeError):
                violations[tc_id] = 0
        elif key.startswith("desc_"):
            tc_id = int(key[5:])
            if str(val).strip():
                descriptions[tc_id] = str(val).strip()
        elif key.startswith("image_") and hasattr(val, "filename") and hasattr(val, "read"):
            tc_id = int(key[6:])
            if val.filename:
                note_images.setdefault(tc_id, []).append(val)

    tong_loi = sum(violations.values())

    user = _current_user(request)
    nguoi_kiem_tra = user.get("ma_nv", "") if user else ""
    now = datetime.utcnow()
    ky = f"{now.year}-{now.month:02d}"

    dot = session.exec(
        select(IaDotKiemTra).where(IaDotKiemTra.ky == ky)
    ).first()
    if not dot:
        dot = IaDotKiemTra(
            ky=ky,
            ngay_kiem_tra=now.date(),
            nguoi_kiem_tra=nguoi_kiem_tra or None,
        )
        session.add(dot)
        session.commit()
        session.refresh(dot)

    phieu = IaPhieuKiemTra(
        dot_id=dot.id,
        bo_phan_id=bo_phan_id,
        loai=loai,
        tong_loi=tong_loi,
        nguoi_kiem_tra=nguoi_kiem_tra,
        completed_at=now,
    )
    session.add(phieu)
    session.commit()
    session.refresh(phieu)

    saved_images: dict[int, list[str]] = {}
    if note_images:
        for tc_id, files in note_images.items():
            saved_images[tc_id] = await _save_ia_note_images(phieu.id, tc_id, files)

    for tc_id, so_loi in violations.items():
        chi_tiet = IaChiTiet(
            phieu_id=phieu.id,
            tieu_chi_id=tc_id,
            so_loi=so_loi,
            mo_ta=descriptions.get(tc_id),
            hinh_anh=json.dumps(saved_images.get(tc_id, []), ensure_ascii=False) if saved_images.get(tc_id) else None,
        )
        session.add(chi_tiet)
    session.commit()

    # Gửi email kết quả cho đơn vị ngay khi phiếu được lưu (chạy nền, không chặn người kiểm)
    from app.audit_reminders import notify_ia_phieu_async
    notify_ia_phieu_async(phieu.id)

    return RedirectResponse(url=f"/internal-audit/ia/result/{phieu.id}", status_code=303)


@app.get("/internal-audit/ia/result/{phieu_id}", response_class=HTMLResponse)
def ia_result(
    request: Request,
    phieu_id: int,
    session: Session = Depends(get_session),
) -> HTMLResponse:
    create_db_and_tables()
    phieu = session.get(IaPhieuKiemTra, phieu_id)
    if not phieu:
        raise HTTPException(status_code=404, detail="Phiếu không tồn tại")

    bo_phan = session.get(AuditBoPhan, phieu.bo_phan_id)
    don_vi = session.get(AuditDonVi, bo_phan.don_vi_id) if bo_phan else None
    visible_don_vi_ids = _audit_visible_don_vi_ids(_current_user(request), session)
    if visible_don_vi_ids is not None and (not don_vi or don_vi.id not in visible_don_vi_ids):
        raise HTTPException(status_code=403, detail="Không có quyền xem phiếu của đơn vị này")

    detail_rows = session.exec(
        select(IaChiTiet).where(IaChiTiet.phieu_id == phieu_id)
    ).all()
    detail_by_tc = {d.tieu_chi_id: d for d in detail_rows}

    all_bien_map = {b.id: b for b in session.exec(select(AuditBien)).all()}

    loai_filter: list[str] = []
    if phieu.loai in ("5S", "DAY_DU"):
        loai_filter.append("5S")
    if phieu.loai in ("TRUC_QUAN", "DAY_DU"):
        loai_filter.append("TRUC_QUAN")

    sections_result = []
    violation_items = []
    for lv in session.exec(
        select(AuditLinhVuc)
        .where(AuditLinhVuc.loai.in_(loai_filter))
        .order_by(AuditLinhVuc.loai, AuditLinhVuc.thu_tu)
    ).all():
        all_tc_lv = session.exec(
            select(AuditTieuChi).where(AuditTieuChi.linh_vuc_id == lv.id)
        ).all()
        scored_tc = [tc for tc in all_tc_lv if tc.id in detail_by_tc]
        if not scored_tc:
            continue

        sect_loi = 0
        for tc in scored_tc:
            d = detail_by_tc.get(tc.id)
            if not d:
                continue
            sect_loi += d.so_loi
            bien_ten = ""
            if tc.bien_id:
                b = all_bien_map.get(tc.bien_id)
                bien_ten = b.ten_goi if b else ""
            if d.so_loi > 0:
                hinh_anh = _ia_note_image_urls(d.hinh_anh)
                violation_items.append({
                    "chi_tiet_id": d.id,
                    "linh_vuc": lv.ten,
                    "bien_ten": bien_ten,
                    "noi_dung": tc.noi_dung,
                    "huong_dan_items": _huong_dan_items(tc.huong_dan),
                    "so_loi": d.so_loi,
                    "mo_ta": d.mo_ta or "",
                    "hinh_anh": hinh_anh,
                })

        sections_result.append({
            "ma": lv.ma,
            "ten": lv.ten,
            "loai": lv.loai,
            "tong_loi": sect_loi,
            "so_tieu_chi": len(scored_tc),
        })

    return templates.TemplateResponse(
        "ia_result.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "user": _current_user(request),
            "phieu": {
                "id": phieu.id,
                "tong_loi": phieu.tong_loi or 0,
                "nguoi_kiem_tra": phieu.nguoi_kiem_tra or "",
                "ngay": phieu.completed_at.strftime("%d/%m/%Y") if phieu.completed_at else "",
            },
            "bo_phan": {
                "id": bo_phan.id if bo_phan else 0,
                "ten": bo_phan.ten if bo_phan else "",
                "don_vi_ten": don_vi.ma if don_vi else "",
            },
            "sections": sections_result,
            "violation_items": violation_items,
        },
    )


@app.get("/internal-audit/ia/hdkp", response_class=HTMLResponse)
def ia_hdkp(
    request: Request,
    session: Session = Depends(get_session),
    don_vi_id: str = "",
    bo_phan_id: str = "",
    tinh_trang: str = "",
) -> HTMLResponse:
    create_db_and_tables()
    user = _current_user(request)
    if not user:
        return RedirectResponse(url="/login?next=/internal-audit/ia/hdkp", status_code=303)

    from sqlalchemy import text as _text

    visible_don_vi_ids = _audit_visible_don_vi_ids(user, session)
    where_clauses = ["cd.so_loi > 0"]
    params: dict = {}
    if visible_don_vi_ids is not None:
        if visible_don_vi_ids:
            where_clauses.append("dv.id = ANY(:visible_don_vi_ids)")
            params["visible_don_vi_ids"] = list(visible_don_vi_ids)
        else:
            where_clauses.append("1 = 0")
    if bo_phan_id:
        where_clauses.append("bp.id = :bo_phan_id")
        params["bo_phan_id"] = int(bo_phan_id)
    elif don_vi_id:
        where_clauses.append("dv.id = :don_vi_id")
        params["don_vi_id"] = int(don_vi_id)
    if tinh_trang:
        if tinh_trang == "Chưa tiếp nhận":
            where_clauses.append("(h.tinh_trang IS NULL OR h.tinh_trang = 'Chưa tiếp nhận')")
        else:
            where_clauses.append("h.tinh_trang = :tinh_trang")
            params["tinh_trang"] = tinh_trang

    where_sql = " AND ".join(where_clauses)
    rows = session.execute(_text(f"""
        SELECT
            cd.id                                               AS chi_tiet_id,
            cd.phieu_id,
            COALESCE(p.completed_at, p.created_at)::date       AS phieu_ngay,
            bp.ten                                              AS bo_phan_ten,
            dv.ten                                              AS don_vi_ten,
            dv.ma                                               AS don_vi_ma,
            dv.id                                               AS don_vi_id,
            lv.loai                                             AS loai,
            tc.noi_dung                                         AS tieu_chi_noi_dung,
            cd.so_loi                                           AS so_loi,
            COALESCE(cd.mo_ta, '')                              AS ghi_chu,
            cd.hinh_anh                                         AS hinh_anh,
            b.ten_goi                                           AS bien_ten,
            h.id                                                AS hdkp_id,
            COALESCE(h.hanh_dong_kp, '')                        AS hanh_dong_kp,
            COALESCE(h.nguoi_thuc_hien, '')                     AS nguoi_thuc_hien,
            h.thoi_han,
            COALESCE(h.tinh_trang, 'Chưa tiếp nhận')            AS tinh_trang,
            COALESCE(h.created_by, '')                          AS created_by,
            COALESCE(h.updated_by, '')                          AS updated_by,
            h.updated_at                                        AS hdkp_updated_at,
            h.hinh_anh_minh_chung                               AS hinh_anh_minh_chung
        FROM ia_chi_tiet cd
        JOIN ia_phieu_kiem_tra p  ON p.id  = cd.phieu_id
        JOIN audit_5s_bo_phan  bp ON bp.id = p.bo_phan_id
        JOIN audit_5s_don_vi   dv ON dv.id = bp.don_vi_id
        JOIN audit_5s_tieu_chi tc ON tc.id = cd.tieu_chi_id
        JOIN audit_5s_linh_vuc lv ON lv.id = tc.linh_vuc_id
        LEFT JOIN audit_5s_bien b  ON b.id  = tc.bien_id
        LEFT JOIN ia_cap       h  ON h.chi_tiet_id = cd.id
        WHERE {where_sql}
        ORDER BY phieu_ngay DESC, bp.ten, cd.id
    """), params).mappings().fetchall()

    items = []
    for r in rows:
        items.append({
            "id":                 r["chi_tiet_id"],
            "phieu_id":           r["phieu_id"],
            "phieu_ngay":         r["phieu_ngay"].strftime("%d/%m/%Y") if r["phieu_ngay"] else "",
            "bo_phan_ten":        r["bo_phan_ten"],
            "don_vi_ten":         r["don_vi_ten"],
            "don_vi_ma":          r["don_vi_ma"],
            "loai":               r["loai"],
            "loai_label":         _LOAI_LABEL.get(r["loai"], r["loai"]),
            "tieu_chi_noi_dung":  r["tieu_chi_noi_dung"],
            "so_loi":             r["so_loi"] or 0,
            "ghi_chu":            r["ghi_chu"],
            "hinh_anh":           _ia_note_image_urls(r["hinh_anh"]),
            "minh_chung":         _ia_note_image_urls(r["hinh_anh_minh_chung"]),
            "bien_ten":           r["bien_ten"] or "",
            "hanh_dong_kp":       r["hanh_dong_kp"],
            "nguoi_thuc_hien":    r["nguoi_thuc_hien"],
            "thoi_han":           r["thoi_han"].isoformat() if r["thoi_han"] else "",
            "tinh_trang":         r["tinh_trang"],
            "created_by":         r["created_by"],
            "updated_by":         r["updated_by"],
            "hdkp_updated_at":    r["hdkp_updated_at"].strftime("%d/%m/%Y %H:%M") if r["hdkp_updated_at"] else "",
        })

    # Stats
    stats_where = ["cd.so_loi > 0"]
    stats_params: dict = {}
    if visible_don_vi_ids is not None:
        if visible_don_vi_ids:
            stats_where.append("dv.id = ANY(:visible_don_vi_ids)")
            stats_params["visible_don_vi_ids"] = list(visible_don_vi_ids)
        else:
            stats_where.append("1 = 0")
    stats_where_sql = " AND ".join(stats_where)
    all_rows = session.execute(_text("""
        SELECT COALESCE(h.tinh_trang, 'Chưa tiếp nhận') AS ts
        FROM ia_chi_tiet cd
        JOIN ia_phieu_kiem_tra p ON p.id = cd.phieu_id
        JOIN audit_5s_bo_phan bp ON bp.id = p.bo_phan_id
        JOIN audit_5s_don_vi dv ON dv.id = bp.don_vi_id
        LEFT JOIN ia_cap h ON h.chi_tiet_id = cd.id
        WHERE """ + stats_where_sql + """
    """), stats_params).mappings().fetchall()
    chua = sum(1 for r in all_rows if r["ts"] == "Chưa tiếp nhận")
    dang  = sum(1 for r in all_rows if r["ts"] == "Đang thực hiện")
    xong  = sum(1 for r in all_rows if r["ts"] == "Hoàn thành")
    total = len(all_rows)
    pct   = round(xong / total * 100) if total else 0

    don_vi_q = select(AuditDonVi).order_by(AuditDonVi.ma)
    if visible_don_vi_ids is not None:
        if visible_don_vi_ids:
            don_vi_q = don_vi_q.where(AuditDonVi.id.in_(list(visible_don_vi_ids)))
        else:
            don_vi_q = don_vi_q.where(AuditDonVi.id == -1)
    don_vi_list = session.exec(don_vi_q).all()
    bo_phan_list = (
        session.exec(
            select(AuditBoPhan)
            .where(AuditBoPhan.don_vi_id == int(don_vi_id))
            .order_by(AuditBoPhan.ten)
        ).all()
        if don_vi_id and (visible_don_vi_ids is None or int(don_vi_id) in visible_don_vi_ids) else []
    )
    all_bp_q = select(AuditBoPhan).order_by(AuditBoPhan.ten)
    if visible_don_vi_ids is not None:
        if visible_don_vi_ids:
            all_bp_q = all_bp_q.where(AuditBoPhan.don_vi_id.in_(list(visible_don_vi_ids)))
        else:
            all_bp_q = all_bp_q.where(AuditBoPhan.id == -1)
    all_bp = session.exec(all_bp_q).all()
    don_vi_with_bp = [
        {
            "id": dv.id,
            "ma": dv.ma,
            "bo_phan": [{"id": bp.id, "ten": bp.ten} for bp in all_bp if bp.don_vi_id == dv.id],
        }
        for dv in don_vi_list
    ]
    return templates.TemplateResponse("ia_hdkp.html", {
        "request":        request,
        "user":           user,
        "items":          items,
        "stats":          {"chua_xu_ly": chua, "dang_xu_ly": dang, "hoan_thanh": xong, "hoan_thanh_pct": pct},
        "don_vi_list":    don_vi_list,
        "don_vi_with_bp": don_vi_with_bp,
        "bo_phan_list":   bo_phan_list,
        "filter":         {"don_vi_id": don_vi_id, "bo_phan_id": bo_phan_id, "tinh_trang": tinh_trang},
    })


@app.get("/internal-audit/ia/cap", response_class=HTMLResponse)
def ia_cap_redirect(
    request: Request,
    don_vi_id: str = "",
    bo_phan_id: str = "",
    tinh_trang: str = "",
) -> RedirectResponse:
    params = []
    if don_vi_id:
        params.append(f"don_vi_id={don_vi_id}")
    if bo_phan_id:
        params.append(f"bo_phan_id={bo_phan_id}")
    if tinh_trang:
        params.append(f"tinh_trang={tinh_trang}")
    query = f"?{'&'.join(params)}" if params else ""
    return RedirectResponse(url=f"/internal-audit/ia/hdkp{query}", status_code=301)


@app.patch("/api/ia/hdkp")
def upsert_ia_hdkp(request: Request, payload: dict, session: Session = Depends(get_session)):
    """Upsert IA HĐKP record for a violation criterion. key = chi_tiet_id."""
    from sqlalchemy import text as _text
    from datetime import date as _date

    cid = int(payload.get("chi_tiet_id", 0) or payload.get("id", 0) or payload.get("chi_tiet_diem_id", 0))
    if not cid:
        raise HTTPException(status_code=422, detail="chi_tiet_id required")

    # Resolve phieu_id + tieu_chi_id for the row
    ref = session.execute(
        _text("""
            SELECT cd.phieu_id, cd.tieu_chi_id, dv.id AS don_vi_id
            FROM ia_chi_tiet cd
            JOIN ia_phieu_kiem_tra p ON p.id = cd.phieu_id
            JOIN audit_5s_bo_phan bp ON bp.id = p.bo_phan_id
            JOIN audit_5s_don_vi dv ON dv.id = bp.don_vi_id
            WHERE cd.id = :id
        """),
        {"id": cid},
    ).mappings().fetchone()
    if not ref:
        raise HTTPException(status_code=404, detail="ia_chi_tiet not found")
    visible_don_vi_ids = _audit_visible_don_vi_ids(_current_user(request), session)
    if visible_don_vi_ids is not None and ref["don_vi_id"] not in visible_don_vi_ids:
        raise HTTPException(status_code=403, detail="Not allowed for this don_vi")
    user = _current_user(request) or {}
    actor_ma_nv = str(user.get("ma_nv") or "").strip().upper()

    thoi_han_val = payload.get("thoi_han") or None
    if thoi_han_val:
        try:
            thoi_han_val = _date.fromisoformat(thoi_han_val)
        except ValueError:
            thoi_han_val = None

    session.execute(_text("""
        INSERT INTO ia_cap
            (chi_tiet_id, phieu_id, tieu_chi_id,
             hanh_dong_kp, nguoi_thuc_hien, thoi_han, tinh_trang,
             created_by, updated_by, created_at, updated_at)
        VALUES
            (:cid, :pid, :tid,
             :hd, :ntt, :thn, :tt,
             :actor, :actor, NOW(), NOW())
        ON CONFLICT (chi_tiet_id) DO UPDATE SET
            hanh_dong_kp    = COALESCE(NULLIF(:hd,  ''), ia_cap.hanh_dong_kp),
            nguoi_thuc_hien = COALESCE(NULLIF(:ntt, ''), ia_cap.nguoi_thuc_hien),
            thoi_han        = CASE WHEN :thn IS NOT NULL THEN :thn ELSE ia_cap.thoi_han END,
            tinh_trang      = COALESCE(NULLIF(:tt,  ''), ia_cap.tinh_trang),
            created_by      = COALESCE(NULLIF(ia_cap.created_by, ''), NULLIF(:actor, ''), ia_cap.created_by),
            updated_by      = COALESCE(NULLIF(:actor, ''), ia_cap.updated_by),
            updated_at      = NOW()
    """), {
        "cid": cid,
        "pid": ref["phieu_id"],
        "tid": ref["tieu_chi_id"],
        "hd":  payload.get("hanh_dong_kp", ""),
        "ntt": payload.get("nguoi_thuc_hien", ""),
        "thn": thoi_han_val,
        "tt":  payload.get("tinh_trang", ""),
        "actor": actor_ma_nv,
    })
    session.commit()
    return {"ok": True}


@app.post("/api/ia/hdkp/{chi_tiet_id}/images", response_model=HdkpEvidenceResponse)
async def update_ia_hdkp_evidence(
    request: Request,
    chi_tiet_id: int,
    keep_images: str = Form(default="[]"),
    images: list[UploadFile] | None = File(default=None),
    session: Session = Depends(get_session),
) -> HdkpEvidenceResponse:
    """Save evidence photos. The modal PATCHes the HĐKP first, so the record and its audit trail exist."""
    record = session.exec(select(IaCap).where(IaCap.chi_tiet_id == chi_tiet_id)).first()
    if not record:
        raise HTTPException(status_code=404, detail="Cần lưu HĐKP trước khi thêm ảnh minh chứng.")
    _require_visible_phieu(request, session, session.get(IaPhieuKiemTra, record.phieu_id))
    urls = await _update_hdkp_evidence(session, record, "ia_notes", keep_images, images or [])
    return HdkpEvidenceResponse(chi_tiet_id=chi_tiet_id, hinh_anh_minh_chung=urls)


@app.patch("/api/ia/hdkp/score")
def update_ia_hdkp_score(request: Request, payload: dict, session: Session = Depends(get_session)):
    """Update violation count or notes for an IA detail so it can leave or update the HDKP queue."""
    cid = int(payload.get("chi_tiet_id", 0) or payload.get("id", 0) or payload.get("chi_tiet_diem_id", 0))
    try:
        new_violations = int(payload.get("so_loi", payload.get("diem", 0)))
    except (TypeError, ValueError):
        raise HTTPException(status_code=422, detail="Số lỗi không hợp lệ")
    if not cid:
        raise HTTPException(status_code=422, detail="chi_tiet_id required")
    if new_violations < 0:
        raise HTTPException(status_code=422, detail="Số lỗi không thể âm")

    detail = session.get(IaChiTiet, cid)
    if not detail:
        raise HTTPException(status_code=404, detail="ia_chi_tiet not found")

    phieu = session.get(IaPhieuKiemTra, detail.phieu_id)
    bo_phan = session.get(AuditBoPhan, phieu.bo_phan_id) if phieu else None
    visible_don_vi_ids = _audit_visible_don_vi_ids(_current_user(request), session)
    if visible_don_vi_ids is not None and (not bo_phan or bo_phan.don_vi_id not in visible_don_vi_ids):
        raise HTTPException(status_code=403, detail="Not allowed for this don_vi")

    user = _current_user(request) or {}
    actor_ma_nv = str(user.get("ma_nv") or "").strip().upper()
    changed_at = datetime.utcnow().strftime("%Y-%m-%d %H:%M")
    old_violations = detail.so_loi
    note_msg = f"Đã sửa số lỗi: {old_violations} -> {new_violations}"
    if actor_ma_nv:
        note_msg += f" bởi {actor_ma_nv}"
    note_msg += f" lúc {changed_at}"
    extra_note = str(payload.get("ghi_chu") or "").strip()
    if extra_note:
        note_msg += f". Ghi chú: {extra_note}"

    current_note = (detail.mo_ta or "").strip()
    detail.mo_ta = f"{current_note}\n{note_msg}" if current_note else note_msg
    detail.so_loi = new_violations
    session.add(detail)

    # If new_violations == 0, remove the IaCap record
    orphan_evidence: list[str] = []
    if new_violations == 0:
        cap = session.exec(
            select(IaCap).where(IaCap.chi_tiet_id == cid)
        ).first()
        if cap:
            orphan_evidence = _ia_note_image_urls(cap.hinh_anh_minh_chung)
            session.delete(cap)

    # Recalculate tong_loi on IaPhieuKiemTra
    if phieu:
        all_details = session.exec(
            select(IaChiTiet).where(IaChiTiet.phieu_id == phieu.id)
        ).all()
        phieu.tong_loi = sum(d.so_loi for d in all_details if d.id != detail.id) + new_violations
        session.add(phieu)

    session.commit()
    _delete_audit_note_files(orphan_evidence)
    return {"ok": True}


@app.patch("/api/ia/cap/{cap_id}")
async def ia_cap_update(
    request: Request,
    cap_id: int,
    session: Session = Depends(get_session),
):
    create_db_and_tables()
    cap = session.get(IaCap, cap_id)
    if not cap:
        raise HTTPException(status_code=404, detail="CAP không tồn tại")

    body = await request.json()

    user = _current_user(request)
    ma_nv = user.get("ma_nv", "") if user else ""

    if "hanh_dong_kp" in body:
        cap.hanh_dong_kp = str(body["hanh_dong_kp"])
    if "nguoi_thuc_hien" in body:
        cap.nguoi_thuc_hien = str(body["nguoi_thuc_hien"])
    if "thoi_han" in body:
        try:
            cap.thoi_han = date.fromisoformat(body["thoi_han"]) if body["thoi_han"] else None
        except (ValueError, TypeError):
            pass
    if "tinh_trang" in body:
        cap.tinh_trang = str(body["tinh_trang"])
    cap.updated_by = ma_nv
    cap.updated_at = datetime.utcnow()
    session.add(cap)
    session.commit()
    return {"ok": True, "id": cap.id}


@app.delete("/api/ia/phieu/{phieu_id}")
def ia_delete_phieu(
    request: Request,
    phieu_id: int,
    session: Session = Depends(get_session),
):
    if not _is_admin(request):
        raise HTTPException(status_code=403, detail="Only admin can delete")

    create_db_and_tables()
    phieu = session.get(IaPhieuKiemTra, phieu_id)
    if not phieu:
        raise HTTPException(status_code=404, detail="Phiếu không tồn tại")

    session.exec(delete(IaCap).where(IaCap.phieu_id == phieu_id))
    session.exec(delete(IaChiTiet).where(IaChiTiet.phieu_id == phieu_id))
    session.delete(phieu)
    session.commit()

    note_image_dir = static_dir / "ia_notes" / str(phieu_id)
    if note_image_dir.exists() and note_image_dir.is_dir():
        shutil.rmtree(note_image_dir)
    return {"ok": True, "deleted_id": phieu_id}


@app.get("/data")
def legacy_data_redirect() -> RedirectResponse:
    return RedirectResponse(url="/rcp/data", status_code=307)


@app.get("/dashboard")
def legacy_dashboard_redirect() -> RedirectResponse:
    return RedirectResponse(url="/rcp/dashboard", status_code=307)


def _fmt_vnd(value: int) -> str:
    try:
        return f"{int(value):,}".replace(",", ".")
    except Exception:
        return str(value)


def _run_ingest_job(job_id: UUID, xlsx_path: Path) -> None:
    from sqlmodel import Session

    from app.db import engine

    with Session(engine) as session:
        job = session.get(IngestJob, job_id)
        if not job:
            return
        job.status = "running"
        job.started_at = datetime.utcnow()
        session.add(job)
        session.commit()

        try:
            # Set total rows early for UI.
            try:
                from openpyxl import load_workbook

                wb = load_workbook(xlsx_path, data_only=True, read_only=True)
                if "Luong ky nhan thang tong " in wb.sheetnames:
                    expected_total = max(0, wb["Luong ky nhan thang tong "].max_row - 1)
                    job.total_rows = expected_total
                    session.add(job)
                    session.commit()
            except Exception:
                # Non-fatal: progress can still work without total_rows.
                pass

            def _progress(processed_rows: int, inserted: int, invalid: int) -> None:
                # Persist progress using a separate session to avoid interfering with bulk inserts.
                try:
                    with Session(engine) as s2:
                        current = s2.get(IngestJob, job_id)
                        if not current:
                            return
                        current.processed_rows = processed_rows
                        current.inserted = inserted
                        current.invalid = invalid
                        s2.add(current)
                        s2.commit()
                except Exception:
                    return

            with xlsx_path.open("rb") as f:
                counters = ingest_workbook_with_progress(f, session, progress=_progress)
            job.total_rows = counters.total_rows
            job.processed_rows = counters.total_rows
            job.inserted = counters.inserted
            job.skipped = counters.skipped
            job.invalid = counters.invalid
            job.status = "completed"
            job.finished_at = datetime.utcnow()
            job.error = None
            session.add(job)
            session.commit()
        except Exception as exc:
            job.status = "failed"
            job.finished_at = datetime.utcnow()
            job.error = str(exc)
            session.add(job)
            session.commit()


@app.post("/api/ingest/excel", response_model=IngestJobResponse)
async def ingest_excel(
    file: UploadFile = File(...),
    session: Session = Depends(get_session),
) -> IngestJobResponse:
    # Ensure tables exist even if CREATE_TABLES_ON_STARTUP is off.
    create_db_and_tables()
    if not file.filename or not file.filename.lower().endswith(".xlsx"):
        raise HTTPException(status_code=400, detail="Please upload a .xlsx file")

    content = await file.read()
    job = IngestJob(status="pending")
    session.add(job)
    session.commit()
    session.refresh(job)

    xlsx_path = uploads_dir / f"{job.id}.xlsx"
    xlsx_path.write_bytes(content)

    executor.submit(_run_ingest_job, job.id, xlsx_path)
    return IngestJobResponse(job_id=str(job.id))


@app.post("/api/ingest/local", response_model=IngestJobResponse)
def ingest_local(
    path: str = Query(..., description="Local path to .xlsx"),
    session: Session = Depends(get_session),
) -> IngestJobResponse:
    if not settings.allow_local_ingest:
        raise HTTPException(status_code=403, detail="Local ingest disabled (ALLOW_LOCAL_INGEST=false)")
    create_db_and_tables()
    xlsx = Path(path)
    if not xlsx.exists() or xlsx.suffix.lower() != ".xlsx":
        raise HTTPException(status_code=400, detail="Invalid path")
    job = IngestJob(status="pending")
    session.add(job)
    session.commit()
    session.refresh(job)
    executor.submit(_run_ingest_job, job.id, xlsx)
    return IngestJobResponse(job_id=str(job.id))


@app.get("/api/ingest/jobs/{job_id}", response_model=IngestJobStatus)
def ingest_job_status(job_id: str, session: Session = Depends(get_session)) -> IngestJobStatus:
    create_db_and_tables()
    try:
        uid = UUID(job_id)
    except Exception as exc:
        raise HTTPException(status_code=400, detail="Invalid job_id") from exc
    job = session.get(IngestJob, uid)
    if not job:
        raise HTTPException(status_code=404, detail="Job not found")
    return IngestJobStatus(
        job_id=str(job.id),
        status=job.status,
        total_rows=job.total_rows,
        processed_rows=job.processed_rows,
        inserted=job.inserted,
        skipped=job.skipped,
        invalid=job.invalid,
        error=job.error,
    )


@app.get("/api/stats", response_model=StatsResponse)
def stats(
    year: int = Query(..., ge=2000, le=2100),
    month: int = Query(..., ge=1, le=12),
    target: int | None = Query(None, ge=1, le=1_000_000_000, description="Mục tiêu lương (VND); bỏ trống = mục tiêu đã lưu"),
    session: Session = Depends(get_session),
) -> StatsResponse:
    target_vnd = _resolve_target(target)
    _ensure_no_active_ingest(session)
    stats_rows = month_stats(session, year=year, month=month, target_salary_vnd=target_vnd)
    return StatsResponse(year=year, month=month, target_salary_vnd=target_vnd, stats=stats_rows)


@app.get("/api/timeseries", response_model=TimeseriesResponse)
def timeseries(
    year: int = Query(..., ge=2000, le=2100),
    target: int | None = Query(None, ge=1, le=1_000_000_000, description="Mục tiêu lương (VND); bỏ trống = mục tiêu đã lưu"),
    session: Session = Depends(get_session),
) -> TimeseriesResponse:
    target_vnd = _resolve_target(target)
    _ensure_no_active_ingest(session)
    points = year_timeseries(session, year=year, target_salary_vnd=target_vnd)
    return TimeseriesResponse(year=year, target_salary_vnd=target_vnd, points=points)


@app.get("/api/insights", response_model=InsightsResponse)
def insights(
    year: int = Query(..., ge=2000, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    view: str = Query("month", pattern="^(month|year_avg)$"),
    group_name: str | None = Query(None),
    co_so: str | None = Query(None),
    don_vi: str | None = Query(None),
    department: str | None = Query(None),
    hanging_only: bool = Query(False),
    target: int | None = Query(None, ge=1, le=1_000_000_000, description="Mục tiêu lương (VND); bỏ trống = mục tiêu đã lưu"),
    session: Session = Depends(get_session),
) -> InsightsResponse:
    target_vnd = _resolve_target(target)
    _ensure_no_active_ingest(session)
    if view == "year_avg":
        month = None

    by_group, by_month = metric_insights(
        session,
        year=year,
        month=month,
        target_salary_vnd=target_vnd,
        group_filter=group_name,
        co_so=co_so,
        don_vi=don_vi,
        department=department,
        hanging_only=hanging_only,
    )

    return InsightsResponse(
        year=year,
        month=month,
        target_salary_vnd=target_vnd,
        view=view,
        group_filter=group_name,
        by_group=by_group,
        by_month=by_month,
    )


@app.get("/api/headcount", response_model=HeadcountResponse)
def headcount(
    year: int = Query(..., ge=2000, le=2100),
    group_name: str | None = Query(None),
    co_so: str | None = Query(None),
    don_vi: str | None = Query(None),
    department: str | None = Query(None),
    hanging_only: bool = Query(False),
    session: Session = Depends(get_session),
) -> HeadcountResponse:
    _ensure_no_active_ingest(session)
    points = headcount_by_month(
        session,
        year=year,
        group_filter=group_name,
        co_so=co_so,
        don_vi=don_vi,
        department=department,
        hanging_only=hanging_only,
    )
    avg = int(round(sum(p["headcount"] for p in points) / len(points))) if points else 0
    return HeadcountResponse(year=year, group_filter=group_name, points=points, avg_headcount=avg)


@app.get("/api/bu-luong-ratio")
def bu_luong_ratio(
    year: int = Query(..., ge=2000, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    don_vi: str | None = Query(None),
    department: str | None = Query(None),
    session: Session = Depends(get_session),
) -> dict:
    _ensure_no_active_ingest(session)

    q = select(
        PayrollRow.year,
        PayrollRow.month,
        PayrollRow.don_vi,
        PayrollRow.department,
        func.count().label("total"),
        func.count().filter(PayrollRow.bu_du_luong_toi_thieu > 0).label("bu_count"),
    ).where(PayrollRow.year == year).group_by(
        PayrollRow.year, PayrollRow.month, PayrollRow.don_vi, PayrollRow.department,
    )

    if month:
        q = q.where(PayrollRow.month == month)
    if don_vi:
        q = _apply_csv_in(q, PayrollRow.don_vi, don_vi)
    if department:
        q = _apply_csv_in(q, PayrollRow.department, department)

    rows = session.exec(q).all()

    by_month: dict[int, dict] = {}
    for r in rows:
        m = r.month
        if m not in by_month:
            by_month[m] = {"month": m, "total": 0, "bu_count": 0, "details": []}
        by_month[m]["total"] += r.total
        by_month[m]["bu_count"] += r.bu_count
        by_month[m]["details"].append({
            "don_vi": r.don_vi,
            "department": r.department,
            "total": r.total,
            "bu_count": r.bu_count,
            "rate": round(r.bu_count / r.total * 100, 1) if r.total else 0,
        })

    points = []
    for m in sorted(by_month):
        entry = by_month[m]
        entry["rate"] = round(entry["bu_count"] / entry["total"] * 100, 1) if entry["total"] else 0
        points.append(entry)

    overall_total = sum(p["total"] for p in points)
    overall_bu = sum(p["bu_count"] for p in points)

    return {
        "year": year,
        "overall_total": overall_total,
        "overall_bu_count": overall_bu,
        "overall_rate": round(overall_bu / overall_total * 100, 1) if overall_total else 0,
        "points": points,
    }


@app.get("/api/available-months")
def available_months(session: Session = Depends(get_session)) -> list[dict]:
    rows = session.exec(select(PayrollRow.year, PayrollRow.month).distinct().order_by(PayrollRow.year, PayrollRow.month)).all()
    return [{"year": y, "month": m} for (y, m) in rows]


@app.get("/api/trend/monthly-details", response_model=MonthlyDetailsResponse)
def monthly_trend_details(
    year: int = Query(..., ge=2000, le=2100),
    month: int = Query(..., ge=1, le=12),
    group_name: str | None = Query(None),
    co_so: str | None = Query(None),
    don_vi: str | None = Query(None),
    department: str | None = Query(None),
    hanging_only: bool = Query(False),
    session: Session = Depends(get_session),
) -> MonthlyDetailsResponse:
    """
    Drilldown for a month: Đơn vị -> Bộ phận, with avg metric_vnd.
    Uses the same exclusion rule for lãnh đạo departments only.
    """
    _ensure_no_active_ingest(session)

    query = (
        select(
            PayrollRow.don_vi.label("don_vi"),
            PayrollRow.department.label("department"),
            func.count().label("count"),
            func.avg(PayrollRow.metric_vnd).label("avg_vnd"),
        )
        .where(PayrollRow.year == year, PayrollRow.month == month)
    )

    dept_lc = func.lower(PayrollRow.department)
    query = query.where(
        ~(
            dept_lc.like("%lãnh đạo%")
            | dept_lc.like("%lanh dao%")
        )
    )
    query = _apply_csv_in(query, PayrollRow.group_name, group_name)
    if co_so:
        query = query.where(PayrollRow.co_so == co_so)
    query = _apply_csv_in(query, PayrollRow.don_vi, don_vi)
    query = _apply_csv_in(query, PayrollRow.department, department)
    query = _apply_hanging_only(query, hanging_only=hanging_only)

    query = query.group_by(PayrollRow.don_vi, PayrollRow.department).order_by(PayrollRow.don_vi, PayrollRow.department)
    rows = session.exec(query).all()

    # Build hierarchical structure: don_vi -> departments
    by_dv: dict[str, dict] = {}
    for r in rows:
        dv = (r.don_vi or "").strip()
        dep = (r.department or "").strip()
        count = int(r.count or 0)
        avg_vnd = float(r.avg_vnd or 0.0)

        if dv not in by_dv:
            by_dv[dv] = {"sum": 0.0, "count": 0, "departments": []}
        by_dv[dv]["sum"] += avg_vnd * count
        by_dv[dv]["count"] += count
        by_dv[dv]["departments"].append({"department": dep, "avg_vnd": int(round(avg_vnd))})

    items = []
    for dv in sorted(by_dv.keys()):
        total_count = int(by_dv[dv]["count"] or 0)
        weighted_avg = int(round((by_dv[dv]["sum"] / total_count) if total_count else 0.0))
        items.append(
            {
                "don_vi": dv,
                "avg_vnd": weighted_avg,
                "departments": by_dv[dv]["departments"],
            }
        )

    return MonthlyDetailsResponse(year=year, month=month, items=items)


@app.get("/api/participation", response_model=ParticipationResponse)
def participation(
    year: int = Query(..., ge=2000, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    group_name: str | None = Query(None),
    co_so: str | None = Query(None),
    don_vi: str | None = Query(None),
    department: str | None = Query(None),
    hanging_only: bool = Query(False),
    session: Session = Depends(get_session),
) -> ParticipationResponse:
    """
    Count how many distinct `don_vi` participate in the selected scope.
    Excludes departments that contain "lãnh đạo" (case-insensitive).
    """
    _ensure_no_active_ingest(session)
    query = select(func.count(func.distinct(PayrollRow.don_vi))).where(PayrollRow.year == year)
    if month is not None:
        query = query.where(PayrollRow.month == month)

    dept_lc = func.lower(PayrollRow.department)
    query = query.where(~(dept_lc.like("%lãnh đạo%") | dept_lc.like("%lanh dao%")))

    query = _apply_csv_in(query, PayrollRow.group_name, group_name)
    if co_so:
        query = query.where(PayrollRow.co_so == co_so)
    query = _apply_csv_in(query, PayrollRow.don_vi, don_vi)
    query = _apply_csv_in(query, PayrollRow.department, department)
    query = _apply_hanging_only(query, hanging_only=hanging_only)

    count = session.exec(query).one()
    return ParticipationResponse(year=year, month=month, don_vi_count=int(count or 0))


@app.get("/api/below-target-count", response_model=BelowTargetCountResponse)
def below_target_count(
    year: int = Query(..., ge=2000, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    view: str = Query("month", pattern="^(month|year_avg)$"),
    group_name: str | None = Query(None),
    co_so: str | None = Query(None),
    don_vi: str | None = Query(None),
    department: str | None = Query(None),
    hanging_only: bool = Query(False),
    target: int | None = Query(None, ge=1, le=1_000_000_000, description="Mục tiêu lương (VND); bỏ trống = mục tiêu đã lưu"),
    session: Session = Depends(get_session),
) -> BelowTargetCountResponse:
    target_vnd = _resolve_target(target)
    _ensure_no_active_ingest(session)
    if view == "year_avg":
        month = None

    dept_lc = func.lower(PayrollRow.department)

    if month is not None:
        q = select(func.count(func.distinct(PayrollRow.manv))).where(
            PayrollRow.year == year,
            PayrollRow.month == month,
            PayrollRow.metric_vnd < target_vnd,
        )
        q = q.where(~(dept_lc.like("%lãnh đạo%") | dept_lc.like("%lanh dao%")))
        q = _apply_csv_in(q, PayrollRow.group_name, group_name)
        if co_so:
            q = q.where(PayrollRow.co_so == co_so)
        q = _apply_csv_in(q, PayrollRow.don_vi, don_vi)
        q = _apply_csv_in(q, PayrollRow.department, department)
        q = _apply_hanging_only(q, hanging_only=hanging_only)
        below = int(session.exec(q).one() or 0)
        return BelowTargetCountResponse(
            year=year,
            month=month,
            view="month",
            target_salary_vnd=target_vnd,
            below_count=below,
        )

    # year_avg (dashboard month=all): sum of monthly distinct employees below target (not average).
    monthly = (
        select(
            PayrollRow.month.label("month"),
            func.count(func.distinct(PayrollRow.manv)).label("cnt"),
        )
        .where(PayrollRow.year == year, PayrollRow.metric_vnd < target_vnd)
    )
    monthly = monthly.where(~(dept_lc.like("%lãnh đạo%") | dept_lc.like("%lanh dao%")))
    monthly = _apply_csv_in(monthly, PayrollRow.group_name, group_name)
    if co_so:
        monthly = monthly.where(PayrollRow.co_so == co_so)
    monthly = _apply_csv_in(monthly, PayrollRow.don_vi, don_vi)
    monthly = _apply_csv_in(monthly, PayrollRow.department, department)
    monthly = _apply_hanging_only(monthly, hanging_only=hanging_only)
    monthly = monthly.group_by(PayrollRow.month)
    rows = session.exec(monthly).all()
    below_total = int(sum(int(r.cnt or 0) for r in rows))  # type: ignore[attr-defined]
    return BelowTargetCountResponse(
        year=year,
        month=None,
        view="year_avg",
        target_salary_vnd=target_vnd,
        below_count=below_total,
    )


@app.get("/api/employees/below-target", response_model=EmployeeBelowTargetResponse)
def employees_below_target(
    year: int = Query(..., ge=2000, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    view: str = Query("month", pattern="^(month|year_avg|year_sum)$"),
    group_name: str | None = Query(None),
    co_so: str | None = Query(None),
    don_vi: str | None = Query(None),
    department: str | None = Query(None),
    exclude_don_vi: str | None = Query(None, description="CSV, exact match"),
    exclude_department: str | None = Query(None, description="CSV, exact match"),
    hanging_only: bool = Query(False),
    limit: int = Query(50, ge=1, le=500),
    offset: int = Query(0, ge=0),
    target: int | None = Query(None, ge=1, le=1_000_000_000, description="Mục tiêu lương (VND); bỏ trống = mục tiêu đã lưu"),
    session: Session = Depends(get_session),
) -> EmployeeBelowTargetResponse:
    target_vnd = _resolve_target(target)
    _ensure_no_active_ingest(session)
    if view in ("year_avg", "year_sum"):
        month = None
    elif month is None:
        raise HTTPException(status_code=400, detail="month is required when view=month")

    dept_lc = func.lower(PayrollRow.department)
    ex_dv = _split_multi(exclude_don_vi)
    ex_dep = _split_multi(exclude_department)

    if month is not None:
        base = select(PayrollRow).where(
            PayrollRow.year == year,
            PayrollRow.month == month,
            PayrollRow.metric_vnd < target_vnd,
        )
        base = base.where(~(dept_lc.like("%lãnh đạo%") | dept_lc.like("%lanh dao%")))
        base = _apply_hanging_only(base, hanging_only=hanging_only)
        base = _apply_csv_in(base, PayrollRow.group_name, group_name)
        if co_so:
            base = base.where(PayrollRow.co_so == co_so)
        base = _apply_csv_in(base, PayrollRow.don_vi, don_vi)
        base = _apply_csv_in(base, PayrollRow.department, department)
        if ex_dv:
            base = base.where(~func.trim(PayrollRow.don_vi).in_(ex_dv))
        if ex_dep:
            base = base.where(~func.trim(PayrollRow.department).in_(ex_dep))

        total = int(session.exec(select(func.count()).select_from(base.subquery())).one() or 0)
        q = (
            select(
                PayrollRow.manv,
                PayrollRow.full_name,
                PayrollRow.don_vi,
                PayrollRow.department,
                PayrollRow.metric_vnd,
            )
            .where(
                PayrollRow.year == year,
                PayrollRow.month == month,
                PayrollRow.metric_vnd < target_vnd,
            )
        )
        q = q.where(~(dept_lc.like("%lãnh đạo%") | dept_lc.like("%lanh dao%")))
        q = _apply_hanging_only(q, hanging_only=hanging_only)
        q = _apply_csv_in(q, PayrollRow.group_name, group_name)
        if co_so:
            q = q.where(PayrollRow.co_so == co_so)
        q = _apply_csv_in(q, PayrollRow.don_vi, don_vi)
        q = _apply_csv_in(q, PayrollRow.department, department)
        if ex_dv:
            q = q.where(~func.trim(PayrollRow.don_vi).in_(ex_dv))
        if ex_dep:
            q = q.where(~func.trim(PayrollRow.department).in_(ex_dep))
        q = q.order_by(PayrollRow.metric_vnd.asc(), PayrollRow.full_name.asc()).offset(offset).limit(limit)
        rows = session.exec(q).all()

        items = [
            EmployeeBelowTargetItem(
                manv=str(r.manv or ""),
                full_name=str(r.full_name or ""),
                don_vi=str(r.don_vi or ""),
                department=str(r.department or ""),
                month=int(month or 0),
                metric_vnd=int(r.metric_vnd or 0),
            )
            for r in rows
        ]
        return EmployeeBelowTargetResponse(
            year=year,
            month=month,
            view="month",
            target_salary_vnd=target_vnd,
            total=total,
            limit=limit,
            offset=offset,
            rows=items,
        )

    if view == "year_avg":
        grouped = (
            select(
                PayrollRow.manv.label("manv"),
                func.max(PayrollRow.full_name).label("full_name"),
                func.max(PayrollRow.don_vi).label("don_vi"),
                func.max(PayrollRow.department).label("department"),
                func.avg(PayrollRow.metric_vnd).label("avg_vnd"),
            )
            .where(PayrollRow.year == year)
        )
        grouped = grouped.where(~(dept_lc.like("%lãnh đạo%") | dept_lc.like("%lanh dao%")))
        grouped = _apply_hanging_only(grouped, hanging_only=hanging_only)
        grouped = _apply_csv_in(grouped, PayrollRow.group_name, group_name)
        if co_so:
            grouped = grouped.where(PayrollRow.co_so == co_so)
        grouped = _apply_csv_in(grouped, PayrollRow.don_vi, don_vi)
        grouped = _apply_csv_in(grouped, PayrollRow.department, department)
        if ex_dv:
            grouped = grouped.where(~func.trim(PayrollRow.don_vi).in_(ex_dv))
        if ex_dep:
            grouped = grouped.where(~func.trim(PayrollRow.department).in_(ex_dep))
        grouped = grouped.group_by(PayrollRow.manv).having(func.avg(PayrollRow.metric_vnd) < target_vnd)
        subq = grouped.subquery()
        total = int(session.exec(select(func.count()).select_from(subq)).one() or 0)
        page = session.exec(
            select(subq.c.manv, subq.c.full_name, subq.c.don_vi, subq.c.department, subq.c.avg_vnd)
            .order_by(subq.c.avg_vnd.asc(), subq.c.full_name.asc())
            .offset(offset)
            .limit(limit)
        ).all()
        items = [
            EmployeeBelowTargetItem(
                manv=str(r.manv or ""),
                full_name=str(r.full_name or ""),
                don_vi=str(r.don_vi or ""),
                department=str(r.department or ""),
                month=None,
                metric_vnd=int(round(float(r.avg_vnd or 0.0))),
            )
            for r in page
        ]
        return EmployeeBelowTargetResponse(
            year=year,
            month=None,
            view="year_avg",
            target_salary_vnd=target_vnd,
            total=total,
            limit=limit,
            offset=offset,
            rows=items,
        )

    # view == "year_sum": list employee-month rows below target (so totals match donut/table sums).
    q = (
        select(
            PayrollRow.manv,
            PayrollRow.full_name,
            PayrollRow.don_vi,
            PayrollRow.department,
            PayrollRow.month,
            PayrollRow.metric_vnd,
        )
        .where(PayrollRow.year == year, PayrollRow.metric_vnd < target_vnd)
    )
    q = q.where(~(dept_lc.like("%lãnh đạo%") | dept_lc.like("%lanh dao%")))
    q = _apply_hanging_only(q, hanging_only=hanging_only)
    q = _apply_csv_in(q, PayrollRow.group_name, group_name)
    if co_so:
        q = q.where(PayrollRow.co_so == co_so)
    q = _apply_csv_in(q, PayrollRow.don_vi, don_vi)
    q = _apply_csv_in(q, PayrollRow.department, department)
    if ex_dv:
        q = q.where(~func.trim(PayrollRow.don_vi).in_(ex_dv))
    if ex_dep:
        q = q.where(~func.trim(PayrollRow.department).in_(ex_dep))

    total = int(session.exec(select(func.count()).select_from(q.subquery())).one() or 0)
    rows = session.exec(q.order_by(PayrollRow.month.asc(), PayrollRow.metric_vnd.asc(), PayrollRow.full_name.asc()).offset(offset).limit(limit)).all()
    items = [
        EmployeeBelowTargetItem(
            manv=str(r.manv or ""),
            full_name=str(r.full_name or ""),
            don_vi=str(r.don_vi or ""),
            department=str(r.department or ""),
            month=int(r.month or 0) if r.month is not None else None,
            metric_vnd=int(r.metric_vnd or 0),
        )
        for r in rows
    ]
    return EmployeeBelowTargetResponse(
        year=year,
        month=None,
        view="year_sum",
        target_salary_vnd=target_vnd,
        total=total,
        limit=limit,
        offset=offset,
        rows=items,
    )


@app.get("/api/headcount-unique", response_model=HeadcountUniqueResponse)
def headcount_unique(
    year: int = Query(..., ge=2000, le=2100),
    group_name: str | None = Query(None),
    co_so: str | None = Query(None),
    don_vi: str | None = Query(None),
    department: str | None = Query(None),
    hanging_only: bool = Query(False),
    session: Session = Depends(get_session),
) -> HeadcountUniqueResponse:
    _ensure_no_active_ingest(session)
    dept_lc = func.lower(PayrollRow.department)
    q = select(func.count(func.distinct(PayrollRow.manv))).where(PayrollRow.year == year)
    q = q.where(~(dept_lc.like("%lãnh đạo%") | dept_lc.like("%lanh dao%")))
    q = _apply_csv_in(q, PayrollRow.group_name, group_name)
    if co_so:
        q = q.where(PayrollRow.co_so == co_so)
    q = _apply_csv_in(q, PayrollRow.don_vi, don_vi)
    q = _apply_csv_in(q, PayrollRow.department, department)
    q = _apply_hanging_only(q, hanging_only=hanging_only)
    headcount = int(session.exec(q).one() or 0)
    return HeadcountUniqueResponse(year=year, headcount=headcount)


@app.get("/api/below-target/breakdown", response_model=BelowTargetBreakdownResponse)
def below_target_breakdown(
    year: int = Query(..., ge=2000, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    view: str = Query("month", pattern="^(month|year_avg)$"),
    group_name: str | None = Query(None),
    co_so: str | None = Query(None),
    don_vi: str | None = Query(None),
    department: str | None = Query(None),
    hanging_only: bool = Query(False),
    target: int | None = Query(None, ge=1, le=1_000_000_000, description="Mục tiêu lương (VND); bỏ trống = mục tiêu đã lưu"),
    session: Session = Depends(get_session),
) -> BelowTargetBreakdownResponse:
    """
    Breakdown of employees below target:
    - If don_vi is not selected: donut shows counts by don_vi
    - If don_vi is selected: donut shows top 5 departments within that don_vi

    Count semantics:
    - view=month: distinct employees below target in the selected month
    - view=year_avg (month=None): average monthly distinct employees below target
    Sparkline always shows month-by-month counts within the selected year.
    """
    target_vnd = _resolve_target(target)
    _ensure_no_active_ingest(session)
    if view == "year_avg":
        month = None
    elif month is None:
        raise HTTPException(status_code=400, detail="month is required when view=month")

    dept_lc = func.lower(PayrollRow.department)

    # Build a month-by-month matrix for the whole year (to support sparklines + month selection).
    q = (
        select(
            PayrollRow.month.label("month"),
            func.trim(PayrollRow.don_vi).label("don_vi"),
            func.trim(PayrollRow.department).label("department"),
            func.count(func.distinct(PayrollRow.manv)).label("cnt"),
        )
        .where(PayrollRow.year == year, PayrollRow.metric_vnd < target_vnd)
    )
    q = q.where(~(dept_lc.like("%lãnh đạo%") | dept_lc.like("%lanh dao%")))
    q = _apply_hanging_only(q, hanging_only=hanging_only)
    q = _apply_csv_in(q, PayrollRow.group_name, group_name)
    if co_so:
        q = q.where(PayrollRow.co_so == co_so)
    q = _apply_csv_in(q, PayrollRow.don_vi, don_vi)
    q = _apply_csv_in(q, PayrollRow.department, department)
    q = q.group_by(PayrollRow.month, PayrollRow.don_vi, PayrollRow.department)

    rows = session.exec(q).all()

    months = sorted({int(r.month or 0) for r in rows if int(r.month or 0) > 0})  # type: ignore[attr-defined]
    if not months:
        return BelowTargetBreakdownResponse(
            year=year,
            month=month,
            view=view if month is not None else "year_avg",
            target_salary_vnd=target_vnd,
            mode="department" if don_vi else "don_vi",
            months=[],
            total=0,
            donut=[],
            table=[],
        )

    month_index = {m: i for i, m in enumerate(months)}

    # Table matrix by (don_vi, department)
    matrix: dict[tuple[str, str], list[int]] = {}
    for r in rows:
        m = int(r.month or 0)  # type: ignore[attr-defined]
        if m not in month_index:
            continue
        dv = (r.don_vi or "").strip()  # type: ignore[attr-defined]
        dep = (r.department or "").strip()  # type: ignore[attr-defined]
        key = (dv, dep)
        if key not in matrix:
            matrix[key] = [0 for _ in months]
        matrix[key][month_index[m]] = int(r.cnt or 0)  # type: ignore[attr-defined]

    # Helper to derive a single "count" value for month view.
    def _month_value(vals: list[int]) -> int:
        idx = month_index.get(month or 0)
        return int(vals[idx]) if idx is not None else 0

    # Donut
    # - If exactly 1 đơn vị is selected: show top departments within that đơn vị
    # - Otherwise: show distribution by đơn vị (even if filtered to multiple đơn vị)
    don_vi_values = _split_multi(don_vi)
    donut_mode = "department" if (don_vi_values and len(don_vi_values) == 1) else "don_vi"
    donut_counts: dict[str, list[int]] = {}
    for (dv, dep), vals in matrix.items():
        key = dep if donut_mode == "department" else dv
        if key not in donut_counts:
            donut_counts[key] = [0 for _ in months]
        donut_counts[key] = [a + b for a, b in zip(donut_counts[key], vals)]

    if month is not None:
        donut_items_all = [(label, _month_value(vals)) for label, vals in donut_counts.items()]
        donut_items_all = [(l, c) for (l, c) in donut_items_all if c > 0]
        donut_items_all.sort(key=lambda x: x[1], reverse=True)
        total_all = int(sum(c for (_l, c) in donut_items_all))
        alloc_map = {str(l): int(c) for (l, c) in donut_items_all}
    else:
        # month=all: sum across all months (not average) to align with count.
        donut_items_all = [(label, int(sum(vals))) for label, vals in donut_counts.items()]
        donut_items_all = [(l, c) for (l, c) in donut_items_all if c > 0]
        donut_items_all.sort(key=lambda x: x[1], reverse=True)
        total_all = int(sum(c for (_l, c) in donut_items_all))
        alloc_map = {str(l): int(c) for (l, c) in donut_items_all}

    limit = 5 if donut_mode == "department" else 8
    donut_top = donut_items_all[:limit]
    sum_top = int(sum(c for (_l, c) in donut_top))
    remainder = max(0, total_all - sum_top)
    donut_items = donut_top + ([("Khác", remainder)] if remainder > 0 else [])

    donut = [BelowTargetDonutItem(label=(l or "(Trống)"), count=int(c)) for (l, c) in donut_items if int(c) > 0]
    total = total_all

    # Table rows (top 25)
    table_rows: list[BelowTargetTableRow] = []
    if month is None:
        for (dv, dep), vals in matrix.items():
            c = int(sum(vals))
            if c <= 0:
                continue
            table_rows.append(
                BelowTargetTableRow(
                    don_vi=dv or "(Trống)",
                    department=dep or "(Trống)",
                    count=c,
                    sparkline=[int(v) for v in vals],
                )
            )
    else:
        for (dv, dep), vals in matrix.items():
            c = _month_value(vals)
            if c <= 0:
                continue
            table_rows.append(
                BelowTargetTableRow(
                    don_vi=dv or "(Trống)",
                    department=dep or "(Trống)",
                    count=int(c),
                    sparkline=[int(v) for v in vals],
                )
            )
    # IMPORTANT:
    # The UI groups table rows by `don_vi`. If we truncate by department rows first,
    # totals per `don_vi` will be undercounted and won't match the donut counts.
    # So we keep full department rows, then take top 25 `don_vi` by total, and
    # return all departments within those top `don_vi`.
    dv_totals: dict[str, int] = {}
    for r in table_rows:
        dv_totals[r.don_vi] = dv_totals.get(r.don_vi, 0) + int(r.count or 0)
    top_dv = {dv for (dv, _c) in sorted(dv_totals.items(), key=lambda x: x[1], reverse=True)[:25]}
    table_rows = [r for r in table_rows if r.don_vi in top_dv]
    table_rows.sort(key=lambda r: r.count, reverse=True)

    return BelowTargetBreakdownResponse(
        year=year,
        month=month,
        view="month" if month is not None else "year_avg",
        target_salary_vnd=target_vnd,
        mode=donut_mode,
        months=months,
        total=total,
        donut=donut,
        table=table_rows,
    )


@app.get("/api/filters", response_model=FilterOptionsResponse)
def filter_options(
    year: int = Query(..., ge=2000, le=2100),
    group_name: str | None = Query(None),
    co_so: str | None = Query(None),
    don_vi: str | None = Query(None),
    department: str | None = Query(None),
    hanging_only: bool = Query(False),
    session: Session = Depends(get_session),
) -> FilterOptionsResponse:
    _ensure_no_active_ingest(session)

    # Faceted filter options:
    # - Months: apply all selected filters (except month itself; month not a param here)
    # - Each dimension's option list ignores its own current selection so users can switch
    #   without having to reset to "Tất cả" first (e.g., co_so list still shows both).
    def _base() -> any:
        q = select(PayrollRow).where(PayrollRow.year == year)
        dept_lc = func.lower(PayrollRow.department)
        q = q.where(
            ~(
                dept_lc.like("%lãnh đạo%")
                | dept_lc.like("%lanh dao%")
            )
        )
        q = _apply_hanging_only(q, hanging_only=hanging_only)
        q = _apply_csv_in(q, PayrollRow.group_name, group_name)
        return q

    def _distinct_list(q: any, field_name: str) -> list:
        subq = q.subquery()
        col = getattr(subq.c, field_name)
        return session.exec(select(col).distinct().order_by(col)).all()

    # months uses all selections
    q_months = _base()
    if co_so:
        q_months = q_months.where(PayrollRow.co_so == co_so)
    q_months = _apply_csv_in(q_months, PayrollRow.don_vi, don_vi)
    q_months = _apply_csv_in(q_months, PayrollRow.department, department)
    months = _distinct_list(q_months, "month")

    # co_so is a derived dimension with only two values.
    # Always return both so users can switch directly without resetting other filters.
    co_so_values = CO_SO_OPTIONS

    # don_vi ignores don_vi selection
    q_don_vi = _base()
    if co_so:
        q_don_vi = q_don_vi.where(PayrollRow.co_so == co_so)
    q_don_vi = _apply_csv_in(q_don_vi, PayrollRow.department, department)
    don_vi_values = _distinct_list(q_don_vi, "don_vi")

    # departments ignores department selection
    q_dept = _base()
    if co_so:
        q_dept = q_dept.where(PayrollRow.co_so == co_so)
    q_dept = _apply_csv_in(q_dept, PayrollRow.don_vi, don_vi)
    dept_values = _distinct_list(q_dept, "department")

    return FilterOptionsResponse(
        year=year,
        months=[int(m) for m in months if m is not None],
        co_so=[str(x) for x in co_so_values if x],
        don_vi=[str(x) for x in don_vi_values if x],
        departments=[str(x) for x in dept_values if x],
    )


@app.get("/api/payroll", response_model=PayrollListResponse)
def payroll_rows(
    year: int = Query(..., ge=2000, le=2100),
    month: int = Query(..., ge=1, le=12),
    limit: int = Query(50, ge=1, le=200),
    offset: int = Query(0, ge=0),
    group_name: str | None = Query(None),
    manv: str | None = Query(None, description="Contains"),
    department: str | None = Query(None, description="Contains"),
    co_so: str | None = Query(None),
    don_vi: str | None = Query(None),
    hanging_only: bool = Query(False),
    session: Session = Depends(get_session),
) -> PayrollListResponse:
    _ensure_no_active_ingest(session)
    query = select(PayrollRow).where(PayrollRow.year == year, PayrollRow.month == month)
    dept_lc = func.lower(PayrollRow.department)
    query = query.where(
        ~(
            dept_lc.like("%lãnh đạo%")
            | dept_lc.like("%lanh dao%")
        )
    )
    query = _apply_csv_in(query, PayrollRow.group_name, group_name)
    if co_so:
        query = query.where(PayrollRow.co_so == co_so)
    query = _apply_csv_in(query, PayrollRow.don_vi, don_vi)
    query = _apply_hanging_only(query, hanging_only=hanging_only)
    if manv:
        query = query.where(PayrollRow.manv.ilike(f"%{manv.strip()}%"))
    # department supports multi-select via CSV (exact match). If not multi, keep "contains" behavior.
    dept_values = _split_multi(department)
    if dept_values and len(dept_values) > 1:
        query = query.where(PayrollRow.department.in_(dept_values))
    elif department:
        query = query.where(PayrollRow.department.ilike(f"%{department.strip()}%"))

    total = session.exec(select(func.count()).select_from(query.subquery())).one()
    rows = session.exec(query.order_by(PayrollRow.manv).offset(offset).limit(limit)).all()
    out = [
        PayrollRowOut(
            year=r.year,
            month=r.month,
            ttbp=r.ttbp,
            don_vi=r.don_vi,
            co_so=r.co_so,
            department=r.department,
            manv=r.manv,
            full_name=r.full_name,
            job_title=r.job_title,
            group_name=r.group_name,
            metric_vnd=r.metric_vnd,
        )
        for r in rows
    ]
    return PayrollListResponse(year=year, month=month, total=int(total or 0), limit=limit, offset=offset, rows=out)


@app.delete("/api/payroll/month")
def delete_payroll_month(
    request: Request,
    year: int = Query(..., ge=2000, le=2100),
    month: int = Query(..., ge=1, le=12),
    session: Session = Depends(get_session),
) -> dict:
    if not _is_admin(request):
        raise HTTPException(status_code=403, detail="Only admin can delete payroll data")
    create_db_and_tables()
    _ensure_no_active_ingest(session)

    total = session.exec(
        select(func.count()).select_from(PayrollRow).where(
            PayrollRow.year == year,
            PayrollRow.month == month,
        )
    ).one()
    deleted = int(total or 0)
    if deleted:
        session.exec(
            delete(PayrollRow).where(
                PayrollRow.year == year,
                PayrollRow.month == month,
            )
        )
        session.commit()

    return {"ok": True, "year": year, "month": month, "deleted": deleted}


@app.get("/api/debug/db")
def debug_db(session: Session = Depends(get_session)) -> dict:
    """
    Lightweight diagnostics for connectivity + whether any rows were ingested.
    """
    create_db_and_tables()
    row_count = session.exec(select(func.count()).select_from(PayrollRow)).one()
    # Avoid returning rows; just counts and distinct months.
    months = session.exec(
        select(PayrollRow.year, PayrollRow.month).distinct().order_by(PayrollRow.year, PayrollRow.month)
    ).all()
    return {"ok": True, "row_count": int(row_count or 0), "months": [{"year": y, "month": m} for (y, m) in months]}


@app.get("/api/hanging-lines", response_model=HangingLineListResponse)
def list_hanging_lines(
    don_vi: str | None = Query(None),
    session: Session = Depends(get_session),
) -> HangingLineListResponse:
    """
    Danh sách bộ phận đã được khai báo là "chuyền treo".
    """
    create_db_and_tables()
    q = select(HangingLine)
    if don_vi:
        q = q.where(HangingLine.don_vi == don_vi)
    q = q.order_by(HangingLine.don_vi, HangingLine.department, HangingLine.id)
    items = session.exec(q).all()
    return HangingLineListResponse(
        items=[
            HangingLineItem(
                id=int(x.id or 0),
                don_vi=x.don_vi,
                department=x.department,
                ngay_ap_dung=x.ngay_ap_dung.isoformat(),
                created_at=x.created_at.isoformat(),
            )
            for x in items
        ]
    )


@app.post("/api/hanging-lines", response_model=HangingLineItem)
def add_hanging_line(
    don_vi: str = Form(...),
    department: str = Form(...),
    ngay_ap_dung: str | None = Form(None),
    session: Session = Depends(get_session),
) -> HangingLineItem:
    """
    Thêm 1 bộ phận vào danh sách "chuyền treo" theo cặp (don_vi, department).
    Chống trùng theo unique index.
    """
    create_db_and_tables()
    dv = (don_vi or "").strip()
    dep = (department or "").strip()
    if not dv or not dep:
        raise HTTPException(status_code=422, detail="don_vi và department là bắt buộc")

    now = datetime.utcnow()
    applied = date.today()
    if ngay_ap_dung and ngay_ap_dung.strip():
        try:
            applied = date.fromisoformat(ngay_ap_dung.strip())
        except Exception:
            raise HTTPException(status_code=422, detail="ngay_ap_dung không hợp lệ (YYYY-MM-DD)")
    t = HangingLine.__table__
    stmt = (
        pg_insert(t)
        .values(don_vi=dv, department=dep, ngay_ap_dung=applied, created_at=now)
        .on_conflict_do_nothing(index_elements=["don_vi", "department"])
        .returning(t.c.id, t.c.don_vi, t.c.department, t.c.ngay_ap_dung, t.c.created_at)
    )
    row = session.exec(stmt).first()
    if row is None:
        # Already exists; fetch existing row
        existing = session.exec(
            select(HangingLine).where(HangingLine.don_vi == dv, HangingLine.department == dep).limit(1)
        ).first()
        if existing is None:
            raise HTTPException(status_code=500, detail="Không thể tạo hanging_line")
        return HangingLineItem(
            id=int(existing.id or 0),
            don_vi=existing.don_vi,
            department=existing.department,
            ngay_ap_dung=existing.ngay_ap_dung.isoformat(),
            created_at=existing.created_at.isoformat(),
        )

    # row is a sqlalchemy Row, access by attribute/index
    hid, hdv, hdep, happlied, hcreated = row
    session.commit()
    return HangingLineItem(
        id=int(hid),
        don_vi=str(hdv),
        department=str(hdep),
        ngay_ap_dung=happlied.isoformat() if happlied else applied.isoformat(),
        created_at=hcreated.isoformat() if hcreated else datetime.utcnow().isoformat(),
    )


@app.delete("/api/hanging-lines/{line_id}")
def delete_hanging_line(
    line_id: int,
    session: Session = Depends(get_session),
) -> dict:
    create_db_and_tables()
    item = session.get(HangingLine, line_id)
    if not item:
        raise HTTPException(status_code=404, detail="Not found")
    session.delete(item)
    session.commit()
    return {"ok": True, "deleted_id": line_id}


# ---------------------------------------------------------------------------
# Avg-Salary (lương bình quân ngày) — queries cm_daily table
# ---------------------------------------------------------------------------

@app.get("/api/avg-salary/filters")
def avg_salary_filters(
    year: int = Query(..., ge=2024, le=2100),
) -> dict:
    with avg_salary_engine.connect() as conn:
        rows = conn.execute(
            text(
                "SELECT DISTINCT EXTRACT(MONTH FROM ngay_chung_tu)::int AS m, "
                "       xi_nghiep, \"to\" AS to_sx "
                "FROM cm_daily "
                "WHERE EXTRACT(YEAR FROM ngay_chung_tu) = :year "
                "  AND luong_bq IS NOT NULL AND luong_bq < :threshold "
                "ORDER BY m"
            ),
            {"year": year, "threshold": settings.wage_threshold},
        ).fetchall()
    months = sorted({r.m for r in rows})
    xi_nghiep = sorted({r.xi_nghiep for r in rows if r.xi_nghiep})
    to_sx = sorted({r.to_sx for r in rows if r.to_sx})
    unit_teams: dict[str, list[str]] = {}
    for r in rows:
        if r.xi_nghiep and r.to_sx:
            unit_teams.setdefault(r.xi_nghiep, set()).add(r.to_sx)
    unit_teams_sorted = {k: sorted(v) for k, v in unit_teams.items()}
    return {"year": year, "months": months, "xi_nghiep": xi_nghiep, "to_sx": to_sx, "unit_teams": unit_teams_sorted}


@app.get("/api/avg-salary/rows")
def avg_salary_rows(
    year: int = Query(..., ge=2024, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    xi_nghiep: str | None = Query(None),
    to_sx: str | None = Query(None),
    session: Session = Depends(get_session),
) -> dict:
    conditions = [
        "EXTRACT(YEAR FROM ngay_chung_tu) = :year",
        "luong_bq IS NOT NULL",
        "luong_bq < :threshold",
    ]
    params: dict = {"year": year, "threshold": settings.wage_threshold}
    if month:
        conditions.append("EXTRACT(MONTH FROM ngay_chung_tu) = :month")
        params["month"] = month
    if xi_nghiep:
        conditions.append("xi_nghiep = :xi_nghiep")
        params["xi_nghiep"] = xi_nghiep
    if to_sx:
        conditions.append("\"to\" = :to_sx")
        params["to_sx"] = to_sx

    where = " AND ".join(conditions)
    sql = text(
        f"SELECT ngay_chung_tu::date AS ngay_chung_tu, "
        f"       xi_nghiep, \"to\" AS to_sx, khach_hang, ma_hang, "
        f"       ngay_rc::date AS ngay_rc, luong_bq "
        f"FROM cm_daily "
        f"WHERE {where} "
        f"ORDER BY ngay_chung_tu DESC, xi_nghiep, \"to\""
    )

    with avg_salary_engine.connect() as conn:
        result = conn.execute(sql, params).fetchall()

    # Load notes from main DB
    notes_map: dict[tuple, tuple[str, str]] = {}
    all_notes = session.exec(select(AvgSalaryNote)).all()
    for n in all_notes:
        key = (str(n.ngay_chung_tu), n.xi_nghiep, n.to_sx, n.ma_hang)
        notes_map[key] = (n.ly_do, n.ghi_chu)

    rows = []
    dates_set: set[str] = set()
    units_set: set[str] = set()
    min_wage: int | None = None
    for r in result:
        d = str(r.ngay_chung_tu)
        dates_set.add(d)
        units_set.add(r.xi_nghiep)
        w = int(r.luong_bq)
        if min_wage is None or w < min_wage:
            min_wage = w
        note_key = (d, r.xi_nghiep, r.to_sx, r.ma_hang or "")
        ly_do, ghi_chu = notes_map.get(note_key, ("", ""))
        rows.append({
            "ngay_chung_tu": d,
            "xi_nghiep": r.xi_nghiep,
            "to_sx": r.to_sx,
            "khach_hang": r.khach_hang or "",
            "ma_hang": r.ma_hang or "",
            "ngay_rc": str(r.ngay_rc) if r.ngay_rc else None,
            "luong_bq": w,
            "ly_do": ly_do,
            "ghi_chu": ghi_chu,
        })

    return {
        "year": year,
        "total_rows": len(rows),
        "total_days": len(dates_set),
        "total_units": len(units_set),
        "min_wage": min_wage,
        "rows": rows,
    }


@app.post("/api/avg-salary/notes")
def upsert_avg_salary_note(
    request: Request,
    payload: dict,
    session: Session = Depends(get_session),
) -> dict:
    user = _current_user(request)
    ma_nv = user.get("ma_nv", "") if user else ""

    existing = session.exec(
        select(AvgSalaryNote).where(
            AvgSalaryNote.xi_nghiep == payload["xi_nghiep"],
            AvgSalaryNote.to_sx == payload["to_sx"],
            AvgSalaryNote.ngay_chung_tu == date.fromisoformat(payload["ngay_chung_tu"]),
            AvgSalaryNote.ma_hang == (payload.get("ma_hang") or ""),
        )
    ).first()

    if existing:
        existing.ly_do = payload.get("ly_do", "")
        existing.ghi_chu = payload.get("ghi_chu", "")
        existing.updated_at = datetime.utcnow()
        session.add(existing)
    else:
        note = AvgSalaryNote(
            xi_nghiep=payload["xi_nghiep"],
            to_sx=payload["to_sx"],
            ngay_chung_tu=date.fromisoformat(payload["ngay_chung_tu"]),
            ma_hang=payload.get("ma_hang") or "",
            ly_do=payload.get("ly_do", ""),
            ghi_chu=payload.get("ghi_chu", ""),
            created_by=ma_nv,
        )
        session.add(note)
    session.commit()
    return {"ok": True}


@app.get("/api/export/below-target.xlsx")
def export_below_target_excel(
    year: int = Query(..., ge=2000, le=2100),
    month: int | None = Query(None, ge=1, le=12),
    group_name: str | None = Query(None),
    co_so: str | None = Query(None),
    don_vi: str | None = Query(None),
    department: str | None = Query(None),
    hanging_only: bool = Query(False),
    target: int | None = Query(None, ge=1, le=1_000_000_000, description="Mục tiêu lương (VND); bỏ trống = mục tiêu đã lưu"),
    session: Session = Depends(get_session),
):
    """
    Export employees below target to Excel.
    Semantics:
    - If month is provided: rows are employee-month for that month
    - If month is None: rows are employee-month across the whole year (sum-of-months view)
    """
    target_vnd = _resolve_target(target)
    _ensure_no_active_ingest(session)

    dept_lc = func.lower(PayrollRow.department)
    q = (
        select(
            PayrollRow.full_name,
            PayrollRow.manv,
            PayrollRow.don_vi,
            PayrollRow.department,
            PayrollRow.month,
            PayrollRow.metric_vnd,
        )
        .where(PayrollRow.year == year, PayrollRow.metric_vnd < target_vnd)
        .where(~(dept_lc.like("%lãnh đạo%") | dept_lc.like("%lanh dao%")))
    )
    if month is not None:
        q = q.where(PayrollRow.month == month)
    q = _apply_hanging_only(q, hanging_only=hanging_only)
    q = _apply_csv_in(q, PayrollRow.group_name, group_name)
    if co_so:
        q = q.where(PayrollRow.co_so == co_so)
    q = _apply_csv_in(q, PayrollRow.don_vi, don_vi)
    q = _apply_csv_in(q, PayrollRow.department, department)
    q = q.order_by(PayrollRow.month.asc(), PayrollRow.don_vi.asc(), PayrollRow.department.asc(), PayrollRow.metric_vnd.asc(), PayrollRow.full_name.asc())

    rows = session.exec(q).all()

    wb = Workbook()
    ws = wb.active
    ws.title = "Duoi muc tieu"

    header = ["Họ tên", "Mã nhân viên", "Đơn vị", "Bộ phận", "Tháng", "Mức lương"]
    ws.append(header)
    for cell in ws[1]:
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="0B3B91")
        cell.alignment = Alignment(horizontal="center", vertical="center")

    for r in rows:
        mm = int(r.month or 0)
        ym = f"{year}-{mm:02d}" if mm else str(year)
        ws.append(
            [
                str(r.full_name or ""),
                str(r.manv or ""),
                str((r.don_vi or "").strip()),
                str((r.department or "").strip()),
                ym,
                int(r.metric_vnd or 0),
            ]
        )

    # Formatting
    ws.sheet_view.showGridLines = False
    ws.freeze_panes = "A2"
    if ws.max_row > 1:
        ws.auto_filter.ref = f"A1:F{ws.max_row}"
    ws.column_dimensions["A"].width = 28
    ws.column_dimensions["B"].width = 14
    ws.column_dimensions["C"].width = 10
    ws.column_dimensions["D"].width = 22
    ws.column_dimensions["E"].width = 10
    ws.column_dimensions["F"].width = 14
    for cell in ws["F"][1:]:
        cell.number_format = "#,##0"
        cell.alignment = Alignment(horizontal="right")
    for row_idx in range(2, ws.max_row + 1):
        ws[f"E{row_idx}"].alignment = Alignment(horizontal="center")

    bio = io.BytesIO()
    wb.save(bio)
    bio.seek(0)

    m_label = f"{month:02d}" if month is not None else "all"
    filename = f"duoi_muc_tieu_{year}_{m_label}.xlsx"
    return StreamingResponse(
        bio,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


# =============================================================================
# MODULE KHẢO SÁT
# =============================================================================

@app.get("/survey", response_class=HTMLResponse)
def survey_home(request: Request) -> HTMLResponse:
    """Trang landing của module Khảo sát — chứa các sub-block (nội bộ, bên ngoài)."""
    return templates.TemplateResponse(
        "home_survey.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "user": _current_user(request),
        },
    )


@app.get("/survey/internal", response_class=HTMLResponse)
def survey_internal_report(request: Request) -> HTMLResponse:
    """Báo cáo khảo sát nội bộ — bảng so sánh 4 đợt."""
    create_db_and_tables()
    return templates.TemplateResponse(
        "survey_internal_report.html",
        {
            "request": request,
            "app_name": settings.app_name,
            "now_year": datetime.utcnow().year,
            "user": _current_user(request),
        },
    )


@app.post("/api/survey/sync", response_model=SurveySyncJobStart)
def api_survey_sync_start(
    request: Request,
    session: Session = Depends(get_session),
) -> SurveySyncJobStart:
    """Khởi tạo 1 job đồng bộ từ Google Sheets (chạy background)."""
    create_db_and_tables()

    # Tránh trigger song song
    active = session.exec(
        select(func.count())
        .select_from(SurveySyncJob)
        .where(SurveySyncJob.status.in_(["pending", "running"]))
    ).one()
    if int(active or 0) > 0:
        raise HTTPException(status_code=409, detail="Đang có tiến trình đồng bộ chạy. Vui lòng chờ.")

    user = _current_user(request) or {}
    job = SurveySyncJob(
        status="pending",
        triggered_by=str(user.get("ma_nv") or ""),
    )
    session.add(job)
    session.commit()
    session.refresh(job)

    start_sync_in_background(job.id)
    return SurveySyncJobStart(job_id=str(job.id))


@app.get("/api/survey/sync/jobs/{job_id}", response_model=SurveySyncJobStatus)
def api_survey_sync_status(
    job_id: UUID,
    session: Session = Depends(get_session),
) -> SurveySyncJobStatus:
    """Poll trạng thái 1 job đồng bộ."""
    job = session.get(SurveySyncJob, job_id)
    if job is None:
        raise HTTPException(status_code=404, detail="Không tìm thấy job đồng bộ.")
    return SurveySyncJobStatus(
        job_id=str(job.id),
        status=job.status,
        total_rows=job.total_rows,
        upserted=job.upserted,
        skipped=job.skipped,
        started_at=job.started_at,
        finished_at=job.finished_at,
        message=job.message,
    )


@app.get("/api/survey/sync/latest", response_model=SurveyLastSyncInfo)
def api_survey_sync_latest(
    session: Session = Depends(get_session),
) -> SurveyLastSyncInfo:
    """Trả thông tin lần sync gần nhất + tổng số dòng hiện có (cho UI init)."""
    create_db_and_tables()

    total = int(session.exec(select(func.count()).select_from(SurveyResponse)).one() or 0)

    last = session.exec(
        select(SurveySyncJob)
        .where(SurveySyncJob.status.in_(["completed", "failed"]))
        .order_by(SurveySyncJob.finished_at.desc())
        .limit(1)
    ).first()

    if last is None:
        return SurveyLastSyncInfo(
            has_sync=False,
            total_responses_in_db=total,
        )
    return SurveyLastSyncInfo(
        has_sync=True,
        status=last.status,
        finished_at=last.finished_at,
        upserted=last.upserted,
        total_responses_in_db=total,
    )


@app.get("/api/survey/internal/comparison", response_model=SurveyComparisonResponse)
def api_survey_internal_comparison(
    session: Session = Depends(get_session),
) -> SurveyComparisonResponse:
    """
    Bảng so sánh điểm tổng theo (đơn vị được khảo sát × đợt khảo sát).
    Chỉ tính loại 'Khách hàng nội bộ'. Công thức: avg(1..7)/7*100.
    """
    create_db_and_tables()
    return internal_comparison(session)
