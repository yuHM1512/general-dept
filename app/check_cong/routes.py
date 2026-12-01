"""Trang tải và xem song song bảng công tháng với công chi tiết."""
from __future__ import annotations

import json
from pathlib import Path
from urllib.parse import quote

from fastapi import APIRouter, Depends, File, HTTPException, Request, UploadFile
from fastapi.responses import HTMLResponse, Response
from fastapi.templating import Jinja2Templates
from sqlmodel import Session

from app.check_cong.break_settings import (
    break_config_map,
    config_from_items,
    load_break_settings,
    resolve_id_depart,
    save_break_settings,
)
from app.check_cong.hour_export import export_hour_totals
from app.check_cong.draft import (
    export_file,
    load_draft,
    load_sheet_html,
    recompute_draft,
    save_changes,
    save_preview,
)
from app.check_cong.schemas import (
    CheckCongDraftIn,
    CheckCongGiaiLaoSettings,
    CheckCongPreview,
    CheckCongSheetHtml,
)
from app.check_cong.service import (
    CheckCongFileError,
    _excel_read_error,
    compare_cong,
    ensure_xlsx_bytes,
    read_workbooks,
    sheet_html_map,
)
from app.db import get_session


BASE_DIR = Path(__file__).resolve().parent.parent.parent
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))

router = APIRouter(tags=["Đối chiếu công"])


def _current_user(request: Request) -> dict | None:
    try:
        return request.session.get("user")  # type: ignore[attr-defined]
    except Exception:
        return None


def _ma_nv(request: Request) -> str:
    ma_nv = str((_current_user(request) or {}).get("ma_nv") or "").strip().upper()
    if not ma_nv:
        raise HTTPException(status_code=401, detail="Chưa đăng nhập")
    return ma_nv


def _id_depart(request: Request, session: Session) -> int:
    user = _current_user(request) or {}
    don_vi = str(user.get("don_vi") or "").strip()
    if not don_vi:
        raise HTTPException(status_code=400, detail="Tài khoản chưa có đơn vị, không lưu được giờ giải lao")
    id_depart = resolve_id_depart(session, don_vi)
    if id_depart is None:
        raise HTTPException(
            status_code=400,
            detail=f"Không tìm thấy đơn vị «{don_vi}» trong danh mục department",
        )
    return id_depart


@router.get("/check-cong", response_class=HTMLResponse)
def check_cong_page(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(
        "check_cong/check_cong.html",
        {"request": request, "user": _current_user(request)},
    )


@router.get("/api/check-cong/draft")
def api_check_cong_draft(request: Request) -> Response:
    """Bản đang làm của người đăng nhập. Không có thì trả về rỗng."""
    draft = load_draft(_ma_nv(request))
    if draft is None:
        return Response(status_code=204)
    return Response(content=json.dumps(draft, ensure_ascii=False), media_type="application/json")


@router.get("/api/check-cong/tai-xuong")
def api_download_check_cong(request: Request, side: str) -> Response:
    """Tải một file Excel, gồm các ô đã sửa."""
    try:
        content, filename = export_file(_ma_nv(request), side)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail="Chưa có file để tải") from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    media = (
        "application/vnd.ms-excel.sheet.macroEnabled.12"
        if filename.lower().endswith(".xlsm")
        else "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    )
    return Response(
        content=content,
        media_type=media,
        headers={"Content-Disposition": f"attachment; filename*=UTF-8''{quote(filename)}"},
    )


@router.post("/api/check-cong/draft", status_code=204)
def api_save_check_cong_draft(payload: CheckCongDraftIn, request: Request) -> Response:
    """Lưu ô vừa sửa và sheet đang xem."""
    save_changes(
        _ma_nv(request),
        ban_nhap=payload.ban_nhap,
        edits=[item.model_dump() for item in payload.edits],
        sheet_thang=payload.sheet_thang,
        sheet_chi_tiet=payload.sheet_chi_tiet,
    )
    return Response(status_code=204)


def _draft_thang_sheet_names(ma_nv: str) -> list[str]:
    """Tên sheet công tháng trong bản đang mở — để modal giờ giải lao tự thêm sheet chưa cài."""
    draft = load_draft(ma_nv)
    if not draft:
        return []
    book = draft.get("cong_thang") or {}
    names: list[str] = []
    seen: set[str] = set()
    for sheet in book.get("sheets") or []:
        if not isinstance(sheet, dict):
            continue
        name = str(sheet.get("ten") or "").strip()
        if not name:
            continue
        key = name.casefold()
        if key in seen:
            continue
        seen.add(key)
        names.append(name)
    return names


@router.get("/api/check-cong/gio-giai-lao", response_model=CheckCongGiaiLaoSettings)
def api_get_gio_giai_lao(
    request: Request,
    session: Session = Depends(get_session),
) -> CheckCongGiaiLaoSettings:
    """Danh sách giờ giải lao theo tên sheet công tháng của đơn vị đang đăng nhập."""
    items = load_break_settings(session, _id_depart(request, session))
    return CheckCongGiaiLaoSettings(
        items=items,
        sheet_names=_draft_thang_sheet_names(_ma_nv(request)),
    )


@router.put("/api/check-cong/gio-giai-lao", response_model=CheckCongGiaiLaoSettings, response_model_exclude_none=True)
def api_put_gio_giai_lao(
    payload: CheckCongGiaiLaoSettings,
    request: Request,
    session: Session = Depends(get_session),
) -> CheckCongGiaiLaoSettings:
    """Lưu giờ giải lao theo sheet_name vào cong_giai_lao (id_depart = đơn vị người đăng nhập)."""
    id_depart = _id_depart(request, session)
    items = save_break_settings(session, id_depart, [item.model_dump() for item in payload.items])
    config = config_from_items(items)
    draft = recompute_draft(_ma_nv(request), break_config=config)
    return CheckCongGiaiLaoSettings(items=items, preview=draft)


@router.post("/api/check-cong/xuat-gio-tong")
def api_export_hour_totals(
    request: Request,
    cong_chi_tiet: UploadFile = File(...),
    session: Session = Depends(get_session),
) -> Response:
    """Đọc file công chi tiết và trả về Excel giờ tổng theo từng người.

    Giờ giải lao lấy theo cài đặt khung của đơn vị (khớp tên sheet) + quy tắc vào/ra.
    """
    filename = cong_chi_tiet.filename or "cong-chi-tiet.xlsx"
    try:
        user = _current_user(request) or {}
        id_depart = resolve_id_depart(session, user.get("don_vi"))
        config = break_config_map(session, id_depart) if id_depart is not None else {}
        raw = ensure_xlsx_bytes(cong_chi_tiet.file.read(), filename)
        content, out_name = export_hour_totals(raw, filename, break_config=config)
    except CheckCongFileError as exc:
        raise HTTPException(status_code=400, detail=exc.detail) from exc
    except Exception as exc:
        raise HTTPException(status_code=400, detail=_excel_read_error(filename, exc)) from exc
    return Response(
        content=content,
        media_type="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
        headers={"Content-Disposition": f"attachment; filename*=UTF-8''{quote(out_name)}"},
    )


@router.post("/api/check-cong/preview", response_model=CheckCongPreview, response_model_exclude_none=True)
def preview_check_cong(
    request: Request,
    cong_thang: UploadFile = File(...),
    cong_chi_tiet: UploadFile = File(...),
    session: Session = Depends(get_session),
) -> CheckCongPreview:
    try:
        thang_name = cong_thang.filename or ""
        chi_name = cong_chi_tiet.filename or ""
        thang_raw = ensure_xlsx_bytes(cong_thang.file.read(), thang_name)
        chi_raw = ensure_xlsx_bytes(cong_chi_tiet.file.read(), chi_name)
        user = _current_user(request) or {}
        id_depart = resolve_id_depart(session, user.get("don_vi"))
        config = break_config_map(session, id_depart) if id_depart is not None else {}
        # Cần HTML đã xuất trước để đối chiếu độ lệch dòng (Excel có thể gộp mất vài dòng
        # trống phía trên khi lưu ra HTML), nên đọc workbook xong rồi mới đối chiếu số liệu.
        # Load file 1 lần rồi dùng chung cho cả dựng HTML và đối chiếu (khỏi load lần hai).
        workbooks: list = []
        thang, chi_tiet = read_workbooks(
            [(thang_raw, thang_name), (chi_raw, chi_name)], workbooks_out=workbooks
        )
        try:
            lech, canh_bao, vi_tri = compare_cong(
                thang_raw,
                chi_raw,
                thang_name=thang_name,
                chi_tiet_name=chi_name,
                break_config=config,
                thang_sheets_html=sheet_html_map(thang),
                chi_tiet_sheets_html=sheet_html_map(chi_tiet),
                thang_wb=workbooks[0] if len(workbooks) > 0 else None,
                chi_tiet_wb=workbooks[1] if len(workbooks) > 1 else None,
            )
        finally:
            for wb in workbooks:
                wb.close()
    except CheckCongFileError as exc:
        raise HTTPException(status_code=400, detail=exc.detail) from exc
    except Exception as exc:
        raise HTTPException(status_code=400, detail=_excel_read_error("File", exc)) from exc
    preview = CheckCongPreview(
        cong_thang=thang,
        cong_chi_tiet=chi_tiet,
        lech=lech,
        vi_tri=vi_tri,
        canh_bao=canh_bao,
    )
    try:
        revision = save_preview(
            _ma_nv(request),
            preview.model_dump(exclude_none=True),
            {"thang": thang_raw, "chi-tiet": chi_raw},
        )
    except ValueError:
        revision = None
    preview.ban_nhap = revision
    return preview


@router.get("/api/check-cong/sheet", response_model=CheckCongSheetHtml)
def api_check_cong_sheet(request: Request, side: str, ten: str) -> CheckCongSheetHtml:
    """HTML của một sheet trong bản đang mở. Dùng khi đổi sheet, khỏi gửi lại cả hai file."""
    try:
        html = load_sheet_html(_ma_nv(request), side, ten)
    except FileNotFoundError as exc:
        raise HTTPException(status_code=404, detail="Chưa có file để mở sheet") from exc
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc
    except CheckCongFileError as exc:
        raise HTTPException(status_code=400, detail=exc.detail) from exc
    return CheckCongSheetHtml(html=html)
