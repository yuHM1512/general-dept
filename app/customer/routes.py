from __future__ import annotations

import json
import re
from datetime import date
from pathlib import Path

from fastapi import APIRouter, BackgroundTasks, Depends, File, Form, HTTPException, Request, UploadFile
from fastapi.responses import FileResponse, HTMLResponse
from fastapi.templating import Jinja2Templates
from sqlmodel import Session, delete, select

from app.customer import service
from app.customer.catalog import DON_VI, DON_VI_BY_MA, DON_VI_THUC_HIEN, TRANG_THAI
from app.customer.models import (
    CustomerCaiDat,
    CustomerChuDe,
    CustomerEmailKhac,
    CustomerKhachHang,
    CustomerKhuVuc,
    CustomerNguoiNhan,
    CustomerPhieu,
)
from app.customer.schemas import (
    CaiDat,
    ChuDeIn,
    DanhMucOut,
    DanhMucUpdate,
    EmailKhacIn,
    KhachHangIn,
    KhachHangOut,
    KhachHangUpdate,
    KhuVucIn,
    NguoiNhanOut,
    NguoiNhanUpdate,
    OkOut,
    PhieuCreated,
    PhieuOut,
    TrangThaiUpdate,
)
from app.db import get_session

_PUBLIC_PAGES = frozenset({"/customer", "/customer/", "/customer/phieu", "/customer/theo-doi"})
_PUBLIC_READ = re.compile(r"/api/customer/phieu(/\d+/anh/[\w.]+)?")


# Chỉ một địa chỉ ASCII: giá trị này đi thẳng vào dòng "To" của email.
_EMAIL = re.compile(r"[A-Za-z0-9._%+'-]+@[A-Za-z0-9-]+(\.[A-Za-z0-9-]+)+")


def is_public(method: str, path: str) -> bool:
    """Phản hồi và xem tổng hợp không cần đăng nhập; mọi thao tác sửa đều phải đăng nhập (xem main.py)."""
    return path in _PUBLIC_PAGES or (method == "GET" and _PUBLIC_READ.fullmatch(path) is not None)


templates = Jinja2Templates(directory=str(Path(__file__).resolve().parents[2] / "templates"))
router = APIRouter(tags=["Khách hàng"])


def _user(request: Request) -> dict | None:
    return request.session.get("user")  # type: ignore[attr-defined]


def _require_admin(request: Request) -> None:
    if not service.is_admin(_user(request)):
        raise HTTPException(status_code=403, detail="Chỉ admin mới được thực hiện thao tác này.")


def _clean(value: str, limit: int, label: str) -> str:
    """Gộp khoảng trắng/xuống dòng (giá trị còn đi vào tiêu đề email) và kiểm tra độ dài."""
    value = " ".join(value.split())
    if len(value) > limit:
        raise HTTPException(status_code=422, detail=f"{label} dài quá {limit} ký tự. / Too long (max {limit} characters).")
    return value


def _clean_long(value: str, label: str, limit: int = 4000) -> str:
    value = value.strip()
    if len(value) > limit:
        raise HTTPException(status_code=422, detail=f"{label} dài quá {limit} ký tự. / Too long (max {limit} characters).")
    return value


# ─── Khách hàng (không đăng nhập) ────────────────────────────────────────────

@router.get("/customer", response_class=HTMLResponse)
@router.get("/customer/", response_class=HTMLResponse, include_in_schema=False)
def form_page(request: Request, session: Session = Depends(get_session)) -> HTMLResponse:
    khach_hang = session.exec(
        select(CustomerKhachHang.ten)
        .where(CustomerKhachHang.active == True)  # noqa: E712
        .order_by(CustomerKhachHang.ten)
    ).all()
    khu_vuc: dict[str, list[str]] = {dv.ma: [] for dv in DON_VI}
    for kv in service.list_khu_vuc(session):
        if kv.active and kv.don_vi in khu_vuc:
            khu_vuc[kv.don_vi].append(kv.ten)
    return templates.TemplateResponse(
        "customer/form.html",
        {
            "request": request,
            "khach_hang": khach_hang,
            "don_vi": [{"value": dv.ma, "label": dv.ten} for dv in DON_VI],
            "khu_vuc": khu_vuc,
            "chu_de": [cd.ten for cd in service.list_chu_de(session) if cd.active],
            "tieng_anh": service.tieng_anh(session),
            "max_images": service.MAX_IMAGES,
        },
    )


@router.post("/customer/phieu", response_model=PhieuCreated, status_code=201)
def submit_phieu(
    request: Request,
    background: BackgroundTasks,
    khach_hang: str = Form(""),
    ho_ten: str = Form(""),
    don_vi: str = Form(""),
    khu_vuc: str = Form(""),
    chu_de: str = Form(""),
    mo_ta: str = Form(""),
    images: list[UploadFile] = File(default=[]),
    session: Session = Depends(get_session),
) -> PhieuCreated:
    values = {
        "khach_hang": _clean(khach_hang, 120, "Tên khách hàng"),
        "ho_ten": _clean(ho_ten, 120, "Họ và tên"),
        "don_vi": don_vi,
        "khu_vuc": khu_vuc,
        "chu_de": chu_de,
        "mo_ta": _clean_long(mo_ta, "Mô tả"),
    }
    if not values["khach_hang"]:
        raise HTTPException(status_code=422, detail="Vui lòng chọn khách hàng. / Please select a customer.")
    if not values["ho_ten"]:
        raise HTTPException(status_code=422, detail="Vui lòng nhập họ và tên. / Please enter your full name.")
    if don_vi not in DON_VI_BY_MA:
        raise HTTPException(status_code=422, detail="Vui lòng chọn đơn vị. / Please select a factory.")
    if khu_vuc not in {kv.ten for kv in service.list_khu_vuc(session, don_vi) if kv.active}:
        raise HTTPException(status_code=422, detail="Vui lòng chọn khu vực thuộc đơn vị đã chọn. / Please select an area of that factory.")
    if not chu_de:
        raise HTTPException(status_code=422, detail="Vui lòng chọn chủ đề. / Please select a topic.")
    if chu_de not in {cd.ten for cd in service.list_chu_de(session) if cd.active}:
        raise HTTPException(
            status_code=422,
            detail="Chủ đề này không còn dùng, vui lòng chọn chủ đề khác. / This topic is no longer available, please select another one.",
        )
    files = service.read_images(images)
    service.check_rate_limit(request.client.host if request.client else "")

    phieu = service.create_phieu(session, values, files)
    background.add_task(service.send_phieu_email, int(phieu.id))
    return PhieuCreated(ma_phieu=phieu.ma_phieu)


# ─── Theo dõi (xem tự do, sửa phải đăng nhập) ──────────────────────────────

@router.get("/customer/theo-doi", response_class=HTMLResponse)
def tracking_page(request: Request, session: Session = Depends(get_session)) -> HTMLResponse:
    user = _user(request)
    chu_de = service.list_chu_de(session)
    co_phieu = set(session.exec(select(CustomerPhieu.chu_de).distinct()).all())
    return templates.TemplateResponse(
        "customer/theo_doi.html",
        {
            "request": request,
            "user": user,
            "is_admin": service.is_admin(user),
            "today": service.today_vn().isoformat(),
            # Chủ đề đã ẩn vẫn hiện nếu còn phiếu, để biểu đồ và bộ lọc không thiếu phiếu cũ.
            "chu_de": [cd.ten for cd in chu_de if cd.active or cd.ten in co_phieu],
            "don_vi": [{"value": dv.ma, "label": dv.ten} for dv in DON_VI],
            "don_vi_thuc_hien": DON_VI_THUC_HIEN,
            "trang_thai": TRANG_THAI,
            "tieng_anh": service.tieng_anh(session),
            "max_images": service.MAX_IMAGES,
        },
    )


@router.get("/api/customer/phieu", response_model=list[PhieuOut])
def list_phieu(request: Request, session: Session = Depends(get_session)) -> list[PhieuOut]:
    rows = session.exec(select(CustomerPhieu).order_by(CustomerPhieu.ngay.desc(), CustomerPhieu.id.desc())).all()
    result = [service.phieu_out(row) for row in rows]
    if not _user(request):
        for row in result:
            row.email_trang_thai = ""      # thông tin vận hành nội bộ
    return result


@router.get("/api/customer/phieu/{phieu_id}/anh/{name}")
def get_image(phieu_id: int, name: str, session: Session = Depends(get_session)) -> FileResponse:
    phieu = service.get_phieu(phieu_id, session)
    # Chỉ phục vụ tên file đã lưu trong phiếu nên không thể dò đường dẫn khác.
    known = service.image_names(phieu.hinh_anh) + service.image_names(phieu.hinh_anh_khac_phuc)
    path = service.IMAGE_DIR / str(phieu_id) / name
    if name not in known or not path.is_file():
        raise HTTPException(status_code=404, detail="Không tìm thấy ảnh.")
    return FileResponse(path, headers={"Cache-Control": "private, max-age=86400", "X-Content-Type-Options": "nosniff"})


@router.patch("/api/customer/phieu/{phieu_id}/trang-thai", response_model=PhieuOut)
def update_trang_thai(
    phieu_id: int, payload: TrangThaiUpdate, request: Request, session: Session = Depends(get_session)
) -> PhieuOut:
    phieu = service.get_phieu(phieu_id, session)
    service.set_trang_thai(phieu, payload.trang_thai, _user(request))
    session.add(phieu)
    session.commit()
    session.refresh(phieu)
    return service.phieu_out(phieu)


@router.post("/api/customer/phieu/{phieu_id}/xu-ly", response_model=PhieuOut)
def update_phieu(
    phieu_id: int,
    request: Request,
    trang_thai: str = Form(...),
    hanh_dong_tuc_thoi: str = Form(""),
    hanh_dong_phong_ngua: str = Form(""),
    don_vi_thuc_hien: str = Form(""),
    nguoi_thuc_hien: str = Form(""),
    thoi_han: str = Form(""),
    keep_images: str = Form("[]"),
    images: list[UploadFile] = File(default=[]),
    session: Session = Depends(get_session),
) -> PhieuOut:
    phieu = service.get_phieu(phieu_id, session)
    if don_vi_thuc_hien and don_vi_thuc_hien not in DON_VI_THUC_HIEN:
        raise HTTPException(status_code=422, detail="Đơn vị thực hiện không hợp lệ.")
    try:
        han = date.fromisoformat(thoi_han) if thoi_han else None
    except ValueError:
        raise HTTPException(status_code=422, detail="Thời hạn hoàn tất không hợp lệ.") from None
    try:
        requested = json.loads(keep_images)
    except json.JSONDecodeError:
        requested = None
    if not isinstance(requested, list):
        raise HTTPException(status_code=422, detail="Danh sách ảnh giữ lại không hợp lệ.")

    phieu.hanh_dong_tuc_thoi = _clean_long(hanh_dong_tuc_thoi, "Hành động tức thời")
    phieu.hanh_dong_phong_ngua = _clean_long(hanh_dong_phong_ngua, "Hành động phòng ngừa")
    phieu.don_vi_thuc_hien = don_vi_thuc_hien
    phieu.nguoi_thuc_hien = _clean(nguoi_thuc_hien, 120, "Người thực hiện")
    phieu.thoi_han = han
    service.set_trang_thai(phieu, trang_thai, _user(request))

    # Client gửi lại URL ảnh; chỉ tên file cuối có ý nghĩa.
    wanted = {str(url).rsplit("/", 1)[-1] for url in requested}
    current = service.image_names(phieu.hinh_anh_khac_phuc)
    kept = [name for name in current if name in wanted]
    added = service.read_images(images, limit=service.MAX_IMAGES - len(kept))
    phieu.hinh_anh_khac_phuc = json.dumps(kept + [name for name, _ in added])
    session.add(phieu)
    try:
        service.write_images(phieu_id, added)
        session.commit()
    except Exception:
        service.delete_images(phieu_id, [name for name, _ in added])
        raise
    service.delete_images(phieu_id, [name for name in current if name not in kept])
    session.refresh(phieu)
    return service.phieu_out(phieu)


@router.delete("/api/customer/phieu/{phieu_id}", response_model=OkOut)
def delete_phieu(phieu_id: int, request: Request, session: Session = Depends(get_session)) -> OkOut:
    _require_admin(request)
    phieu = service.get_phieu(phieu_id, session)
    session.delete(phieu)
    session.commit()
    service.delete_all_images(phieu_id)
    return OkOut()


# ─── Cài đặt (admin) ─────────────────────────────────────────────────────────

@router.get("/customer/cai-dat", response_class=HTMLResponse)
def settings_page(request: Request) -> HTMLResponse:
    _require_admin(request)
    return templates.TemplateResponse(
        "customer/cai_dat.html",
        {"request": request, "user": _user(request), "is_admin": True, "don_vi": DON_VI},
    )


@router.get("/api/customer/cai-dat", response_model=CaiDat)
def get_cai_dat(request: Request, session: Session = Depends(get_session)) -> CaiDat:
    _require_admin(request)
    return CaiDat(gui_email=service.email_enabled(session))


@router.put("/api/customer/cai-dat", response_model=CaiDat)
def set_cai_dat(payload: CaiDat, request: Request, session: Session = Depends(get_session)) -> CaiDat:
    _require_admin(request)
    session.merge(CustomerCaiDat(id=1, gui_email=payload.gui_email))
    session.commit()
    return payload


@router.get("/api/customer/khach-hang", response_model=list[KhachHangOut])
def list_khach_hang(request: Request, session: Session = Depends(get_session)) -> list[KhachHangOut]:
    _require_admin(request)
    rows = session.exec(select(CustomerKhachHang).order_by(CustomerKhachHang.ten)).all()
    return [KhachHangOut(id=int(r.id), ten=r.ten, active=r.active) for r in rows]


@router.post("/api/customer/khach-hang", response_model=KhachHangOut, status_code=201)
def add_khach_hang(payload: KhachHangIn, request: Request, session: Session = Depends(get_session)) -> KhachHangOut:
    _require_admin(request)
    ten = _clean(payload.ten, 120, "Tên khách hàng")
    if not ten:
        raise HTTPException(status_code=422, detail="Vui lòng nhập tên khách hàng.")
    # So bằng Python: lower() của Postgres không hạ chữ có dấu khi DB dùng locale C.
    if ten.casefold() in {name.casefold() for name in session.exec(select(CustomerKhachHang.ten)).all()}:
        raise HTTPException(status_code=409, detail="Khách hàng này đã có trong danh mục.")
    row = CustomerKhachHang(ten=ten)
    session.add(row)
    session.commit()
    session.refresh(row)
    return KhachHangOut(id=int(row.id), ten=row.ten, active=row.active)


@router.patch("/api/customer/khach-hang/{khach_hang_id}", response_model=KhachHangOut)
def update_khach_hang(
    khach_hang_id: int, payload: KhachHangUpdate, request: Request, session: Session = Depends(get_session)
) -> KhachHangOut:
    _require_admin(request)
    row = session.get(CustomerKhachHang, khach_hang_id)
    if not row:
        raise HTTPException(status_code=404, detail="Không tìm thấy khách hàng.")
    row.active = payload.active
    session.add(row)
    session.commit()
    session.refresh(row)
    return KhachHangOut(id=int(row.id), ten=row.ten, active=row.active)


@router.delete("/api/customer/khach-hang/{khach_hang_id}", response_model=OkOut)
def delete_khach_hang(khach_hang_id: int, request: Request, session: Session = Depends(get_session)) -> OkOut:
    """Phiếu lưu tên khách hàng dạng chữ nên xoá khỏi danh mục không ảnh hưởng phiếu cũ."""
    _require_admin(request)
    row = session.get(CustomerKhachHang, khach_hang_id)
    if not row:
        raise HTTPException(status_code=404, detail="Không tìm thấy khách hàng.")
    session.delete(row)
    session.commit()
    return OkOut()


def _danh_muc_out(row: CustomerChuDe | CustomerKhuVuc) -> DanhMucOut:
    return DanhMucOut(id=int(row.id), ten=row.ten, ten_en=row.ten_en, active=row.active)


def _get_chu_de(chu_de_id: int, session: Session) -> CustomerChuDe:
    row = session.get(CustomerChuDe, chu_de_id)
    if not row:
        raise HTTPException(status_code=404, detail="Không tìm thấy chủ đề.")
    return row


@router.get("/api/customer/chu-de", response_model=list[DanhMucOut])
def list_chu_de(request: Request, session: Session = Depends(get_session)) -> list[DanhMucOut]:
    _require_admin(request)
    return [_danh_muc_out(row) for row in service.list_chu_de(session)]


@router.post("/api/customer/chu-de", response_model=DanhMucOut, status_code=201)
def add_chu_de(payload: ChuDeIn, request: Request, session: Session = Depends(get_session)) -> DanhMucOut:
    _require_admin(request)
    ten = _clean(payload.ten, 30, "Tên chủ đề")
    if not ten:
        raise HTTPException(status_code=422, detail="Vui lòng nhập tên chủ đề.")
    if ten.casefold() in {cd.ten.casefold() for cd in service.list_chu_de(session)}:
        raise HTTPException(status_code=409, detail="Chủ đề này đã có trong danh mục.")
    row = CustomerChuDe(ten=ten, ten_en=_clean(payload.ten_en, 60, "Tên tiếng Anh"))
    session.add(row)
    session.commit()
    session.refresh(row)
    return _danh_muc_out(row)


@router.patch("/api/customer/chu-de/{chu_de_id}", response_model=DanhMucOut)
def update_chu_de(
    chu_de_id: int, payload: DanhMucUpdate, request: Request, session: Session = Depends(get_session)
) -> DanhMucOut:
    _require_admin(request)
    row = _get_chu_de(chu_de_id, session)
    if payload.ten_en is not None:
        row.ten_en = _clean(payload.ten_en, 60, "Tên tiếng Anh")
    if payload.active is not None:
        if not payload.active:
            service.require_other_active(row, service.list_chu_de(session))
        row.active = payload.active
    session.add(row)
    session.commit()
    session.refresh(row)
    return _danh_muc_out(row)


@router.delete("/api/customer/chu-de/{chu_de_id}", response_model=OkOut)
def delete_chu_de(chu_de_id: int, request: Request, session: Session = Depends(get_session)) -> OkOut:
    """Chỉ xoá chủ đề chưa có phiếu; đã có phiếu thì ẩn để dashboard vẫn đủ dữ liệu."""
    _require_admin(request)
    row = _get_chu_de(chu_de_id, session)
    if session.exec(select(CustomerPhieu.id).where(CustomerPhieu.chu_de == row.ten).limit(1)).first():
        raise HTTPException(status_code=409, detail=f"Chủ đề “{row.ten}” đã có phiếu nên không xoá được. Bỏ tick để ẩn khỏi phiếu.")
    service.require_other_active(row, service.list_chu_de(session))
    session.exec(delete(CustomerNguoiNhan).where(CustomerNguoiNhan.chu_de == row.ten))
    session.delete(row)
    session.commit()
    return OkOut()


def _get_khu_vuc(khu_vuc_id: int, session: Session) -> CustomerKhuVuc:
    row = session.get(CustomerKhuVuc, khu_vuc_id)
    if not row:
        raise HTTPException(status_code=404, detail="Không tìm thấy khu vực.")
    return row


def _set_khu_vuc_en(ten: str, ten_en: str, session: Session) -> None:
    """Dashboard dịch theo tên nên khu vực cùng tên ở mọi đơn vị dùng chung một bản dịch."""
    for row in session.exec(select(CustomerKhuVuc).where(CustomerKhuVuc.ten == ten)).all():
        row.ten_en = ten_en
        session.add(row)


@router.get("/api/customer/khu-vuc", response_model=list[DanhMucOut])
def list_khu_vuc(don_vi: str, request: Request, session: Session = Depends(get_session)) -> list[DanhMucOut]:
    _require_admin(request)
    return [_danh_muc_out(row) for row in service.list_khu_vuc(session, don_vi)]


@router.post("/api/customer/khu-vuc", response_model=DanhMucOut, status_code=201)
def add_khu_vuc(payload: KhuVucIn, request: Request, session: Session = Depends(get_session)) -> DanhMucOut:
    _require_admin(request)
    if payload.don_vi not in DON_VI_BY_MA:
        raise HTTPException(status_code=422, detail="Đơn vị không hợp lệ.")
    ten = _clean(payload.ten, 60, "Tên khu vực")
    ten_en = _clean(payload.ten_en, 60, "Tên tiếng Anh")
    if not ten:
        raise HTTPException(status_code=422, detail="Vui lòng nhập tên khu vực.")
    rows = service.list_khu_vuc(session)
    if ten.casefold() in {kv.ten.casefold() for kv in rows if kv.don_vi == payload.don_vi}:
        raise HTTPException(status_code=409, detail="Khu vực này đã có trong đơn vị.")
    if ten_en:
        _set_khu_vuc_en(ten, ten_en, session)
    else:
        ten_en = next((kv.ten_en for kv in rows if kv.ten == ten), "")
    row = CustomerKhuVuc(don_vi=payload.don_vi, ten=ten, ten_en=ten_en)
    session.add(row)
    session.commit()
    session.refresh(row)
    return _danh_muc_out(row)


@router.patch("/api/customer/khu-vuc/{khu_vuc_id}", response_model=DanhMucOut)
def update_khu_vuc(
    khu_vuc_id: int, payload: DanhMucUpdate, request: Request, session: Session = Depends(get_session)
) -> DanhMucOut:
    _require_admin(request)
    row = _get_khu_vuc(khu_vuc_id, session)
    if payload.ten_en is not None:
        _set_khu_vuc_en(row.ten, _clean(payload.ten_en, 60, "Tên tiếng Anh"), session)
    if payload.active is not None:
        if not payload.active:
            service.require_other_active(row, service.list_khu_vuc(session, row.don_vi))
        row.active = payload.active
    session.add(row)
    session.commit()
    session.refresh(row)
    return _danh_muc_out(row)


@router.delete("/api/customer/khu-vuc/{khu_vuc_id}", response_model=OkOut)
def delete_khu_vuc(khu_vuc_id: int, request: Request, session: Session = Depends(get_session)) -> OkOut:
    """Chỉ xoá khu vực chưa có phiếu, như chủ đề."""
    _require_admin(request)
    row = _get_khu_vuc(khu_vuc_id, session)
    co_phieu = select(CustomerPhieu.id).where(CustomerPhieu.don_vi == row.don_vi, CustomerPhieu.khu_vuc == row.ten)
    if session.exec(co_phieu.limit(1)).first():
        raise HTTPException(status_code=409, detail=f"Khu vực “{row.ten}” đã có phiếu nên không xoá được. Bỏ tick để ẩn khỏi phiếu.")
    service.require_other_active(row, service.list_khu_vuc(session, row.don_vi))
    session.delete(row)
    session.commit()
    return OkOut()


def _check_scope(chu_de: str, don_vi: str, session: Session) -> None:
    if chu_de not in {cd.ten for cd in service.list_chu_de(session)} or don_vi not in DON_VI_BY_MA:
        raise HTTPException(status_code=422, detail="Chủ đề hoặc đơn vị không hợp lệ.")


@router.get("/api/customer/nguoi-nhan", response_model=list[NguoiNhanOut])
def get_nguoi_nhan(
    chu_de: str, don_vi: str, request: Request, session: Session = Depends(get_session)
) -> list[NguoiNhanOut]:
    _require_admin(request)
    _check_scope(chu_de, don_vi, session)
    return service.list_recipients(session, chu_de, don_vi)


@router.put("/api/customer/nguoi-nhan", response_model=OkOut)
def set_nguoi_nhan(payload: NguoiNhanUpdate, request: Request, session: Session = Depends(get_session)) -> OkOut:
    _require_admin(request)
    _check_scope(payload.chu_de, payload.don_vi, session)
    if payload.ma_nv not in {p.ma_nv for p in service.list_recipients(session, payload.chu_de, payload.don_vi)}:
        raise HTTPException(status_code=404, detail="Không tìm thấy người nhận.")
    session.merge(CustomerNguoiNhan(**payload.model_dump()))
    session.commit()
    return OkOut()


@router.post("/api/customer/email-khac", response_model=OkOut, status_code=201)
def add_email_khac(payload: EmailKhacIn, request: Request, session: Session = Depends(get_session)) -> OkOut:
    _require_admin(request)
    chu_de, don_vi = list(dict.fromkeys(payload.chu_de)), list(dict.fromkeys(payload.don_vi))
    if not chu_de or not don_vi:
        raise HTTPException(status_code=422, detail="Vui lòng chọn ít nhất một đơn vị và một chủ đề.")
    for dv in don_vi:
        for cd in chu_de:
            _check_scope(cd, dv, session)
    ten = _clean(payload.ten, 120, "Tên người nhận")
    email = _clean(payload.email, 200, "Email")
    chuc_vu = _clean(payload.chuc_vu, 120, "Chức vụ")
    if not ten:
        raise HTTPException(status_code=422, detail="Vui lòng nhập tên người nhận.")
    if not _EMAIL.fullmatch(email):
        raise HTTPException(status_code=422, detail="Email không hợp lệ.")
    people = service.list_recipients(session, chu_de[0], don_vi[0])
    trung = next((p for p in people if p.email.casefold() == email.casefold()), None)
    if trung:
        raise HTTPException(
            status_code=409,
            detail=f"Email này đã có trong danh sách: {trung.ho_ten or trung.ma_nv} ({trung.don_vi}). Tick vào tên đó để nhận email.",
        )
    row = CustomerEmailKhac(ten=ten, email=email, chuc_vu=chuc_vu)
    session.add(row)
    session.flush()
    session.add_all(
        CustomerNguoiNhan(chu_de=cd, don_vi=dv, ma_nv=row.ma_nhan, nhan=True) for dv in don_vi for cd in chu_de
    )
    session.commit()
    return OkOut()


@router.delete("/api/customer/email-khac/{email_khac_id}", response_model=OkOut)
def delete_email_khac(email_khac_id: int, request: Request, session: Session = Depends(get_session)) -> OkOut:
    """Xoá khỏi mọi chủ đề và đơn vị."""
    _require_admin(request)
    row = session.get(CustomerEmailKhac, email_khac_id)
    if not row:
        raise HTTPException(status_code=404, detail="Không tìm thấy email.")
    session.exec(delete(CustomerNguoiNhan).where(CustomerNguoiNhan.ma_nv == row.ma_nhan))
    session.delete(row)
    session.commit()
    return OkOut()
