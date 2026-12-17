from __future__ import annotations

import html
import json
import logging
import shutil
import threading
import time
from collections import deque
from datetime import date, datetime, timedelta, timezone
from email.message import EmailMessage
from email.utils import formataddr
from pathlib import Path
from uuid import uuid4

from fastapi import HTTPException, UploadFile
from sqlalchemy import func
from sqlalchemy.exc import IntegrityError
from sqlmodel import Session, select

from app.customer.catalog import CHU_DE_MAC_DINH, DON_VI, DON_VI_BY_MA, KHACH_HANG_MAC_DINH, TIENG_ANH, TRANG_THAI, don_vi_of
from app.customer.models import CustomerCaiDat, CustomerChuDe, CustomerEmailKhac, CustomerKhachHang, CustomerKhuVuc, CustomerNguoiNhan, CustomerPhieu
from app.customer.schemas import NguoiNhanOut, PhieuOut
from app.models import GeneralEmployee
from app.settings import settings

logger = logging.getLogger(__name__)

# Ngoài /static: ảnh chỉ phục vụ qua API theo đúng phiếu đang chứa nó.
IMAGE_DIR = Path(__file__).resolve().parents[2] / "data" / "uploads" / "customer"
MAX_IMAGES = 5
MAX_IMAGE_BYTES = 8 * 1024 * 1024
_VN = timezone(timedelta(hours=7))

_RATE_LIMIT = 30
_RATE_WINDOW_SECONDS = 600
_rate_lock = threading.Lock()
_rate_hits: dict[str, deque[float]] = {}


def today_vn() -> date:
    return datetime.now(_VN).date()


def check_rate_limit(client: str) -> None:
    """Phiếu mở không cần đăng nhập, mỗi phiếu gửi một email -> chặn gửi dồn dập theo IP."""
    now = time.monotonic()
    with _rate_lock:
        for key in [k for k, hits in _rate_hits.items() if now - hits[-1] > _RATE_WINDOW_SECONDS]:
            del _rate_hits[key]
        hits = _rate_hits.setdefault(client, deque())
        while hits and now - hits[0] > _RATE_WINDOW_SECONDS:
            hits.popleft()
        if len(hits) >= _RATE_LIMIT:
            raise HTTPException(
                status_code=429, detail="Bạn gửi quá nhiều phiếu liên tiếp, vui lòng thử lại sau ít phút. / Too many reports, please try again in a few minutes."
            )
        hits.append(now)


# ─── Phân quyền ──────────────────────────────────────────────────────────────

def is_admin(user: dict | None) -> bool:
    return str((user or {}).get("role") or "").strip().lower() == "admin"


def get_phieu(phieu_id: int, session: Session) -> CustomerPhieu:
    phieu = session.get(CustomerPhieu, phieu_id)
    if not phieu:
        raise HTTPException(status_code=404, detail="Không tìm thấy phiếu.")
    return phieu


def set_trang_thai(phieu: CustomerPhieu, trang_thai: str, user: dict | None) -> None:
    """Đổi trạng thái theo quy tắc chung cho cả bảng và form. Gọi sau khi đã gán các trường khác."""
    if trang_thai not in TRANG_THAI:
        raise HTTPException(status_code=422, detail="Tình trạng không hợp lệ.")
    if phieu.trang_thai == "HOAN_THANH" and trang_thai != "HOAN_THANH" and not is_admin(user):
        raise HTTPException(status_code=409, detail="Phiếu đã hoàn thành nên trạng thái đã khoá. Liên hệ admin nếu cần mở lại.")
    if trang_thai != "CHUA_THUC_HIEN" and not (phieu.don_vi_thuc_hien and phieu.nguoi_thuc_hien):
        raise HTTPException(status_code=422, detail="Vui lòng nhập đơn vị và người thực hiện.")
    if trang_thai == "HOAN_THANH" and not (phieu.hanh_dong_tuc_thoi or phieu.hanh_dong_phong_ngua):
        raise HTTPException(status_code=422, detail="Vui lòng nhập hành động khắc phục trước khi hoàn thành.")
    now = datetime.utcnow()
    if trang_thai != "HOAN_THANH":
        phieu.hoan_tat_at = None
    elif phieu.trang_thai != "HOAN_THANH":
        phieu.hoan_tat_at = now
    phieu.trang_thai = trang_thai
    phieu.updated_by = str((user or {}).get("ma_nv") or "")
    phieu.updated_at = now


# ─── Ảnh ─────────────────────────────────────────────────────────────────────

def _sniff_image(data: bytes) -> str | None:
    if data.startswith(b"\xff\xd8\xff"):
        return ".jpg"
    if data.startswith(b"\x89PNG\r\n\x1a\n"):
        return ".png"
    if data[:4] == b"RIFF" and data[8:12] == b"WEBP":
        return ".webp"
    if data[:6] in (b"GIF87a", b"GIF89a"):
        return ".gif"
    return None


def read_images(files: list[UploadFile], *, limit: int = MAX_IMAGES) -> list[tuple[str, bytes]]:
    """Kiểm tra toàn bộ ảnh trước khi ghi bất kỳ file nào. Trả về (tên file mới, nội dung)."""
    files = [f for f in files if f.filename]
    if len(files) > limit:
        raise HTTPException(status_code=422, detail=f"Chỉ đính kèm tối đa {MAX_IMAGES} ảnh. / Maximum {MAX_IMAGES} photos.")
    result: list[tuple[str, bytes]] = []
    for file in files:
        data = file.file.read(MAX_IMAGE_BYTES + 1)
        if len(data) > MAX_IMAGE_BYTES:
            raise HTTPException(status_code=422, detail=f"{file.filename}: ảnh lớn hơn 8 MB. / Photo is larger than 8 MB.")
        suffix = _sniff_image(data)
        if not suffix:
            raise HTTPException(status_code=422, detail=f"{file.filename}: chỉ nhận ảnh JPG, PNG, WEBP, GIF. / Only JPG, PNG, WEBP, GIF photos.")
        result.append((f"{uuid4().hex}{suffix}", data))
    return result


def write_images(phieu_id: int, images: list[tuple[str, bytes]]) -> None:
    if not images:
        return
    folder = IMAGE_DIR / str(phieu_id)
    folder.mkdir(parents=True, exist_ok=True)
    for name, data in images:
        (folder / name).write_bytes(data)


def delete_images(phieu_id: int, names: list[str]) -> None:
    for name in names:
        (IMAGE_DIR / str(phieu_id) / name).unlink(missing_ok=True)


def delete_all_images(phieu_id: int) -> None:
    shutil.rmtree(IMAGE_DIR / str(phieu_id), ignore_errors=True)


def image_names(raw: str) -> list[str]:
    return list(json.loads(raw or "[]"))


# ─── Phiếu ───────────────────────────────────────────────────────────────────

def create_phieu(session: Session, values: dict, images: list[tuple[str, bytes]]) -> CustomerPhieu:
    """Cấp mã (5S - 151226 - XNM2 - Tổ Cắt - #1) và lưu. Hai phiếu gửi cùng lúc trùng mã thì cấp lại."""
    ngay = today_vn()
    tien_to = " - ".join((values["chu_de"], f"{ngay:%d%m%y}", values["don_vi"], values["khu_vuc"]))
    for _ in range(10):
        last = session.exec(
            select(func.max(CustomerPhieu.so_thu_tu)).where(
                CustomerPhieu.ngay == ngay,
                CustomerPhieu.chu_de == values["chu_de"],
                CustomerPhieu.don_vi == values["don_vi"],
                CustomerPhieu.khu_vuc == values["khu_vuc"],
            )
        ).one()
        so_thu_tu = int(last or 0) + 1
        phieu = CustomerPhieu(
            **values,
            ngay=ngay,
            so_thu_tu=so_thu_tu,
            ma_phieu=f"{tien_to} - #{so_thu_tu}",
            hinh_anh=json.dumps([name for name, _ in images]),
        )
        session.add(phieu)
        try:
            session.flush()
        except IntegrityError:
            session.rollback()
            continue
        phieu_id = int(phieu.id)
        try:
            write_images(phieu_id, images)
            session.commit()
        except Exception:
            session.rollback()
            delete_all_images(phieu_id)
            raise
        session.refresh(phieu)
        return phieu
    raise HTTPException(status_code=503, detail="Hệ thống đang bận, vui lòng gửi lại phiếu. / System is busy, please submit again.")


def phieu_out(phieu: CustomerPhieu) -> PhieuOut:
    def urls(raw: str) -> list[str]:
        return [f"/api/customer/phieu/{phieu.id}/anh/{name}" for name in image_names(raw)]

    don_vi = DON_VI_BY_MA.get(phieu.don_vi)
    return PhieuOut(
        **phieu.model_dump(exclude={"hinh_anh", "hinh_anh_khac_phuc"}),
        don_vi_ten=don_vi.ten if don_vi else phieu.don_vi,
        hinh_anh=urls(phieu.hinh_anh),
        hinh_anh_khac_phuc=urls(phieu.hinh_anh_khac_phuc),
    )


# ─── Email ───────────────────────────────────────────────────────────────────

def _default_recipient(employee: GeneralEmployee, don_vi: str) -> bool:
    """Mặc định theo sheet 2: GĐ/PGĐ và SA của xí nghiệp phát sinh + KSHT P.TH."""
    if (employee.don_vi or "").strip() == "P.TH":
        return (employee.bo_phan or "").strip().upper() == "KSHT"
    chuc_vu = (employee.chuc_vu or "").strip().upper()
    return don_vi_of(employee.don_vi) == don_vi and chuc_vu in {"GĐXN", "PGĐXN", "SA"}


def _dang_nhan(session: Session) -> dict[str, str]:
    """Tóm tắt phạm vi nhận của từng email tự thêm, vd "XNM2 (mọi chủ đề) · XNM3 (5S, Kỹ thuật)"."""
    chu_de = list_chu_de(session)
    dang_hien = {cd.ten for cd in chu_de if cd.active}
    nhan: dict[str, dict[str, set[str]]] = {}
    for row in session.exec(
        select(CustomerNguoiNhan).where(
            CustomerNguoiNhan.ma_nv.startswith("EMAIL:"), CustomerNguoiNhan.nhan == True  # noqa: E712
        )
    ).all():
        nhan.setdefault(row.ma_nv, {}).setdefault(row.don_vi, set()).add(row.chu_de)

    def mo_ta(chon: set[str]) -> str:
        return "mọi chủ đề" if dang_hien <= chon else ", ".join(cd.ten for cd in chu_de if cd.ten in chon)

    return {
        ma: " · ".join(f"{dv.ten} ({mo_ta(theo_don_vi[dv.ma])})" for dv in DON_VI if dv.ma in theo_don_vi)
        for ma, theo_don_vi in nhan.items()
    }


def list_recipients(session: Session, chu_de: str, don_vi: str) -> list[NguoiNhanOut]:
    """Email admin tự thêm (mặc định không nhận) + mọi nhân sự có email, kèm trạng thái tick nhận email cho đơn vị phát sinh."""
    overrides = {
        row.ma_nv: row.nhan
        for row in session.exec(
            select(CustomerNguoiNhan).where(
                CustomerNguoiNhan.chu_de == chu_de, CustomerNguoiNhan.don_vi == don_vi
            )
        ).all()
    }
    employees = session.exec(
        select(GeneralEmployee)
        .where(GeneralEmployee.email != "")
        .order_by(GeneralEmployee.don_vi, GeneralEmployee.ho_ten)
    ).all()
    khac = session.exec(select(CustomerEmailKhac).order_by(CustomerEmailKhac.ten, CustomerEmailKhac.id)).all()
    dang_nhan = _dang_nhan(session) if khac else {}
    return [
        NguoiNhanOut(
            ma_nv=k.ma_nhan, ho_ten=k.ten, chuc_vu=k.chuc_vu, don_vi="Email khác", bo_phan="",
            email=k.email, nhan=overrides.get(k.ma_nhan, False), email_khac_id=k.id,
            dang_nhan=dang_nhan.get(k.ma_nhan, ""),
        )
        for k in khac
    ] + [
        NguoiNhanOut(
            ma_nv=e.ma_nv, ho_ten=e.ho_ten, chuc_vu=e.chuc_vu, don_vi=e.don_vi, bo_phan=e.bo_phan,
            email=e.email.strip(), nhan=overrides.get(e.ma_nv, _default_recipient(e, don_vi)),
        )
        for e in employees
    ]


def build_email(phieu: CustomerPhieu, recipients: list[str]) -> EmailMessage:
    from app.audit_reminders import _base_url

    don_vi = DON_VI_BY_MA[phieu.don_vi].ten
    url = f"{_base_url()}/customer/theo-doi?phieu={phieu.id}"
    so_anh = len(image_names(phieu.hinh_anh))
    rows = [
        ("Mã phiếu", phieu.ma_phieu),
        ("Ngày", f"{phieu.ngay:%d/%m/%Y}"),
        ("Khách hàng", phieu.khach_hang),
        ("Người khai báo", phieu.ho_ten),
        ("Khu vực", f"{don_vi} - {phieu.khu_vuc}"),
        ("Chủ đề", phieu.chu_de),
        ("Mô tả vấn đề", phieu.mo_ta or "(không có)"),
        ("Hình ảnh", f"{so_anh} ảnh, xem trên hệ thống" if so_anh else "(không có)"),
    ]
    table = "".join(
        f'<tr><td style="padding:8px 16px 8px 0;color:#667085;vertical-align:top;white-space:nowrap">{label}</td>'
        f'<td style="padding:8px 0;white-space:pre-line">{html.escape(value)}</td></tr>'
        for label, value in rows
    )
    message = EmailMessage()
    sender = settings.smtp_from_email.strip() or settings.smtp_username.strip()
    message["Subject"] = f"[{phieu.ma_phieu}] Khách hàng {phieu.khach_hang} khai báo vấn đề"
    message["From"] = formataddr((settings.smtp_from_name, sender))
    message["To"] = ", ".join(recipients)
    message.set_content(
        "Khách hàng vừa khai báo một vấn đề tại hiện trường:\n\n"
        + "\n".join(f"{label}: {value}" for label, value in rows)
        + f"\n\nXem và cập nhật hành động khắc phục: {url}\n\nĐây là email tự động, vui lòng không phản hồi."
    )
    message.add_alternative(
        '<html lang="vi"><body style="margin:0;background:#f5f7fa;font-family:Arial,sans-serif;color:#1f2937">'
        '<div style="max-width:680px;margin:0 auto;padding:24px">'
        '<div style="background:#fff;border-radius:10px;padding:28px">'
        "<p>Khách hàng vừa khai báo một vấn đề tại hiện trường:</p>"
        f'<table style="border-collapse:collapse">{table}</table>'
        f'<p><a href="{html.escape(url)}" style="color:#005a9c;font-weight:700">'
        "Xem phiếu và cập nhật hành động khắc phục</a></p>"
        '<p style="color:#667085">Đây là email tự động, vui lòng không phản hồi.</p>'
        "</div></div></body></html>",
        subtype="html",
    )
    return message


def email_enabled(session: Session) -> bool:
    """Admin phải chủ động bật trong Cài đặt, tránh gửi nhầm khi danh sách người nhận chưa chốt."""
    setting = session.get(CustomerCaiDat, 1)
    return bool(setting and setting.gui_email)


def send_phieu_email(phieu_id: int) -> None:
    """Chạy nền sau khi đã trả kết quả cho khách; lỗi email không ảnh hưởng phiếu đã lưu."""
    from app.audit_reminders import _send_message, smtp_is_configured
    from app.db import engine

    try:
        with Session(engine) as session:
            phieu = session.get(CustomerPhieu, phieu_id)
            if not phieu:
                return
            people = list_recipients(session, phieu.chu_de, phieu.don_vi)
            recipients = list(dict.fromkeys(p.email for p in people if p.nhan and "@" in p.email))
            if not email_enabled(session):
                status = "TAT"
            elif not recipients:
                status = "KHONG_CO_NGUOI_NHAN"
            elif not smtp_is_configured():
                status = "CHUA_CAU_HINH"
            else:
                try:
                    _send_message(build_email(phieu, recipients))
                    status = "DA_GUI"
                except Exception:
                    logger.exception("Không gửi được email phiếu khách hàng %s", phieu.ma_phieu)
                    status = "LOI"
            phieu.email_trang_thai = status
            session.add(phieu)
            session.commit()
    except Exception:
        logger.exception("Lỗi khi xử lý email phiếu khách hàng #%s", phieu_id)


# ─── Danh mục khách hàng, chủ đề, khu vực ────────────────────────────────────

def seed_danh_muc(engine) -> None:
    with Session(engine) as session:
        if not session.exec(select(CustomerKhachHang.id).limit(1)).first():
            session.add_all(CustomerKhachHang(ten=ten) for ten in KHACH_HANG_MAC_DINH)
        if not session.exec(select(CustomerChuDe.id).limit(1)).first():
            session.add_all(CustomerChuDe(ten=ten, ten_en=en) for ten, en in CHU_DE_MAC_DINH.items())
        da_co = set(session.exec(select(CustomerKhuVuc.don_vi).distinct()).all())
        session.add_all(
            CustomerKhuVuc(don_vi=dv.ma, ten=ten, ten_en=TIENG_ANH.get(ten, ""))
            for dv in DON_VI if dv.ma not in da_co for ten in dv.khu_vuc
        )
        session.commit()


def list_chu_de(session: Session) -> list[CustomerChuDe]:
    return list(session.exec(select(CustomerChuDe).order_by(CustomerChuDe.id)).all())


def list_khu_vuc(session: Session, don_vi: str | None = None) -> list[CustomerKhuVuc]:
    query = select(CustomerKhuVuc).order_by(CustomerKhuVuc.id)
    if don_vi is not None:
        query = query.where(CustomerKhuVuc.don_vi == don_vi)
    return list(session.exec(query).all())


def tieng_anh(session: Session) -> dict[str, str]:
    """Bản dịch cho giao diện: danh mục cố định + khu vực, chủ đề do admin quản lý."""
    khu_vuc = {kv.ten: kv.ten_en for kv in list_khu_vuc(session)}
    chu_de = {cd.ten: cd.ten_en for cd in list_chu_de(session) if cd.ten_en}
    return {ten: en for ten, en in (TIENG_ANH | khu_vuc | chu_de).items() if en}


def require_other_active(row: CustomerChuDe | CustomerKhuVuc, rows: list) -> None:
    """Mục bắt buộc trên phiếu: ẩn hết thì khách không gửi được."""
    if row.active and not any(r.active for r in rows if r.id != row.id):
        raise HTTPException(status_code=409, detail="Phải còn ít nhất một mục đang hiện trên phiếu.")
