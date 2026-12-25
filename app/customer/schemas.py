from __future__ import annotations

from datetime import date

from pydantic import BaseModel, Field


class PhieuCreated(BaseModel):
    ma_phieu: str


class PhieuOut(BaseModel):
    id: int
    ma_phieu: str
    ngay: date
    khach_hang: str
    ho_ten: str
    don_vi: str
    don_vi_ten: str
    khu_vuc: str
    chu_de: str
    mo_ta: str
    hinh_anh: list[str]
    hanh_dong_tuc_thoi: str
    hanh_dong_phong_ngua: str
    don_vi_thuc_hien: str
    nguoi_thuc_hien: str
    thoi_han: date | None
    hinh_anh_khac_phuc: list[str]
    trang_thai: str
    email_trang_thai: str


class TrangThaiUpdate(BaseModel):
    trang_thai: str


class KhachHangIn(BaseModel):
    ten: str = Field(max_length=120)


class KhachHangUpdate(BaseModel):
    active: bool


class KhachHangOut(BaseModel):
    id: int
    ten: str
    active: bool


class ChuDeIn(BaseModel):
    ten: str = Field(max_length=200)
    ten_en: str = Field(default="", max_length=200)


class KhuVucIn(ChuDeIn):
    don_vi: str


class DanhMucUpdate(BaseModel):
    """Chủ đề hoặc khu vực. Chỉ gửi trường cần đổi. Không cho đổi tên tiếng Việt vì mã phiếu cũ đã chứa tên này."""

    active: bool | None = None
    ten_en: str | None = Field(default=None, max_length=200)


class DanhMucOut(BaseModel):
    id: int
    ten: str
    ten_en: str
    active: bool


class NguoiNhanOut(BaseModel):
    ma_nv: str
    ho_ten: str
    chuc_vu: str
    don_vi: str
    bo_phan: str
    email: str
    nhan: bool
    email_khac_id: int | None = None      # chỉ có với email admin tự thêm
    dang_nhan: str = ""                   # email tự thêm: đang nhận ở đơn vị, chủ đề nào


class EmailKhacIn(BaseModel):
    """Thêm email và tick nhận luôn cho mọi cặp chủ đề + đơn vị đã chọn."""

    ten: str = Field(max_length=300)
    email: str = Field(max_length=300)
    chuc_vu: str = Field(default="", max_length=300)
    chu_de: list[str]
    don_vi: list[str]


class NguoiNhanUpdate(BaseModel):
    chu_de: str
    don_vi: str
    ma_nv: str
    nhan: bool


class CaiDat(BaseModel):
    gui_email: bool


class OkOut(BaseModel):
    ok: bool = True
