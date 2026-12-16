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


class NguoiNhanOut(BaseModel):
    ma_nv: str
    ho_ten: str
    chuc_vu: str
    don_vi: str
    bo_phan: str
    email: str
    nhan: bool


class NguoiNhanUpdate(BaseModel):
    chu_de: str
    don_vi: str
    ma_nv: str
    nhan: bool


class CaiDat(BaseModel):
    gui_email: bool


class OkOut(BaseModel):
    ok: bool = True
