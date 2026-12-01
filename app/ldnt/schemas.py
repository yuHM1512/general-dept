from __future__ import annotations

from pydantic import BaseModel, Field


class LdntLanKham(BaseModel):
    lan: int
    ngay: list[str] = Field(default_factory=list)
    goc: str = ""


class LdntRow(BaseModel):
    nguon: str
    sheet: str
    dong: int
    nam: int | None = None
    stt: str = ""
    ho_ten: str = ""
    ma_so: str = ""
    nang_nhoc_doc_hai: str = ""
    to: str = ""
    bo_phan: str = ""
    to_bo_phan: str = ""
    thoi_diem_thong_bao: str = ""
    so_tuan_thai: str = ""
    thoi_diem_du_sinh: str = ""
    thoi_diem_26_tuan: str = ""
    lan_kham: list[LdntLanKham] = Field(default_factory=list)
    ngay_nghi_sinh: str = ""
    ngay_di_lam_lai: str = ""
    ngay_sinh_con: str = ""
    ngay_con_du_12_thang: str = ""
    gio_ra_vao: str = ""
    ghi_chu: str = ""
    khac: dict[str, str] = Field(default_factory=dict)


class LdntNhanVien(BaseModel):
    ma_so: str
    ho_ten: str = ""
    to_bo_phan: str = ""
    nang_nhoc_doc_hai: str = ""
    co_thai: list[LdntRow] = Field(default_factory=list)
    con_nho: list[LdntRow] = Field(default_factory=list)


class LdntNhanVienListOut(BaseModel):
    so_nhan_vien: int
    nhan_vien: list[LdntNhanVien]


class LdntSourceSheets(BaseModel):
    spreadsheet_id: str
    tieu_de: str
    sheets: list[str]


class LdntSheetListOut(BaseModel):
    co_thai: LdntSourceSheets
    con_nho: LdntSourceSheets
