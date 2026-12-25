from __future__ import annotations

from pydantic import BaseModel, Field


class CheckCongSheet(BaseModel):
    ten: str
    html: str


class CheckCongFile(BaseModel):
    ten_file: str
    so_sheet: int
    sheets: list[CheckCongSheet] = Field(default_factory=list)


class CheckCongO(BaseModel):
    sheet: str
    r: int
    c: int
    tinh: bool = False
    dem: bool = False
    ngay: int | None = None
    gio_chuan: int | None = None


class CheckCongLech(BaseModel):
    ma_nv: str
    ngay: int
    gio_thang: str
    tong_chi_tiet: str
    loai: str = "ngay"
    dang_lech: bool = True
    # "trong" / "chu": công tháng trống hoặc ghi chữ trong khi công chi tiết có giờ
    canh_bao_thang: str | None = None
    # Giờ công tháng tối thiểu của ngày (8, thứ 7 là 4); None = mang thai / nuôi con nhỏ, bỏ qua
    gio_toi_thieu: float | None = None
    # Ngày không có công chi tiết: chỉ kiểm tra công tháng, không so 2 file
    khong_chi_tiet: bool = False
    ngay_thieu: list[int] = Field(default_factory=list)
    ky_hieu: list[str] = Field(default_factory=list)
    cot_ngay: list[int] | None = None
    gio_moi_ngay: float | None = None
    gio_dung: float | None = None
    so_khung: int | None = None
    theo_vao_ra: bool | None = None
    so_ngay_lam: int | None = None
    ngay_bo_qua: list[str] = Field(default_factory=list)
    thang: list[CheckCongO] = Field(default_factory=list)
    chi_tiet: list[CheckCongO] = Field(default_factory=list)


class CheckCongViTri(BaseModel):
    ma_nv: str
    side: str
    sheet: str
    r: int
    so_dong: int = 1
    cot_ten: list[int] = Field(default_factory=list)
    cot_ma: int | None = None


class CheckCongPreview(BaseModel):
    cong_thang: CheckCongFile
    cong_chi_tiet: CheckCongFile
    lech: list[CheckCongLech] = Field(default_factory=list)
    vi_tri: list[CheckCongViTri] = Field(default_factory=list)
    canh_bao: str | None = None
    ban_nhap: int | None = None


class CheckCongSua(BaseModel):
    side: str
    sheet: str
    r: int
    c: int
    text: str = ""


class CheckCongDraftIn(BaseModel):
    ban_nhap: int
    edits: list[CheckCongSua] = Field(default_factory=list)
    sheet_thang: str | None = None
    sheet_chi_tiet: str | None = None


class CheckCongDraftOut(CheckCongPreview):
    edits: list[CheckCongSua] = Field(default_factory=list)
    sheet_thang: str | None = None
    sheet_chi_tiet: str | None = None


class CheckCongGiaiLaoItem(BaseModel):
    sheet_name: str
    bat_dau: str = ""
    ket_thuc: str = ""
    gio: float = 0.3


class CheckCongSheetHtml(BaseModel):
    html: str


class CheckCongGiaiLaoSettings(BaseModel):
    items: list[CheckCongGiaiLaoItem] = Field(default_factory=list)
    sheet_names: list[str] = Field(default_factory=list)
    preview: CheckCongDraftOut | None = None
