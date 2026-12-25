from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import UniqueConstraint
from sqlmodel import Field, SQLModel


class CustomerKhachHang(SQLModel, table=True):
    """Danh mục khách hàng để tick chọn trên phiếu."""

    __tablename__ = "customer_khach_hang"

    id: int | None = Field(default=None, primary_key=True)
    ten: str = Field(max_length=120, unique=True)
    active: bool = Field(default=True, index=True)


class CustomerChuDe(SQLModel, table=True):
    """Danh mục chủ đề trên phiếu. Ẩn = khách không chọn được nữa, phiếu cũ vẫn giữ nguyên."""

    __tablename__ = "customer_chu_de"

    id: int | None = Field(default=None, primary_key=True)
    ten: str = Field(max_length=30, unique=True)
    ten_en: str = Field(default="", max_length=60)      # trống = chỉ hiện tên tiếng Việt
    active: bool = Field(default=True)


class CustomerKhuVuc(SQLModel, table=True):
    """Khu vực / bộ phận của từng đơn vị. Ẩn giống chủ đề."""

    __tablename__ = "customer_khu_vuc"
    __table_args__ = (UniqueConstraint("don_vi", "ten", name="uq_customer_khu_vuc_don_vi_ten"),)

    id: int | None = Field(default=None, primary_key=True)
    don_vi: str = Field(max_length=30)                  # mã trong catalog.DON_VI
    ten: str = Field(max_length=60)
    ten_en: str = Field(default="", max_length=60)      # cùng tên ở các đơn vị thì cùng bản dịch
    active: bool = Field(default=True)


class CustomerPhieu(SQLModel, table=True):
    """Một phiếu = một vấn đề khách hàng phản hồi, kèm phần xử lý (HĐKP) của nhà máy."""

    __tablename__ = "customer_phieu"
    __table_args__ = (UniqueConstraint("ma_phieu", name="uq_customer_phieu_ma"),)

    id: int | None = Field(default=None, primary_key=True)
    ma_phieu: str = Field(max_length=200)         # 5S - 151226 - XNM2 - Tổ Cắt - #1
    ngay: date = Field(index=True)                # ngày theo giờ Việt Nam
    so_thu_tu: int                                # số thứ tự theo chủ đề + ngày + khu vực

    # Khách hàng phản hồi
    khach_hang: str = Field(max_length=120)
    ho_ten: str = Field(max_length=120)
    don_vi: str = Field(max_length=30, index=True)
    khu_vuc: str = Field(max_length=120)
    chu_de: str = Field(max_length=30, index=True)
    mo_ta: str = Field(default="")
    hinh_anh: str = Field(default="[]")           # JSON list tên file

    # Nhà máy khắc phục
    hanh_dong_tuc_thoi: str = Field(default="")
    hanh_dong_phong_ngua: str = Field(default="")
    don_vi_thuc_hien: str = Field(default="", max_length=60)
    nguoi_thuc_hien: str = Field(default="", max_length=120)
    thoi_han: date | None = Field(default=None)
    hinh_anh_khac_phuc: str = Field(default="[]")
    trang_thai: str = Field(default="CHUA_THUC_HIEN", max_length=20, index=True)
    hoan_tat_at: datetime | None = Field(default=None)

    # CHO_GUI | DA_GUI | TAT | LOI | CHUA_CAU_HINH | KHONG_CO_NGUOI_NHAN
    email_trang_thai: str = Field(default="CHO_GUI", max_length=30)
    updated_by: str = Field(default="", max_length=16)
    created_at: datetime = Field(default_factory=datetime.utcnow)
    updated_at: datetime = Field(default_factory=datetime.utcnow)


class CustomerCaiDat(SQLModel, table=True):
    """Cài đặt chung, chỉ một dòng id=1. Chưa có dòng = mặc định."""

    __tablename__ = "customer_cai_dat"

    id: int = Field(default=1, primary_key=True)
    gui_email: bool = Field(default=False)


class CustomerEmailKhac(SQLModel, table=True):
    """Người nhận email không có trong danh sách nhân sự. Tick theo chủ đề + đơn vị nằm ở CustomerNguoiNhan."""

    __tablename__ = "customer_email_khac"

    id: int | None = Field(default=None, primary_key=True)
    ten: str = Field(max_length=120)
    email: str = Field(max_length=200, unique=True)
    chuc_vu: str = Field(default="", max_length=120)    # chức vụ / nơi làm việc, chỉ để nhận ra người này

    @property
    def ma_nhan(self) -> str:
        """Khoá thay cho ma_nv trong customer_nguoi_nhan."""
        return f"EMAIL:{self.id}"


class CustomerNguoiNhan(SQLModel, table=True):
    """Tick nhận email khác với mặc định. Không có dòng = theo quy tắc mặc định trong service."""

    __tablename__ = "customer_nguoi_nhan"

    chu_de: str = Field(primary_key=True, max_length=30)
    don_vi: str = Field(primary_key=True, max_length=30)
    ma_nv: str = Field(primary_key=True, max_length=16)     # hoặc CustomerEmailKhac.ma_nhan
    nhan: bool
