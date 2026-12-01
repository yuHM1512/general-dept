from __future__ import annotations

from datetime import date

from pydantic import BaseModel, Field


class ExportRow(BaseModel):
    """1 dòng bảng chi tiết, đã kèm trạng thái/nhóm xử lý do client tính theo ngưỡng đang chọn."""

    ngay: date
    xi_nghiep: str
    to: str
    ma_hang: str | None = None
    ma_hang_b8: str | None = None
    style_ke_hoach: list[str] = Field(default_factory=list)
    monos: list[str] = Field(default_factory=list)
    hl_qty: int | None = None
    b8_qty: int | None = None
    diff: int | None = None
    diff_pct: float | None = None
    trang_thai: str
    ghi_chu: str | None = None
    nhom_xu_ly: str | None = None


class ExportRequest(BaseModel):
    date_from: date
    date_to: date
    filter_note: str | None = None
    rows: list[ExportRow] = Field(max_length=20000)
