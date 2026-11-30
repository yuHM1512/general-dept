from __future__ import annotations

from datetime import date, datetime

from sqlalchemy import Index
from sqlmodel import Field, SQLModel


class HangingOutputDaily(SQLModel, table=True):
    """Sản lượng ra chuyền / ngày / MONo do app chuyền treo của từng XN đẩy lên."""

    __tablename__ = "rcp_hanging_output"

    id: int | None = Field(default=None, primary_key=True)
    don_vi: str = Field(index=True)          # APP_UNIT của server XN: XN1-V1 / XN2 / XN3
    mono: str
    style_no: str = ""                       # mã hàng gán trong tPlanMaster
    line_no: int | None = None               # tổ gán trong tPlanMaster
    ngay_sx: date = Field(index=True)
    qty: int = 0
    defective_qty: int = 0
    synced_at: datetime = Field(default_factory=datetime.utcnow)


Index(
    "ux_rcp_hanging_output_key",
    HangingOutputDaily.don_vi,
    HangingOutputDaily.mono,
    HangingOutputDaily.ngay_sx,
    unique=True,
)
