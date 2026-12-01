"""SQLModel cho giờ giải lao theo sheet công tháng."""
from __future__ import annotations

from datetime import date

from sqlmodel import Field, SQLModel


class CongGiaiLao(SQLModel, table=True):
    __tablename__ = "cong_giai_lao"

    id: int | None = Field(default=None, primary_key=True)
    id_depart: int | None = Field(default=None, foreign_key="department.id", index=True)
    sheet_name: str | None = Field(default=None)
    # Thứ tự khung giờ trong cùng một sheet (0, 1, 2...).
    thu_tu: int | None = Field(default=None)
    time_start: str | None = Field(default=None)
    time_end: str | None = Field(default=None)
    created_at: date | None = Field(default=None)
    updated_at: date | None = Field(default=None)
