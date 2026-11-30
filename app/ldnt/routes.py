"""API đọc sổ có thai và sổ con nhỏ, gộp theo mã nhân viên."""
from __future__ import annotations

from fastapi import APIRouter, HTTPException, Query

from app.ldnt.schemas import LdntNhanVienListOut, LdntSheetListOut
from app.ldnt.service import LdntAccessError, list_sheet_names, load_employees


router = APIRouter(prefix="/api/ldnt", tags=["Lao động nữ có thai"])


def _split_values(values: list[str] | None) -> list[str] | None:
    if not values:
        return None
    names: list[str] = []
    for value in values:
        names.extend(part.strip() for part in value.split(",") if part.strip())
    return names or None


def _call(loader):
    try:
        return loader()
    except LdntAccessError as exc:
        raise HTTPException(status_code=exc.status_code, detail=exc.detail) from exc


@router.get("/sheets", response_model=LdntSheetListOut)
def api_ldnt_sheets() -> LdntSheetListOut:
    """Danh sách tab của sổ có thai và sổ con nhỏ dưới 12 tháng."""
    return _call(list_sheet_names)


@router.get("", response_model=LdntNhanVienListOut)
def api_ldnt_employees(
    sheet: list[str] | None = Query(
        default=None,
        description="Tên tab. Có thể lặp tham số hoặc cách nhau bằng dấu phẩy. Bỏ trống để lấy tất cả.",
    ),
    nam: int | None = Query(default=None, ge=2000, le=2100, description="Chỉ lấy dòng thuộc mốc NĂM trên sheet"),
    ma_so: list[str] | None = Query(
        default=None,
        description="Mã nhân viên. Có thể lặp tham số hoặc cách nhau bằng dấu phẩy.",
    ),
) -> LdntNhanVienListOut:
    """Gộp hai sổ theo mã nhân viên. Mỗi người có danh sách dòng có thai và dòng con nhỏ."""
    return _call(lambda: load_employees(_split_values(sheet), nam, _split_values(ma_so)))
