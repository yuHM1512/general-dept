"""Dựng file Excel chuẩn cho các nút "Xuất Excel" trên dashboard RCP (thuần, không I/O).

Mỗi sheet: tiêu đề → phạm vi lọc → thời điểm xuất → bảng (header màu primary, sọc nhạt,
định dạng số, cố định header, AutoFilter), không gridline mặc định của Excel.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from io import BytesIO
from typing import Any, Literal

from openpyxl import Workbook
from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
from openpyxl.utils import get_column_letter

ColKind = Literal["text", "center", "int", "vnd", "pct", "status"]

PRIMARY = "002C50"
PRIMARY_SOFT = "E6EEF5"
ZEBRA = "F5F7FA"
MUTED = "5B6470"
OK_FG, OK_BG = "1B6D24", "E3F1E4"
BAD_FG, BAD_BG = "B3261E", "FBE7E6"
FONT = "Arial"

_HEADER_ROW = 5
_NUMBER_FORMATS = {"int": "#,##0", "vnd": "#,##0", "pct": "0.0%"}
_STATUS_OK = {"Đạt", "Có"}


@dataclass
class Column:
    header: str
    width: float
    kind: ColKind = "text"


@dataclass
class Sheet:
    name: str  # ≤ 31 ký tự, không chứa []:*?/\
    title: str
    columns: list[Column]
    rows: list[list[Any]]
    total: list[Any] | None = None  # dòng tổng (in đậm) cuối bảng
    note: str | None = None  # ghi chú dưới tiêu đề (cách tính)


@dataclass
class Report:
    scope: str  # mô tả bộ lọc đang áp dụng
    exported: str  # "Xuất lúc ... bởi ..."
    sheets: list[Sheet] = field(default_factory=list)


def build_workbook(report: Report) -> bytes:
    wb = Workbook()
    wb.remove(wb.active)
    for spec in report.sheets:
        _write_sheet(wb.create_sheet(spec.name[:31]), spec, report)
    buf = BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _write_sheet(ws, spec: Sheet, report: Report) -> None:
    ncol = len(spec.columns)
    last_col = get_column_letter(ncol)

    ws.sheet_view.showGridLines = False
    ws.sheet_view.zoomScale = 100

    ws["A1"] = spec.title
    ws["A1"].font = Font(name=FONT, size=14, bold=True, color=PRIMARY)
    ws["A2"] = report.scope
    ws["A2"].font = Font(name=FONT, size=10, color=MUTED)
    ws["A3"] = f"{report.exported}" + (f" · {spec.note}" if spec.note else "")
    ws["A3"].font = Font(name=FONT, size=9, italic=True, color=MUTED)
    ws.row_dimensions[1].height = 22

    thin_white = Side(style="thin", color="FFFFFF")
    for idx, col in enumerate(spec.columns, start=1):
        cell = ws.cell(row=_HEADER_ROW, column=idx, value=col.header)
        cell.font = Font(name=FONT, size=10, bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor=PRIMARY)
        cell.alignment = Alignment(
            horizontal="right" if col.kind in _NUMBER_FORMATS else "center" if col.kind in ("center", "status") else "left",
            vertical="center",
            wrap_text=True,
        )
        cell.border = Border(left=thin_white, right=thin_white)
        ws.column_dimensions[get_column_letter(idx)].width = col.width
    ws.row_dimensions[_HEADER_ROW].height = 30

    body_font = Font(name=FONT, size=10)
    zebra = PatternFill("solid", fgColor=ZEBRA)
    row_idx = _HEADER_ROW
    for i, values in enumerate(spec.rows):
        row_idx += 1
        _write_row(ws, row_idx, spec.columns, values, body_font, zebra if i % 2 else None)

    if not spec.rows:
        row_idx += 1
        ws.cell(row=row_idx, column=1, value="Không có dữ liệu trong phạm vi lọc.").font = Font(name=FONT, size=10, italic=True, color=MUTED)

    if spec.total is not None and spec.rows:
        row_idx += 1
        top = Border(top=Side(style="medium", color=PRIMARY))
        _write_row(ws, row_idx, spec.columns, spec.total, Font(name=FONT, size=10, bold=True), PatternFill("solid", fgColor=PRIMARY_SOFT))
        for c in range(1, ncol + 1):
            ws.cell(row=row_idx, column=c).border = top

    ws.freeze_panes = ws.cell(row=_HEADER_ROW + 1, column=1)
    if spec.rows:
        data_end = _HEADER_ROW + len(spec.rows)
        ws.auto_filter.ref = f"A{_HEADER_ROW}:{last_col}{data_end}"

    # Print-friendly: ngang, vừa 1 trang chiều rộng, lặp lại header
    ws.page_setup.orientation = "landscape" if ncol > 6 else "portrait"
    ws.page_setup.paperSize = ws.PAPERSIZE_A4
    ws.page_setup.fitToWidth = 1
    ws.page_setup.fitToHeight = 0
    ws.sheet_properties.pageSetUpPr.fitToPage = True
    ws.print_title_rows = f"{_HEADER_ROW}:{_HEADER_ROW}"
    ws.print_options.horizontalCentered = True
    ws.page_margins.left = ws.page_margins.right = 0.4


# Shared style objects: openpyxl hashes styles per assignment, so reusing instances keeps large sheets fast.
_AL_RIGHT = Alignment(horizontal="right", vertical="center")
_AL_CENTER = Alignment(horizontal="center", vertical="center")
_AL_LEFT = Alignment(vertical="center")
_STATUS_STYLE = {
    True: (Font(name=FONT, size=10, bold=True, color=OK_FG), PatternFill("solid", fgColor=OK_BG)),
    False: (Font(name=FONT, size=10, bold=True, color=BAD_FG), PatternFill("solid", fgColor=BAD_BG)),
}


def _write_row(ws, row_idx: int, columns: list[Column], values: list[Any], font: Font, fill: PatternFill | None) -> None:
    for c, (col, value) in enumerate(zip(columns, values), start=1):
        cell = ws.cell(row=row_idx, column=c, value=value)
        cell.font = font
        if fill is not None:
            cell.fill = fill
        if col.kind in _NUMBER_FORMATS:
            cell.number_format = _NUMBER_FORMATS[col.kind]
            cell.alignment = _AL_RIGHT
        elif col.kind == "center":
            cell.alignment = _AL_CENTER
        elif col.kind == "status" and value:
            cell.font, cell.fill = _STATUS_STYLE[str(value) in _STATUS_OK]
            cell.alignment = _AL_CENTER
        else:
            cell.alignment = _AL_LEFT
