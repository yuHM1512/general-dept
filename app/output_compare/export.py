"""Xuất bảng chi tiết đối chiếu ra Excel (thuần, không I/O — dễ test).

Trạng thái và nhóm xử lý được tính ở client (ngưỡng % chỉnh trực tiếp trên trang),
server chỉ định dạng các dòng client gửi lên thành file .xlsx.
"""
from __future__ import annotations

from datetime import date
from io import BytesIO

from app.output_compare.schemas import ExportRequest

COLUMNS: list[tuple[str, int]] = [
    ("Ngày", 12), ("XN", 6), ("Tổ", 11), ("Mã hàng", 14), ("Mã hàng Bravo8", 22), ("KH ghi", 22),
    ("MONo (chuyền treo)", 28), ("Chuyền treo", 12), ("Bravo8", 12), ("Chênh lệch", 12), ("%", 8),
    ("Trạng thái", 18), ("Ghi chú", 26), ("Nhóm xử lý", 34),
]
NUM_COLS = {"Chuyền treo", "Bravo8", "Chênh lệch"}


def build_export_workbook(req: ExportRequest) -> bytes:
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Font, PatternFill
    from openpyxl.utils import get_column_letter

    wb = Workbook()
    ws = wb.active
    ws.title = "Doi chieu"

    title = f"Đối chiếu sản lượng chuyền treo vs Bravo8 · {_ddmmyyyy(req.date_from)} – {_ddmmyyyy(req.date_to)}"
    ws.append([title])
    ws["A1"].font = Font(bold=True, size=13)
    ws.append([req.filter_note or ""])
    ws["A2"].font = Font(italic=True, color="414750")
    ws.append([])

    header_row = 4
    ws.append([c for c, _ in COLUMNS])
    for idx, (_, width) in enumerate(COLUMNS, start=1):
        cell = ws.cell(row=header_row, column=idx)
        cell.font = Font(bold=True, color="FFFFFF")
        cell.fill = PatternFill("solid", fgColor="002C50")
        cell.alignment = Alignment(vertical="center", wrap_text=True)
        ws.column_dimensions[get_column_letter(idx)].width = width

    for r in req.rows:
        ws.append([
            r.ngay, r.xi_nghiep, r.to, r.ma_hang, r.ma_hang_b8 or "", ", ".join(r.style_ke_hoach),
            "\n".join(r.monos), r.hl_qty, r.b8_qty, r.diff,
            r.diff_pct / 100 if r.diff_pct is not None else None,
            r.trang_thai, r.ghi_chu or "", r.nhom_xu_ly or "",
        ])
        row_idx = ws.max_row
        ws.cell(row=row_idx, column=1).number_format = "DD/MM/YYYY"
        for idx, (name, _) in enumerate(COLUMNS, start=1):
            if name in NUM_COLS:
                ws.cell(row=row_idx, column=idx).number_format = "#,##0;-#,##0"
            elif name == "%":
                ws.cell(row=row_idx, column=idx).number_format = "+0.0%;-0.0%;0.0%"
        if len(r.monos) > 1:
            ws.cell(row=row_idx, column=7).alignment = Alignment(wrap_text=True, vertical="top")

    ws.freeze_panes = ws.cell(row=header_row + 1, column=1)
    if req.rows:
        ws.auto_filter.ref = f"A{header_row}:{get_column_letter(len(COLUMNS))}{ws.max_row}"

    buf = BytesIO()
    wb.save(buf)
    return buf.getvalue()


def _ddmmyyyy(d: date) -> str:
    return d.strftime("%d/%m/%Y")
