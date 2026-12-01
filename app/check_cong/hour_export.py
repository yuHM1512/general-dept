"""Xuất giờ tổng từ file công chi tiết: một dòng một người."""
from __future__ import annotations

import re
from datetime import datetime, time
from io import BytesIO
from pathlib import Path

from app.check_cong.break_settings import (
    break_day_credit,
    config_for_sheet,
    windows_from_config,
)
from app.check_cong.service import (
    CheckCongFileError,
    _CODE_HEADERS,
    _day_punch_range,
    _day_spans,
    _value_punch_seconds,
    _find_code_col,
    _find_day_row,
    _find_name_cols,
    _fold,
    _is_break_header,
    _is_ot_header,
    _open_book,
    _plain_number,
    _read_name,
)

_UNIT_HEADERS = {"donvi", "xinghiep", "nhamay"}
_DEPT_HEADERS = {"bophan", "phongban", "bophanxuong"}
_HO_HEADERS = {"ho", "hodem", "hovadem", "hovatendem"}
_TEN_HEADERS = {"ten"}
_SKIP_NAMES = {"tong", "cong", "tongcong", "tonghop"}


def _clean_text(value: object) -> str:
    if value is None or isinstance(value, bool):
        return ""
    if isinstance(value, float) and value.is_integer():
        return str(int(value))
    if isinstance(value, int):
        return str(value)
    text = str(value).replace("\u00a0", " ").strip()
    return re.sub(r"\s+", " ", text)


def _export_code(value: object) -> str:
    """Mã nhân viên, kể cả khi Excel lưu dạng số (301) chứ không phải chữ."""
    if isinstance(value, bool):
        return ""
    if isinstance(value, (int, float)):
        if isinstance(value, float) and not value.is_integer():
            return ""
        text = str(int(value))
    elif isinstance(value, str):
        text = re.sub(r"\s+", "", value).upper()
    else:
        return ""
    if not text or _fold(text) in _CODE_HEADERS or _fold(text) in _SKIP_NAMES:
        return ""
    return text


def _split_vi_name(full: str) -> tuple[str, str]:
    """Họ và tên đệm là mọi từ trừ từ cuối. Từ cuối là tên."""
    parts = full.split()
    if not parts:
        return "", ""
    if len(parts) == 1:
        return "", parts[0]
    return " ".join(parts[:-1]), parts[-1]


def _duration_hours(value: object) -> float | None:
    """Số giờ. Ô giờ Excel (8:30) là 8,5 giờ. Mốc ngày-giờ thật thì không phải số giờ."""
    number = _plain_number(value)
    if number is not None:
        return number
    if isinstance(value, datetime):
        if value.year > 1900:
            return None
        return value.hour + value.minute / 60 + value.second / 3600
    if isinstance(value, time):
        return value.hour + value.minute / 60 + value.second / 3600
    return None


def _punch_hours(arrive: int | None, leave: int | None) -> float:
    if arrive is None or leave is None or arrive == leave:
        return 0.0
    if leave < arrive:
        leave += 24 * 3600
    return (leave - arrive) / 3600


def _ordered_punch_hours(ws, rows: list[int], cols: list[int]) -> float:
    """Ghép giờ vào/ra theo thứ tự cột. Cột sau sớm hơn cột trước thì tính ca qua đêm."""
    marks: list[int] = []
    for col in cols:
        found: list[int] = []
        for row in rows:
            found.extend(_value_punch_seconds(ws.cell(row, col).value))
        if found:
            marks.append(found[0])
    total = 0.0
    for index in range(0, len(marks) - 1, 2):
        total += _punch_hours(marks[index], marks[index + 1])
    return total


def _merge_values(ws) -> dict[tuple[int, int], object]:
    from openpyxl.utils import range_boundaries

    filled: dict[tuple[int, int], object] = {}
    for merged in ws.merged_cells.ranges:
        try:
            min_col, min_row, max_col, max_row = range_boundaries(str(merged))
        except (TypeError, ValueError):
            continue
        value = ws.cell(min_row, min_col).value
        if value in (None, ""):
            continue
        for row in range(min_row, max_row + 1):
            for col in range(min_col, max_col + 1):
                filled[(row, col)] = value
    return filled


def _cell_value(ws, row: int, col: int, filled: dict[tuple[int, int], object]) -> object:
    value = ws.cell(row, col).value
    if value not in (None, ""):
        return value
    return filled.get((row, col))


def _text_at(ws, row: int, col: int | None, filled: dict[tuple[int, int], object]) -> str:
    if not col:
        return ""
    return _clean_text(_cell_value(ws, row, col, filled))


def _banner_value(ws, header_row: int, labels: set[str]) -> str:
    """Nhãn phía trên bảng, dạng «Đơn vị: Xí nghiệp 1» hoặc ô kế bên."""
    if header_row <= 1:
        return ""
    limit_col = min(ws.max_column or 1, 12)
    for row in range(1, header_row):
        for col in range(1, limit_col + 1):
            raw = ws.cell(row, col).value
            if not isinstance(raw, str):
                continue
            folded = _fold(raw)
            if folded in labels:
                nxt = _clean_text(ws.cell(row, col + 1).value)
                if nxt and _fold(nxt) not in labels and _fold(nxt) not in _DEPT_HEADERS:
                    return nxt
            if ":" in raw:
                label, _, rest = raw.partition(":")
                if _fold(label) in labels and rest.strip():
                    return _clean_text(rest)
    return ""


def _daily_role(folded: str) -> str | None:
    if not folded:
        return None
    if _is_break_header(folded) or folded == "gl":
        return "break"
    if _is_ot_header(folded) or folded in {"tc", "tangca", "ot"}:
        return "ot"
    if folded in {"vao", "giovao", "vaolam", "den"}:
        return "in"
    if folded in {"ra", "giora", "ralam", "ve"}:
        return "out"
    if folded in {"cong", "giocong", "gio", "congngay"} or (
        "cong" in folded and "tang" not in folded and "nghi" not in folded and "giai" not in folded
    ):
        return "work"
    return None


def _total_role(folded: str) -> str | None:
    if not folded:
        return None
    if _is_break_header(folded):
        return "break"
    if _is_ot_header(folded):
        return "ot"
    if folded in {"tonggiocong", "giocong", "tonggiolamviec"}:
        return "work"
    if "tong" in folded and "gio" in folded and "tang" not in folded and "giai" not in folded:
        return "work"
    if folded == "tongcong":
        return "work"
    return None


def _header_cols(ws, last_row: int) -> dict[str, int]:
    found: dict[str, int] = {}
    limit_row = min(max(last_row, 1), 15)
    limit_col = ws.max_column or 1
    for row in range(1, limit_row + 1):
        for col in range(1, limit_col + 1):
            folded = _fold(ws.cell(row, col).value)
            if not folded:
                continue
            if "unit" not in found and folded in _UNIT_HEADERS:
                found["unit"] = col
            elif "dept" not in found and folded in _DEPT_HEADERS:
                found["dept"] = col
            elif "ho" not in found and folded in _HO_HEADERS:
                found["ho"] = col
            elif "ten" not in found and folded in _TEN_HEADERS:
                found["ten"] = col
    return found


def _total_columns(ws, day_row: int, day_cols: set[int]) -> dict[str, int]:
    """Cột tổng nằm ngoài các cột ngày. Ưu tiên tiêu đề có chữ «giờ» cho giờ công."""
    found: dict[str, tuple[int, str]] = {}
    limit_row = min(max(day_row, 1) + 1, 15)
    for row in range(1, limit_row + 1):
        for col in range(1, (ws.max_column or 1) + 1):
            if col in day_cols:
                continue
            folded = _fold(ws.cell(row, col).value)
            role = _total_role(folded)
            if not role:
                continue
            current = found.get(role)
            if current is None or ("gio" in folded and "gio" not in current[1]):
                found[role] = (col, folded)
    return {role: col for role, (col, _folded) in found.items()}


def _day_roles(ws, day_row: int, spans: dict[int, list[int]]) -> dict[int, dict[str, list[int]]]:
    roles: dict[int, dict[str, list[int]]] = {}
    for day, cols in spans.items():
        grouped: dict[str, list[int]] = {}
        for col in cols:
            role = None
            for row in (day_row + 1, day_row, max(day_row - 1, 1)):
                role = _daily_role(_fold(ws.cell(row, col).value))
                if role:
                    break
            if role in {"work", "ot", "break"}:
                grouped.setdefault(role, []).append(col)
        roles[day] = grouped
    return roles


def _sum_cols(ws, rows: list[int], cols: list[int], filled: dict[tuple[int, int], object]) -> float | None:
    if not cols:
        return None
    total = 0.0
    seen = False
    for row in rows:
        for col in cols:
            hours = _duration_hours(_cell_value(ws, row, col, filled))
            if hours is None:
                continue
            total += hours
            seen = True
    if not seen:
        return None
    return total


def _first_hours(ws, rows: list[int], col: int | None, filled: dict[tuple[int, int], object]) -> float | None:
    if not col:
        return None
    for row in rows:
        hours = _duration_hours(_cell_value(ws, row, col, filled))
        if hours is not None:
            return hours
    return None


def _day_work_hours(
    ws,
    rows: list[int],
    cols: list[int],
    grouped: dict[str, list[int]],
    filled: dict[tuple[int, int], object],
) -> float:
    """Giờ công một ngày (cột công / số / khoảng vào−ra) để xét ngày đủ công."""
    if grouped:
        part = _sum_cols(ws, rows, grouped.get("work") or [], filled)
        if part is not None:
            return part
    numbers: list[float] = []
    for row in rows:
        for col in cols:
            number = _plain_number(_cell_value(ws, row, col, filled))
            if number is not None:
                numbers.append(number)
    if numbers:
        if len(numbers) >= 2:
            return sum(numbers[:-1])
        return numbers[0]
    return _ordered_punch_hours(ws, rows, cols)


def _break_from_punches(
    ws,
    rows: list[int],
    spans: dict[int, list[int]],
    roles: dict[int, dict[str, list[int]]],
    filled: dict[tuple[int, int], object],
    sheet_break: dict,
) -> float:
    """Tổng giờ giải lao theo khung sheet và quy tắc vào/ra công chi tiết."""
    slots = windows_from_config(sheet_break)
    rate = round(sum(float(slot["gio"]) for slot in slots), 4)
    punches: dict[int, tuple[int | None, int | None]] = {}
    day_hours: dict[int, float] = {}
    for day, cols in spans.items():
        punches[day] = _day_punch_range(ws, rows, cols)
        day_hours[day] = _day_work_hours(ws, rows, cols, roles.get(day) or {}, filled)
    timed = any(slot.get("timed") for slot in slots)
    has_any_punch = any(
        arrive is not None and leave is not None and leave > arrive
        for arrive, leave in punches.values()
    )
    punch_mode = timed and has_any_punch
    day_credits: list[float] = []
    for day, cols in spans.items():
        arrive, leave = punches.get(day, (None, None))
        if arrive is not None and leave is not None and leave < arrive:
            leave += 24 * 3600
        has_punch = arrive is not None and leave is not None and leave > arrive
        hours = float(day_hours.get(day) or 0.0)
        if has_punch:
            hours = max(hours, (leave - arrive) / 3600)
        present = hours >= 0.02 or has_punch
        if not present:
            continue
        if punch_mode:
            if not has_punch:
                continue
            credit = break_day_credit(
                slots, arrive, leave, full_day=True, use_punch=True
            )
        elif not has_any_punch:
            credit = break_day_credit(
                slots, arrive, leave, full_day=True, use_punch=False
            )
        else:
            continue
        if credit > 0:
            day_credits.append(credit)
    if not day_credits:
        return 0.0
    # Có vào/ra: luôn cộng từng ngày (ngày nửa ca có thể chỉ 1 khung).
    if punch_mode:
        return round(sum(day_credits), 2)
    return round(len(day_credits) * rate, 2)


def _hours_for_person(
    ws,
    rows: list[int],
    spans: dict[int, list[int]],
    roles: dict[int, dict[str, list[int]]],
    totals: dict[str, int],
    filled: dict[tuple[int, int], object],
    sheet_break: dict | None = None,
) -> tuple[float, float, float]:
    """Ưu tiên cột tổng. Không có thì cộng cột công/tăng ca/giải lao từng ngày.

    Ngày chỉ có giờ vào/ra thì lấy khoảng ra − vào (qua đêm thì cộng 24 giờ).
    Giờ giải lao: tính từ khung giải lao của sheet + giờ vào/ra (không lấy cột giải lao file).
    """
    work = _first_hours(ws, rows, totals.get("work"), filled)
    ot = _first_hours(ws, rows, totals.get("ot"), filled)
    summed = {"work": 0.0, "ot": 0.0, "break": 0.0}
    seen = {"work": False, "ot": False, "break": False}
    plain_work = 0.0
    plain_ot = 0.0
    saw_plain = False
    punch_work = 0.0
    saw_punch = False
    for day, cols in spans.items():
        grouped = roles.get(day) or {}
        if grouped:
            for kind in ("work", "ot", "break"):
                part = _sum_cols(ws, rows, grouped.get(kind) or [], filled)
                if part is None:
                    continue
                summed[kind] += part
                seen[kind] = True
            continue
        numbers: list[float] = []
        for row in rows:
            for col in cols:
                number = _plain_number(_cell_value(ws, row, col, filled))
                if number is not None:
                    numbers.append(number)
        if numbers:
            saw_plain = True
            if len(numbers) >= 2:
                plain_ot += numbers[-1]
                plain_work += sum(numbers[:-1])
            else:
                plain_work += numbers[0]
            continue
        span = _ordered_punch_hours(ws, rows, cols)
        if span:
            punch_work += span
            saw_punch = True
    if work is None:
        work = (summed["work"] if seen["work"] else 0.0) + (plain_work if saw_plain else 0.0) + (
            punch_work if saw_punch else 0.0
        )
    if ot is None:
        ot = (summed["ot"] if seen["ot"] else 0.0) + (plain_ot if saw_plain else 0.0)
    if sheet_break is not None:
        rest = _break_from_punches(ws, rows, spans, roles, filled, sheet_break)
    else:
        rest = _first_hours(ws, rows, totals.get("break"), filled)
        if rest is None:
            rest = summed["break"] if seen["break"] else 0.0
    return round(float(work), 2), round(float(ot), 2), round(float(rest), 2)


def _people(ws, code_col: int, start_row: int) -> list[tuple[str, list[int]]]:
    blocks: list[tuple[str, list[int]]] = []
    row = start_row
    last_row = ws.max_row or start_row
    while row <= last_row:
        code = _export_code(ws.cell(row, code_col).value)
        if not code:
            row += 1
            continue
        group = [row]
        nxt = row + 1
        while nxt <= last_row and nxt <= row + 3 and not _export_code(ws.cell(nxt, code_col).value):
            group.append(nxt)
            nxt += 1
        blocks.append((code, group))
        row = group[-1] + 1
    return blocks


def _person_name(
    ws,
    rows: list[int],
    name_cols: list[int] | None,
    ho_col: int | None,
    ten_col: int | None,
    filled: dict[tuple[int, int], object],
) -> tuple[str, str]:
    if ho_col and ten_col and ho_col != ten_col:
        ho = ""
        ten = ""
        for row in rows:
            ho = ho or _text_at(ws, row, ho_col, filled)
            ten = ten or _text_at(ws, row, ten_col, filled)
            if ho and ten:
                break
        if ho or ten:
            return ho, ten
    for row in rows:
        full = _read_name(ws, row, name_cols)
        if full:
            return _split_vi_name(full)
    return "", ""


def _sheet_rows(ws, break_config: dict[str, dict] | None = None) -> list[dict]:
    day_row = _find_day_row(ws)
    if not day_row:
        return []
    code_col = _find_code_col(ws, day_row)
    if not code_col:
        return []
    spans = _day_spans(ws, day_row)
    day_cols = {col for cols in spans.values() for col in cols}
    headers = _header_cols(ws, day_row + 1)
    totals = _total_columns(ws, day_row, day_cols)
    roles = _day_roles(ws, day_row, spans)
    name_cols = _find_name_cols(ws, day_row)
    filled = _merge_values(ws)
    banner_unit = _banner_value(ws, day_row, _UNIT_HEADERS)
    banner_dept = _banner_value(ws, day_row, _DEPT_HEADERS)
    sheet_break = config_for_sheet(ws.title, break_config) if break_config is not None else None
    rows_out: list[dict] = []
    for code, rows in _people(ws, code_col, day_row + 1):
        ho, ten = _person_name(ws, rows, name_cols, headers.get("ho"), headers.get("ten"), filled)
        if _fold(f"{ho} {ten}") in _SKIP_NAMES:
            continue
        work, ot, rest = _hours_for_person(
            ws, rows, spans, roles, totals, filled, sheet_break=sheet_break
        )
        rows_out.append(
            {
                "don_vi": _text_at(ws, rows[0], headers.get("unit"), filled) or banner_unit,
                "bo_phan": _text_at(ws, rows[0], headers.get("dept"), filled) or banner_dept,
                "ho_dem": ho,
                "ten": ten,
                "ma_nv": code,
                "gio_cong": work,
                "tang_ca": ot,
                "giai_lao": rest,
            }
        )
    return rows_out


def _workbook_rows(
    content: bytes,
    filename: str,
    break_config: dict[str, dict] | None = None,
) -> list[dict]:
    book = _open_book(content, filename)
    rows: list[dict] = []
    for ws in book.worksheets:
        rows.extend(_sheet_rows(ws, break_config=break_config))
    if not rows:
        raise CheckCongFileError(
            f"{filename or 'File chi tiết'}: không thấy bảng công chi tiết (mã nhân viên và các cột giờ)."
        )
    return rows


def _build_xlsx(rows: list[dict]) -> bytes:
    from openpyxl import Workbook
    from openpyxl.styles import Alignment, Border, Font, PatternFill, Side
    from openpyxl.utils import get_column_letter

    book = Workbook()
    ws = book.active
    ws.title = "Giờ tổng"
    headers = [
        "Đơn vị",
        "Bộ phận",
        "Họ và tên đệm",
        "Tên",
        "Mã nhân viên",
        "Tổng giờ công",
        "Tổng tăng ca",
        "Tổng giờ giải lao",
    ]
    keys = ["don_vi", "bo_phan", "ho_dem", "ten", "ma_nv", "gio_cong", "tang_ca", "giai_lao"]
    header_fill = PatternFill("solid", fgColor="002C50")
    header_font = Font(name="Calibri", bold=True, color="FFFFFF")
    thin = Border(
        left=Side(style="thin", color="E7E8EA"),
        right=Side(style="thin", color="E7E8EA"),
        top=Side(style="thin", color="E7E8EA"),
        bottom=Side(style="thin", color="E7E8EA"),
    )
    for col, title in enumerate(headers, start=1):
        cell = ws.cell(1, col, title)
        cell.fill = header_fill
        cell.font = header_font
        cell.alignment = Alignment(horizontal="center", vertical="center", wrap_text=True)
        cell.border = thin
    for index, item in enumerate(rows, start=2):
        for col, key in enumerate(keys, start=1):
            value = item[key]
            cell = ws.cell(index, col, value)
            cell.border = thin
            cell.alignment = Alignment(vertical="center")
            if key in {"gio_cong", "tang_ca", "giai_lao"}:
                cell.number_format = "0.00"
                cell.alignment = Alignment(horizontal="right", vertical="center")
    widths = [22, 22, 28, 16, 16, 16, 16, 18]
    for col, width in enumerate(widths, start=1):
        ws.column_dimensions[get_column_letter(col)].width = width
    ws.row_dimensions[1].height = 30
    ws.freeze_panes = "A2"
    ws.auto_filter.ref = f"A1:{get_column_letter(len(headers))}{len(rows) + 1}"
    buffer = BytesIO()
    book.save(buffer)
    book.close()
    return buffer.getvalue()


def export_hour_totals(
    content: bytes,
    filename: str,
    break_config: dict[str, dict] | None = None,
) -> tuple[bytes, str]:
    """Đọc file công chi tiết, trả về file Excel giờ tổng và tên file tải xuống.

    Giờ giải lao tính theo khung từng sheet (break_config) và quy tắc vào/ra.
    """
    rows = _workbook_rows(content, filename, break_config=break_config)
    stem = Path(filename or "cong-chi-tiet").stem or "cong-chi-tiet"
    stem = re.sub(r'[<>:"/\\|?*]+', " ", stem).strip() or "cong-chi-tiet"
    return _build_xlsx(rows), f"{stem}-gio-tong.xlsx"
