"""Đọc sổ có thai và sổ con nhỏ dưới 12 tháng, gộp theo mã nhân viên."""
from __future__ import annotations

import json
import re
from datetime import date
from pathlib import Path
from typing import Any

from app.services import remove_diacritics
from app.settings import settings


class LdntAccessError(Exception):
    def __init__(self, status_code: int, detail: str) -> None:
        self.status_code = status_code
        self.detail = detail
        super().__init__(detail)


_YEAR_RE = re.compile(r"^nam\s*[:\-]?\s*(20\d{2})$")
_LAN_RE = re.compile(r"^lan\s*(\d+)$")
_LAN_FIELD_RE = re.compile(r"^lan_(\d+)$")
# Một lần khám được nghỉ tối đa 2 ngày. Dấu + hoặc - ngăn hai ngày, năm có thể chỉ ghi ở vế sau.
_NGAY_SEP = r"[+\-]"
_NGAY_FULL_PAIR = re.compile(rf"^(\d{{1,2}})/(\d{{1,2}})/(\d{{2,4}}){_NGAY_SEP}(\d{{1,2}})/(\d{{1,2}})/(\d{{2,4}})$")
_NGAY_PARTIAL_PAIR = re.compile(rf"^(\d{{1,2}})/(\d{{1,2}}){_NGAY_SEP}(\d{{1,2}})/(\d{{1,2}})/(\d{{2,4}})$")
_NGAY_DAY_PAIR = re.compile(rf"^(\d{{1,2}}){_NGAY_SEP}(\d{{1,2}})/(\d{{1,2}})/(\d{{2,4}})$")
_NGAY_SINGLE = re.compile(r"^(\d{1,2})/(\d{1,2})/(\d{2,4})$")

_KNOWN_FIELDS = {
    "stt",
    "ho_ten",
    "ma_so",
    "nang_nhoc_doc_hai",
    "to",
    "bo_phan",
    "to_bo_phan",
    "thoi_diem_thong_bao",
    "so_tuan_thai",
    "thoi_diem_du_sinh",
    "thoi_diem_26_tuan",
    "ngay_nghi_sinh",
    "ngay_di_lam_lai",
    "ngay_sinh_con",
    "ngay_con_du_12_thang",
    "gio_ra_vao",
    "ghi_chu",
}


def _norm(value: object) -> str:
    text = str(value or "").replace("\n", " ").replace("\r", " ").strip().lower()
    text = text.replace("đ", "d")
    text = remove_diacritics(text)
    return re.sub(r"\s+", " ", text).strip()


def _slug(label: str) -> str:
    slug = re.sub(r"[^a-z0-9]+", "_", _norm(label)).strip("_")
    return slug or "cot"


def _fmt_ngay(day: int, month: int, year: int) -> str | None:
    if year < 100:
        year += 2000
    try:
        date(year, month, day)
    except ValueError:
        return None
    return f"{day:02d}/{month:02d}/{year:04d}"


def _sort_ngay(values: list[str]) -> list[str]:
    unique = list(dict.fromkeys(values))

    def _key(value: str) -> tuple[int, int, int]:
        day, month, year = value.split("/")
        return int(year), int(month), int(day)

    return sorted(unique, key=_key)


def parse_ngay_kham(text: str) -> list[str]:
    """Tách một ô lần khám thành 1 hoặc 2 ngày dd/mm/yyyy.

    Nhận các cách ghi: 14/03/2023, 02+03/04/2026, 17-18/09/2025,
    01/06+02/06/2026, 12/2-13/2/2026, 27/2/2026-28/2/2026, 25+26/5/26.
    """
    raw = str(text or "").strip().replace("–", "-").replace("—", "-").replace("−", "-")
    raw = re.sub(r"\s+", "", raw)
    if not raw:
        return []

    parsed: list[str] = []
    full_pair = _NGAY_FULL_PAIR.fullmatch(raw)
    partial_pair = _NGAY_PARTIAL_PAIR.fullmatch(raw)
    day_pair = _NGAY_DAY_PAIR.fullmatch(raw)
    single = _NGAY_SINGLE.fullmatch(raw)
    if full_pair:
        d1, m1, y1, d2, m2, y2 = (int(part) for part in full_pair.groups())
        parsed = [item for item in (_fmt_ngay(d1, m1, y1), _fmt_ngay(d2, m2, y2)) if item]
    elif partial_pair:
        d1, m1, d2, m2, year = (int(part) for part in partial_pair.groups())
        parsed = [item for item in (_fmt_ngay(d1, m1, year), _fmt_ngay(d2, m2, year)) if item]
    elif day_pair:
        d1, d2, month, year = (int(part) for part in day_pair.groups())
        parsed = [item for item in (_fmt_ngay(d1, month, year), _fmt_ngay(d2, month, year)) if item]
    elif single:
        day, month, year = (int(part) for part in single.groups())
        one = _fmt_ngay(day, month, year)
        parsed = [one] if one else []
    return _sort_ngay(parsed[:2])


def _cell(row: list[Any], index: int) -> str:
    if index >= len(row) or row[index] is None:
        return ""
    return str(row[index]).strip()


def _credentials_path() -> Path:
    raw = (settings.ldnt_credentials_path or settings.survey_credentials_path or "").strip()
    return Path(raw)


def _service_account_email(path: Path) -> str:
    try:
        payload = json.loads(path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return ""
    return str(payload.get("client_email") or "").strip()


def _authorize():
    try:
        import gspread
        from google.oauth2.service_account import Credentials
    except ImportError as exc:  # pragma: no cover
        raise LdntAccessError(
            500,
            "Thiếu thư viện gspread/google-auth. Chạy: pip install gspread google-auth",
        ) from exc

    path = _credentials_path()
    if not path.exists():
        raise LdntAccessError(500, f"Không tìm thấy credentials tại: {path}")

    scopes = ["https://www.googleapis.com/auth/spreadsheets.readonly"]
    creds = Credentials.from_service_account_file(str(path), scopes=scopes)
    return gspread.authorize(creds), path


def _open_spreadsheet(client, path: Path, sheet_id: str, ten_so: str):
    import gspread
    from gspread.exceptions import SpreadsheetNotFound

    sheet_id = (sheet_id or "").strip()
    if not sheet_id:
        raise LdntAccessError(500, f"Chưa cấu hình Google Sheet cho {ten_so}")

    try:
        spreadsheet = client.open_by_key(sheet_id)
    except PermissionError as exc:
        email = _service_account_email(path)
        who = email or "service account trong file credentials"
        raise LdntAccessError(
            403,
            f"Chưa có quyền đọc {ten_so}. Hãy chia sẻ file cho {who} với quyền Viewer.",
        ) from exc
    except SpreadsheetNotFound as exc:
        raise LdntAccessError(404, f"Không tìm thấy Google Sheet của {ten_so}") from exc
    except gspread.exceptions.APIError as exc:
        status = int(getattr(getattr(exc, "response", None), "status_code", 502) or 502)
        raise LdntAccessError(status, f"Google Sheets từ chối yêu cầu đọc {ten_so}") from exc
    return spreadsheet


def _a1_sheet(title: str) -> str:
    return "'" + title.replace("'", "''") + "'"


def _match_sheets(available: list[str], requested: list[str] | None) -> tuple[list[str], list[str]]:
    """Trả (tab khớp, tab không có trong sổ này). Không báo lỗi — caller gộp hai sổ."""
    if not requested:
        return list(available), []
    by_fold = {}
    for title in available:
        by_fold.setdefault(title.casefold(), title)
    chosen: list[str] = []
    missing: list[str] = []
    for name in requested:
        exact = next((title for title in available if title == name), None)
        match = exact or by_fold.get(name.casefold())
        if match is None:
            missing.append(name)
        elif match not in chosen:
            chosen.append(match)
    return chosen, missing


def _classify(label: str) -> str:
    """Map nhãn cột trên biểu mẫu sang field ổn định. Rỗng nếu là cột phụ."""
    name = _norm(label)
    if not name:
        return ""
    if name == "stt":
        return "stt"
    if "ho va ten" in name or name in {"ho ten", "ho va ten nld"}:
        return "ho_ten"
    if "ma so" in name or name in {"ma nv", "msn v"}:
        return "ma_so"
    if "nang nhoc" in name or "doc hai" in name:
        return "nang_nhoc_doc_hai"
    if "thong bao" in name:
        return "thoi_diem_thong_bao"
    if "26" in name and ("tuan" in name or "du sinh" in name or "du" in name):
        return "thoi_diem_26_tuan"
    if "tuan thai" in name or ("tuan tuoi" in name and "26" not in name):
        return "so_tuan_thai"
    if "du sinh" in name:
        return "thoi_diem_du_sinh"
    if "12" in name and "thang" in name:
        return "ngay_con_du_12_thang"
    if "di lam" in name:
        return "ngay_di_lam_lai"
    if "nghi sinh" in name:
        return "ngay_nghi_sinh"
    if "sinh con" in name:
        return "ngay_sinh_con"
    if "gio" in name and ("ra" in name or "vao" in name):
        return "gio_ra_vao"
    if _LAN_RE.match(name):
        return f"lan_{_LAN_RE.match(name).group(1)}"
    if "ghi chu" in name:
        return "ghi_chu"
    if "to" in name and "bo phan" in name:
        return "to_bo_phan"
    if name in {"to", "to sx"}:
        return "to"
    if name in {"bo phan", "bo phan sx"}:
        return "bo_phan"
    return ""


def _is_lan_subheader(row: list[Any]) -> bool:
    hits = [cell for cell in row if _LAN_RE.match(_norm(cell))]
    return len(hits) >= 2


def _header_index(rows: list[list[Any]]) -> int | None:
    for index, row in enumerate(rows[:25]):
        joined = " ".join(_norm(cell) for cell in row)
        if "ho va ten" in joined or re.search(r"\bho ten\b", joined):
            return index
    return None


def _unique_key(base: str, used: set[str]) -> str:
    if base not in used and base not in _KNOWN_FIELDS and not _LAN_FIELD_RE.match(base):
        return base
    # Slug trùng field đã biết thì đẩy sang cột phụ, tránh ghi đè dữ liệu chuẩn.
    if base not in used and base not in _KNOWN_FIELDS:
        return base
    suffix = 2
    while f"{base}_{suffix}" in used:
        suffix += 1
    return f"{base}_{suffix}"


def _column_plan(rows: list[list[Any]], header_index: int) -> tuple[list[tuple[int, str, str]], int]:
    """Trả (cột: index, field hoặc slug, nhãn gốc) và dòng dữ liệu đầu tiên."""
    header = rows[header_index]
    sub_index = header_index + 1
    has_sub = sub_index < len(rows) and _is_lan_subheader(rows[sub_index])
    sub = rows[sub_index] if has_sub else []
    width = max(len(header), len(sub))
    plan: list[tuple[int, str, str]] = []
    used: set[str] = set()
    for index in range(width):
        parent = _cell(header, index)
        child = _cell(sub, index) if has_sub else ""
        label = child or parent
        field = _classify(label)
        if not field and child and parent:
            field = _classify(parent)
        if not label and plan and plan[-1][1] == "to_bo_phan":
            # Header "Tổ / Bộ phận" gộp một ô nhưng giá trị nằm ở hai cột.
            prev_index, _prev_key, prev_label = plan[-1]
            plan[-1] = (prev_index, "to", prev_label)
            key = "bo_phan" if "bo_phan" not in used else _unique_key("bo_phan", used)
            used.add("to")
            used.add(key)
            plan.append((index, key, "Bộ phận"))
            continue
        if not label and not field:
            continue
        if _LAN_FIELD_RE.match(field):
            key = field if field not in used else _unique_key(_slug(label), used)
        elif field:
            key = field if field not in used else _unique_key(field, used)
        else:
            key = _unique_key(_slug(label), used)
        used.add(key)
        plan.append((index, key, label))
    data_start = header_index + (2 if has_sub else 1)
    return plan, data_start


def _year_banner(row: list[Any]) -> int | None:
    years: list[int] = []
    others: list[str] = []
    for cell in row:
        text = str(cell or "").strip()
        if not text:
            continue
        match = _YEAR_RE.match(_norm(text))
        if match:
            years.append(int(match.group(1)))
        else:
            others.append(text)
    if years and not others:
        return years[0]
    return None


def _blank_row(values: dict[str, str], visits: list[tuple[int, str]], extras: dict[str, str]) -> bool:
    return not values and not visits and not extras


def parse_sheet(
    title: str,
    rows: list[list[Any]],
    *,
    nam: int | None = None,
    nguon: str = "co_thai",
) -> dict[str, Any]:
    """Tách một tab thành các dòng lao động. Dòng 'NĂM 20xx' gắn năm cho các dòng phía dưới."""
    header_index = _header_index(rows)
    if header_index is None:
        return {"ten": title, "so_dong": 0, "canh_bao": "Không thấy hàng tiêu đề (Họ và tên)", "rows": []}

    plan, data_start = _column_plan(rows, header_index)
    parsed: list[dict[str, Any]] = []
    current_year: int | None = None
    for offset, row in enumerate(rows[data_start:], start=data_start + 1):
        banner = _year_banner(row)
        if banner is not None:
            current_year = banner
            continue
        if not any(str(cell or "").strip() for cell in row):
            continue

        values: dict[str, str] = {}
        visits: list[tuple[int, str]] = []
        extras: dict[str, str] = {}
        for index, key, _label in plan:
            text = _cell(row, index)
            visit = _LAN_FIELD_RE.match(key)
            if visit:
                if text:
                    visits.append((int(visit.group(1)), text))
                continue
            if not text:
                continue
            if key in _KNOWN_FIELDS:
                values[key] = text
            else:
                extras[key] = text

        ho_ten = values.get("ho_ten", "")
        if _norm(ho_ten) in {"ho va ten", "ho ten"}:
            continue
        if _blank_row(values, visits, extras):
            continue
        if nam is not None and current_year != nam:
            continue

        to_bo_phan = values.get("to_bo_phan", "")
        if not to_bo_phan:
            parts = [values.get("to", ""), values.get("bo_phan", "")]
            to_bo_phan = "/".join(part for part in parts if part)

        parsed.append(
            {
                "nguon": nguon,
                "sheet": title,
                "dong": offset,
                "nam": current_year,
                "stt": values.get("stt", ""),
                "ho_ten": ho_ten,
                "ma_so": _ma_key(values.get("ma_so", "")),
                "nang_nhoc_doc_hai": values.get("nang_nhoc_doc_hai", ""),
                "to": values.get("to", ""),
                "bo_phan": values.get("bo_phan", ""),
                "to_bo_phan": to_bo_phan,
                "thoi_diem_thong_bao": values.get("thoi_diem_thong_bao", ""),
                "so_tuan_thai": values.get("so_tuan_thai", ""),
                "thoi_diem_du_sinh": values.get("thoi_diem_du_sinh", ""),
                "thoi_diem_26_tuan": values.get("thoi_diem_26_tuan", ""),
                "lan_kham": [
                    {"lan": lan, "ngay": parse_ngay_kham(ngay) or [ngay], "goc": ngay}
                    for lan, ngay in visits
                ],
                "ngay_nghi_sinh": values.get("ngay_nghi_sinh", ""),
                "ngay_di_lam_lai": values.get("ngay_di_lam_lai", ""),
                "ngay_sinh_con": values.get("ngay_sinh_con", ""),
                "ngay_con_du_12_thang": values.get("ngay_con_du_12_thang", ""),
                "gio_ra_vao": values.get("gio_ra_vao", ""),
                "ghi_chu": values.get("ghi_chu", ""),
                "khac": extras,
            }
        )
    return {"ten": title, "so_dong": len(parsed), "canh_bao": None, "rows": parsed}


def _read_grids(spreadsheet, titles: list[str]) -> list[tuple[str, list[list[Any]]]]:
    if not titles:
        return []
    batch = spreadsheet.values_batch_get([_a1_sheet(title) for title in titles])
    blocks = batch.get("valueRanges") or []
    grids: list[tuple[str, list[list[Any]]]] = []
    for title, block in zip(titles, blocks, strict=False):
        grids.append((title, block.get("values") or []))
    if len(blocks) < len(titles):
        grids.extend((title, []) for title in titles[len(blocks) :])
    return grids


def _ma_key(ma_so: str) -> str:
    return re.sub(r"\s+", "", ma_so).upper()


def _person_key(row: dict[str, Any]) -> str:
    ma_so = _ma_key(str(row.get("ma_so") or ""))
    if ma_so:
        return ma_so
    name = _norm(row.get("ho_ten"))
    return f"ten:{name}" if name else f"dong:{row.get('sheet')}:{row.get('dong')}"


def _latest_text(rows: list[dict[str, Any]], field: str) -> str:
    """Ưu tiên năm mới hơn. Cùng năm thì lấy sổ con nhỏ, vì giai đoạn này đứng sau lúc có thai."""
    best = ""
    best_key = (-1, -1, -1)
    for row in rows:
        text = str(row.get(field) or "").strip()
        if not text:
            continue
        source_rank = 1 if row.get("nguon") == "con_nho" else 0
        key = (
            int(row["nam"]) if row.get("nam") else -1,
            source_rank,
            int(row.get("dong") or -1),
        )
        if key >= best_key:
            best_key = key
            best = text
    return best


def _sort_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    return sorted(rows, key=lambda row: (int(row["nam"]) if row.get("nam") else 0, int(row.get("dong") or 0)))


def group_rows(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Gộp mọi dòng của hai sổ thành một hồ sơ cho mỗi mã nhân viên."""
    grouped: dict[str, dict[str, Any]] = {}
    for row in rows:
        key = _person_key(row)
        bucket = grouped.get(key)
        if bucket is None:
            bucket = {"ma_so": _ma_key(str(row.get("ma_so") or "")), "co_thai": [], "con_nho": []}
            grouped[key] = bucket
        if row.get("nguon") == "con_nho":
            bucket["con_nho"].append(row)
        else:
            bucket["co_thai"].append(row)

    people: list[dict[str, Any]] = []
    for bucket in grouped.values():
        all_rows = bucket["co_thai"] + bucket["con_nho"]
        bucket["co_thai"] = _sort_rows(bucket["co_thai"])
        bucket["con_nho"] = _sort_rows(bucket["con_nho"])
        bucket["ho_ten"] = _latest_text(all_rows, "ho_ten")
        bucket["to_bo_phan"] = _latest_text(all_rows, "to_bo_phan")
        bucket["nang_nhoc_doc_hai"] = _latest_text(all_rows, "nang_nhoc_doc_hai")
        people.append(bucket)

    people.sort(key=lambda item: (item["ma_so"] == "", item["ma_so"], _norm(item["ho_ten"])))
    return people


def _source_rows(spreadsheet, titles: list[str], *, nam: int | None, nguon: str) -> list[dict[str, Any]]:
    rows: list[dict[str, Any]] = []
    for title, grid in _read_grids(spreadsheet, titles):
        parsed = parse_sheet(title, grid, nam=nam, nguon=nguon)
        rows.extend(parsed["rows"])
    return rows


def _sources() -> tuple[tuple[str, str, str], tuple[str, str, str]]:
    return (
        ("co_thai", "sổ lao động nữ có thai", settings.ldnt_sheet_id),
        ("con_nho", "sổ con nhỏ dưới 12 tháng tuổi", settings.ldnt_con_sheet_id),
    )


def list_sheet_names() -> dict[str, Any]:
    client, path = _authorize()
    payload: dict[str, Any] = {}
    for key, ten_so, sheet_id in _sources():
        spreadsheet = _open_spreadsheet(client, path, sheet_id, ten_so)
        payload[key] = {
            "spreadsheet_id": spreadsheet.id,
            "tieu_de": spreadsheet.title,
            "sheets": [ws.title for ws in spreadsheet.worksheets()],
        }
    return payload


def load_employees(
    sheet_names: list[str] | None = None,
    nam: int | None = None,
    ma_sos: list[str] | None = None,
) -> dict[str, Any]:
    client, path = _authorize()
    rows: list[dict[str, Any]] = []
    found_any = sheet_names is None
    missing_everywhere: dict[str, int] = {}
    for key, ten_so, sheet_id in _sources():
        spreadsheet = _open_spreadsheet(client, path, sheet_id, ten_so)
        available = [ws.title for ws in spreadsheet.worksheets()]
        chosen, missing = _match_sheets(available, sheet_names)
        if chosen:
            found_any = True
        for name in missing:
            missing_everywhere[name] = missing_everywhere.get(name, 0) + 1
        rows.extend(_source_rows(spreadsheet, chosen, nam=nam, nguon=key))

    if sheet_names and not found_any:
        have = ", ".join(missing_everywhere) if missing_everywhere else "(không có tab)"
        raise LdntAccessError(404, f"Không thấy tab đã chọn trong cả hai sổ: {have}")

    people = group_rows(rows)
    if ma_sos:
        wanted = {_ma_key(code) for code in ma_sos if _ma_key(code)}
        people = [person for person in people if person["ma_so"] in wanted]
    return {"so_nhan_vien": len(people), "nhan_vien": people}
