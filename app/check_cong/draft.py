"""Bản chấm công tạm của từng người đăng nhập, gồm các ô đã sửa."""
from __future__ import annotations

import json
import re
import shutil
import threading
import time
from pathlib import Path

DRAFT_ROOT = Path(__file__).resolve().parent.parent.parent / "data" / "check_cong_drafts"
KEEP_SECONDS = 7 * 24 * 60 * 60
# Tăng khi đổi luật đối chiếu, để bản đang mở được tính lại mà không phải tải file lần nữa.
# v7: _row_shift neo theo dòng mã nhân viên (sửa lệch 1 khi bấm–highlight).
# v8: vi_tri kèm cột họ tên và mã số để tô người có lỗi công.
# v9: ô trống, và thứ 7 làm 4 giờ nhưng giờ về sau 11:45.
# v10: ô trống chỉ còn ô giờ bấm bị bỏ trống trên công chi tiết.
_RULE_VERSION = 10
# Tăng khi đổi cách dựng HTML bảng (bề rộng cột...), để bản nháp đang mở được render lại
# từ file gốc .bin mà không bắt tải file lên lại.
# v1: bề rộng cột vừa đủ nội dung (không còn cắt chữ "bị khuất").
# v2: khóa đúng xSplit/ySplit, không ghim theo ô đang cuộn tới lúc lưu file.
_RENDER_VERSION = 2
_GUARD = threading.Lock()
_LOCKS: dict[str, threading.Lock] = {}


def _lock(ma_nv: str) -> threading.Lock:
    with _GUARD:
        lock = _LOCKS.get(ma_nv)
        if lock is None:
            lock = threading.Lock()
            _LOCKS[ma_nv] = lock
        return lock


def _folder(ma_nv: str) -> Path:
    safe = re.sub(r"[^A-Z0-9._-]", "_", ma_nv.strip().upper())
    if not safe:
        raise ValueError("Thiếu mã nhân viên")
    return DRAFT_ROOT / safe


def _write_json(path: Path, payload: object) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_suffix(path.suffix + ".tmp")
    tmp.write_text(json.dumps(payload, ensure_ascii=False), encoding="utf-8")
    tmp.replace(path)


def _read_json(path: Path, fallback: object) -> object:
    if not path.exists():
        return fallback
    return json.loads(path.read_text(encoding="utf-8"))


def _fresh(path: Path) -> bool:
    if not path.exists():
        return False
    return time.time() - path.stat().st_mtime < KEEP_SECONDS


def save_preview(ma_nv: str, preview: dict, files: dict[str, bytes]) -> int:
    """Ghi bản vừa đọc, file gốc, và xóa các sửa của lần mở trước."""
    folder = _folder(ma_nv)
    with _lock(ma_nv):
        if folder.exists():
            shutil.rmtree(folder, ignore_errors=True)
        revision = int(time.time() * 1000)
        stored = dict(preview)
        stored["ban_nhap"] = revision
        stored["quy_tac"] = _RULE_VERSION
        _write_json(folder / "preview.json", stored)
        _write_json(folder / "state.json", {"ban_nhap": revision})
        for side, content in files.items():
            (folder / f"{_side_name(side)}.bin").write_bytes(content)
        return revision


def load_draft(ma_nv: str) -> dict | None:
    folder = _folder(ma_nv)
    preview_path = folder / "preview.json"
    with _lock(ma_nv):
        if not _fresh(preview_path):
            if folder.exists():
                shutil.rmtree(folder, ignore_errors=True)
            return None
        preview = _read_json(preview_path, {})
        if not isinstance(preview, dict):
            return None
        _refresh_rules(folder, preview, ma_nv=ma_nv)
        _refresh_render(folder, preview)
        if not preview.get("vi_tri"):
            positions: list[dict] = []
            for side in ("thang", "chi-tiet"):
                source = folder / f"{side}.bin"
                if source.exists():
                    positions.extend(_people_index(source.read_bytes(), side))
            if positions:
                preview["vi_tri"] = positions
                _write_json(preview_path, preview)
        state = _read_json(folder / "state.json", {})
        edits = _read_json(folder / "edits.json", [])
        if not isinstance(state, dict):
            state = {}
        if not isinstance(edits, list):
            edits = []
        preview["ban_nhap"] = state.get("ban_nhap") or preview.get("ban_nhap")
        preview["edits"] = edits
        preview["sheet_thang"] = state.get("sheet_thang")
        preview["sheet_chi_tiet"] = state.get("sheet_chi_tiet")
        if _hydrate_visible(folder, preview):
            _write_json(preview_path, preview)
        return preview


def save_changes(
    ma_nv: str,
    *,
    ban_nhap: int,
    edits: list[dict],
    sheet_thang: str | None,
    sheet_chi_tiet: str | None,
) -> bool:
    """Ghi ô đã sửa nếu vẫn đúng bản đang mở. Bản mới hơn thì bỏ qua."""
    folder = _folder(ma_nv)
    with _lock(ma_nv):
        state_path = folder / "state.json"
        state = _read_json(state_path, {})
        if not isinstance(state, dict) or state.get("ban_nhap") != ban_nhap:
            return False
        if not _fresh(folder / "preview.json"):
            return False
        current = _read_json(folder / "edits.json", [])
        if not isinstance(current, list):
            current = []
        merged = {
            (item.get("side"), item.get("sheet"), item.get("r"), item.get("c")): item
            for item in current
            if isinstance(item, dict)
        }
        for item in edits:
            merged[(item["side"], item["sheet"], item["r"], item["c"])] = item
        _write_json(folder / "edits.json", list(merged.values()))
        if sheet_thang is not None:
            state["sheet_thang"] = sheet_thang
        if sheet_chi_tiet is not None:
            state["sheet_chi_tiet"] = sheet_chi_tiet
        _write_json(state_path, state)
        (folder / "preview.json").touch()
        return True


def _recompare_preview(
    folder: Path,
    preview: dict,
    *,
    break_config: dict[str, dict] | None = None,
) -> bool:
    """Tính lại chỗ lệch từ file gốc. Trả về True nếu đã ghi lại preview."""
    thang_path = folder / "thang.bin"
    chi_path = folder / "chi-tiet.bin"
    if not thang_path.exists() or not chi_path.exists():
        return False
    from app.check_cong.service import compare_cong, sheet_html_map

    cong_thang = preview.get("cong_thang") if isinstance(preview.get("cong_thang"), dict) else {}
    cong_chi = preview.get("cong_chi_tiet") if isinstance(preview.get("cong_chi_tiet"), dict) else {}
    try:
        lech, canh_bao, vi_tri = compare_cong(
            thang_path.read_bytes(),
            chi_path.read_bytes(),
            thang_name=str(cong_thang.get("ten_file") or ""),
            chi_tiet_name=str(cong_chi.get("ten_file") or ""),
            break_config=break_config,
            thang_sheets_html=sheet_html_map(cong_thang),
            chi_tiet_sheets_html=sheet_html_map(cong_chi),
        )
    except Exception:
        return False
    preview["lech"] = lech
    preview["canh_bao"] = canh_bao
    if vi_tri:
        preview["vi_tri"] = vi_tri
    preview["quy_tac"] = _RULE_VERSION
    _write_json(folder / "preview.json", preview)
    return True


def _break_config_for_ma_nv(ma_nv: str) -> dict[str, dict]:
    """Cấu hình giờ giải lao theo đơn vị của mã NV đang mở bản nháp."""
    try:
        from sqlmodel import Session

        from app.check_cong.break_settings import break_config_map, resolve_id_depart
        from app.db import engine
        from app.models import GeneralEmployee
    except Exception:
        return {}
    code = ma_nv.strip().upper()
    if not code:
        return {}
    try:
        with Session(engine) as session:
            employee = session.get(GeneralEmployee, code)
            if not employee:
                return {}
            id_depart = resolve_id_depart(session, employee.don_vi)
            if id_depart is None:
                return {}
            return break_config_map(session, id_depart)
    except Exception:
        return {}


def _refresh_rules(folder: Path, preview: dict, *, ma_nv: str = "") -> None:
    """Tính lại chỗ lệch khi luật mới hơn bản đã lưu. Giữ file và các ô đã sửa."""
    if preview.get("quy_tac") == _RULE_VERSION:
        return
    config = _break_config_for_ma_nv(ma_nv) if ma_nv else {}
    _recompare_preview(folder, preview, break_config=config or None)


def _refresh_render(folder: Path, preview: dict) -> None:
    """Dựng lại HTML bảng từ file gốc khi cách hiển thị đổi (bề rộng cột...), để mở lại
    bản nháp là tự cập nhật, không phải tải file lên lại. Giữ nguyên ô đã sửa (edits.json
    áp riêng ở phía giao diện và khi xuất file)."""
    if preview.get("render") == _RENDER_VERSION:
        return
    for key in ("cong_thang", "cong_chi_tiet"):
        book = preview.get(key)
        if not isinstance(book, dict):
            continue
        for sheet in book.get("sheets") or []:
            if isinstance(sheet, dict):
                sheet["html"] = ""
    preview["render"] = _RENDER_VERSION
    _write_json(folder / "preview.json", preview)


def recompute_draft(
    ma_nv: str,
    *,
    break_config: dict[str, dict] | None = None,
) -> dict | None:
    """Tính lại chỗ lệch theo cài đặt giờ giải lao mới nhất."""
    folder = _folder(ma_nv)
    preview_path = folder / "preview.json"
    with _lock(ma_nv):
        if not _fresh(preview_path):
            return None
        preview = _read_json(preview_path, {})
        if not isinstance(preview, dict):
            return None
        if not _recompare_preview(folder, preview, break_config=break_config):
            return None
        state = _read_json(folder / "state.json", {})
        edits = _read_json(folder / "edits.json", [])
        if not isinstance(state, dict):
            state = {}
        if not isinstance(edits, list):
            edits = []
        preview["ban_nhap"] = state.get("ban_nhap") or preview.get("ban_nhap")
        preview["edits"] = edits
        preview["sheet_thang"] = state.get("sheet_thang")
        preview["sheet_chi_tiet"] = state.get("sheet_chi_tiet")
        if _hydrate_visible(folder, preview):
            _write_json(preview_path, preview)
        return preview


def _hydrate_visible(folder: Path, preview: dict) -> bool:
    """Điền HTML của sheet đang xem nếu bản lưu chỉ giữ tên sheet. Trả về True nếu vừa dựng."""
    from app.check_cong.service import render_named_sheet_file

    filled = False
    for side, key, chosen in (
        ("thang", "cong_thang", preview.get("sheet_thang")),
        ("chi-tiet", "cong_chi_tiet", preview.get("sheet_chi_tiet")),
    ):
        book = preview.get(key)
        if not isinstance(book, dict):
            continue
        sheets = [item for item in (book.get("sheets") or []) if isinstance(item, dict)]
        if not sheets:
            continue
        target = next((item for item in sheets if chosen and item.get("ten") == chosen), sheets[0])
        if target.get("html"):
            continue
        source = folder / f"{side}.bin"
        if not source.exists():
            continue
        try:
            target["html"] = render_named_sheet_file(
                source,
                str(book.get("ten_file") or "cong.xlsx"),
                str(target.get("ten") or ""),
            )
            filled = True
        except Exception:
            continue
    return filled


def load_sheet_html(ma_nv: str, side: str, title: str) -> str:
    """HTML một sheet trong bản đang làm, để đổi sheet không phải gửi lại cả file."""
    folder = _folder(ma_nv)
    name = _side_name(side)
    source = folder / f"{name}.bin"
    preview_path = folder / "preview.json"
    if not source.exists() or not _fresh(preview_path):
        raise FileNotFoundError(name)
    preview = _read_json(preview_path, {})
    key = "cong_thang" if side == "thang" else "cong_chi_tiet"
    book = preview.get(key) if isinstance(preview, dict) else None
    filename = str(book.get("ten_file") or "cong.xlsx") if isinstance(book, dict) else "cong.xlsx"
    from app.check_cong.service import render_named_sheet_file

    return render_named_sheet_file(source, filename, title)


def _people_index(content: bytes, side: str) -> list[dict]:
    """Vị trí từng mã nhân viên để nhảy giữa hai file."""
    from app.check_cong.service import _find_code_col, _find_day_row, _find_name_cols, _open_book, _people_blocks, _place

    workbook = _open_book(content, "cong.xlsx")
    found: list[dict] = []
    try:
        for ws in workbook.worksheets:
            day_row = _find_day_row(ws)
            code_col = _find_code_col(ws, day_row) if day_row else None
            if not day_row or not code_col:
                continue
            name_cols = _find_name_cols(ws, day_row)
            for code, rows in _people_blocks(ws, code_col, day_row + 1):
                found.append(_place(code, side, ws.title, rows, name_cols, code_col))
    finally:
        workbook.close()
    return found


def _side_name(side: str) -> str:
    if side not in {"thang", "chi-tiet"}:
        raise ValueError("Không rõ file cần tải")
    return side


def _excel_value(text: str) -> object:
    raw = str(text or "").replace("\u00a0", " ").strip()
    if not raw:
        return None
    normalized = raw.replace(",", ".")
    if re.fullmatch(r"-?\d+", normalized):
        return int(normalized)
    if re.fullmatch(r"-?\d+\.\d+", normalized):
        return float(normalized)
    return raw


def _write_cell(ws, row: int, col: int, value: object) -> None:
    for merged in ws.merged_cells.ranges:
        if merged.min_row <= row <= merged.max_row and merged.min_col <= col <= merged.max_col:
            row, col = merged.min_row, merged.min_col
            break
    ws.cell(row, col).value = value


def _apply_edits(workbook, edits: object, side: str) -> None:
    if not isinstance(edits, list):
        return
    for item in edits:
        if not isinstance(item, dict) or item.get("side") != side:
            continue
        title = str(item.get("sheet") or "")
        if title not in workbook.sheetnames:
            continue
        row = int(item.get("r") or 0) + 1
        col = int(item.get("c") or 0) + 1
        if row < 1 or col < 1:
            continue
        _write_cell(workbook[title], row, col, _excel_value(str(item.get("text") or "")))


class _CellParser:
    """Đọc ô đã đánh số data-r/data-c trong HTML Excel."""

    def __init__(self) -> None:
        from html.parser import HTMLParser

        class _Parser(HTMLParser):
            def __init__(self) -> None:
                super().__init__(convert_charrefs=True)
                self.cells: list[tuple[int, int, str]] = []
                self._open: tuple[int, int] | None = None
                self._parts: list[str] = []

            def handle_starttag(self, tag: str, attrs: list[tuple[str, str | None]]) -> None:
                if tag != "td":
                    return
                values = {key: item or "" for key, item in attrs}
                if "data-r" not in values or "data-c" not in values:
                    return
                self._open = (int(values["data-r"]), int(values["data-c"]))
                self._parts = []

            def handle_data(self, data: str) -> None:
                if self._open is not None:
                    self._parts.append(data)

            def handle_endtag(self, tag: str) -> None:
                if tag != "td" or self._open is None:
                    return
                text = "".join(self._parts).replace("\xa0", " ").strip()
                if text:
                    self.cells.append((self._open[0], self._open[1], text))
                self._open = None

        self._parser = _Parser()

    def feed(self, html: str) -> list[tuple[int, int, str]]:
        self._parser.feed(html)
        return self._parser.cells


def _sheet_title(name: str, used: set[str]) -> str:
    cleaned = re.sub(r"[\[\]:*?/\\]", " ", name).strip() or "Sheet"
    title = cleaned[:31]
    if title not in used:
        used.add(title)
        return title
    index = 2
    while True:
        suffix = f" {index}"
        candidate = f"{title[: 31 - len(suffix)]}{suffix}"
        if candidate not in used:
            used.add(candidate)
            return candidate
        index += 1


def _workbook_from_html(preview: dict, side: str, edits: object):
    """Dựng lại file khi bản tạm chưa giữ được Excel gốc."""
    from openpyxl import Workbook

    key = "cong_thang" if side == "thang" else "cong_chi_tiet"
    file = preview.get(key) or {}
    workbook = Workbook()
    sheet = workbook.active
    used: set[str] = set()
    sheets = file.get("sheets") or []
    if not sheets:
        sheet.title = "Sheet"
        return workbook
    for index, item in enumerate(sheets):
        title = _sheet_title(str(item.get("ten") or f"Sheet{index + 1}"), used)
        current = sheet if index == 0 else workbook.create_sheet(title)
        if index == 0:
            current.title = title
        for row, col, text in _CellParser().feed(str(item.get("html") or "")):
            _write_cell(current, row + 1, col + 1, _excel_value(text))
    _apply_edits(workbook, edits, side)
    return workbook


def export_file(ma_nv: str, side: str) -> tuple[bytes, str]:
    """Xuất một file Excel, đã ghi các ô người dùng sửa."""
    from io import BytesIO

    from openpyxl import load_workbook

    side = _side_name(side)
    folder = _folder(ma_nv)
    with _lock(ma_nv):
        preview_path = folder / "preview.json"
        source = folder / f"{side}.bin"
        if not _fresh(preview_path):
            raise FileNotFoundError("Chưa có file để tải")
        preview = _read_json(preview_path, {})
        edits = _read_json(folder / "edits.json", [])
        raw = source.read_bytes() if source.exists() else b""
    if not isinstance(preview, dict):
        raise FileNotFoundError("Chưa có file để tải")
    key = "cong_thang" if side == "thang" else "cong_chi_tiet"
    filename = str((preview.get(key) or {}).get("ten_file") or "cong.xlsx")
    filename = Path(filename).name or "cong.xlsx"
    if not filename.lower().endswith((".xlsx", ".xlsm")):
        # Nguồn .xls/.xlsb đã được chuyển thành .xlsx thật từ lúc tải lên — đổi đuôi thay vì nối thêm,
        # tránh tên file tải xuống bị lặp đuôi kiểu "....xls.xlsx".
        filename = f"{Path(filename).stem}.xlsx"
    if raw:
        workbook = load_workbook(BytesIO(raw), keep_vba=filename.lower().endswith(".xlsm"))
        _apply_edits(workbook, edits, side)
    else:
        workbook = _workbook_from_html(preview, side, edits)
    try:
        out = BytesIO()
        workbook.save(out)
    finally:
        workbook.close()
    return out.getvalue(), filename
