"""Xuất hai file chấm công sang HTML bằng Excel để giữ nguyên màu và định dạng."""
from __future__ import annotations

import json
import math
import re
import subprocess
import tempfile
import threading
import unicodedata
from datetime import date, datetime, time
from io import BytesIO
from pathlib import Path

MAX_BYTES = 25 * 1024 * 1024
# LEGACY (không còn dùng): toàn bộ pipeline xuất HTML qua Excel COM bên dưới — từ _EXCEL_PS,
# _excel_export, _sheets_from_export, _prepare_sheet_html tới các _apply_freeze/_freeze_row/
# _decode_excel_html... — đã được thay bằng _build_sheet_html() dựng HTML trực tiếp bằng
# openpyxl (nhanh hơn, không cần Excel, không giữ màu/định dạng). Giữ lại tạm, có thể xoá sau.
_EXCEL_LOCK = threading.Lock()
_EXCEL_PS = r"""
$ErrorActionPreference = 'Stop'
$payload = Get-Content -Raw -Encoding UTF8 $args[0] | ConvertFrom-Json
$jobs = @($payload.jobs)
$before = @(Get-Process excel -ErrorAction SilentlyContinue | ForEach-Object { $_.Id })
$excel = New-Object -ComObject Excel.Application
$owned = @()
for ($i = 0; $i -lt 8; $i++) {
  Start-Sleep -Milliseconds 50
  $after = @(Get-Process excel -ErrorAction SilentlyContinue | ForEach-Object { $_.Id })
  $owned = @($after | Where-Object { $before -notcontains $_ })
  if ($owned.Count -gt 0) { break }
}
$excel.DisplayAlerts = $false
$excel.AskToUpdateLinks = $false
if ($owned.Count -gt 0) {
  $excel.Visible = $false
  $excel.ScreenUpdating = $false
  try { $excel.EnableEvents = $false } catch {}
  try { $excel.Calculation = -4135 } catch {}
}
try { $excel.AutomationSecurity = 3 } catch {}
$wb = $null
try {
  foreach ($job in $jobs) {
    $wb = $excel.Workbooks.Open($job.src, 0, $true)
    if (Test-Path -LiteralPath $job.html) { Remove-Item -LiteralPath $job.html -Force }
    $wb.SaveAs($job.html, 44)
    $names = foreach ($ws in $wb.Worksheets) { $ws.Name }
    [System.IO.File]::WriteAllLines($job.names, $names, [System.Text.UTF8Encoding]::new($true))
    $wb.Close($false)
    $wb = $null
  }
} finally {
  if ($wb -ne $null) { $wb.Close($false) }
  if ($owned.Count -gt 0) { $excel.Quit() }
  [System.Runtime.InteropServices.Marshal]::ReleaseComObject($excel) | Out-Null
  [GC]::Collect()
}
"""


class CheckCongFileError(Exception):
    def __init__(self, detail: str) -> None:
        self.detail = detail
        super().__init__(detail)


def _decode_excel_html(raw: bytes) -> str:
    head = raw[:400].decode("latin1", errors="ignore")
    match = re.search(r"charset=([^\"'> ]+)", head, flags=re.I)
    encodings = []
    if match:
        encodings.append(match.group(1).strip())
    encodings.extend(["utf-8", "cp1258", "cp1252"])
    seen: set[str] = set()
    for encoding in encodings:
        key = encoding.lower()
        if key in seen:
            continue
        seen.add(key)
        try:
            return raw.decode(encoding)
        except (LookupError, UnicodeDecodeError):
            continue
    return raw.decode("utf-8", errors="replace")


def _promote_excel_fills(text: str) -> str:
    """Excel ghi màu định dạng có điều kiện vào mso-pattern, trình duyệt không đọc thuộc tính đó."""

    def _fill(match: re.Match[str]) -> str:
        color = match.group(1)
        return f"background:{color};mso-pattern:{color} none"

    return re.sub(r"mso-pattern:\s*(#[0-9A-Fa-f]{6})\s+none", _fill, text, flags=re.I)


def _attr_int(attrs: str, name: str, default: int) -> int:
    match = re.search(rf"\b{name}=(?:\"(\d+)\"|(\d+))", attrs, flags=re.I)
    if not match:
        return default
    return int(match.group(1) or match.group(2))


def _column_widths(html: str) -> list[int]:
    widths: list[int] = []
    for match in re.finditer(r"<col\b([^>]*)>", html, flags=re.I):
        attrs = match.group(1)
        span = _attr_int(attrs, "span", 1)
        width_match = re.search(r"\bwidth=(\d+)", attrs, flags=re.I)
        width = int(width_match.group(1)) if width_match else 64
        if re.search(r"display\s*:\s*none", attrs, flags=re.I):
            width = 0
        widths.extend([width] * span)
    return widths


def _row_height(attrs: str) -> int:
    match = re.search(r"\bheight=(\d+)", attrs, flags=re.I)
    if match:
        return int(match.group(1))
    match = re.search(r"height:\s*([\d.]+)pt", attrs, flags=re.I)
    if match:
        return max(1, round(float(match.group(1)) * 96 / 72))
    return 20


def _add_class(attrs: str, class_name: str) -> str:
    match = re.search(r"\bclass=(?:\"([^\"]*)\"|(\S+))", attrs, flags=re.I)
    if not match:
        return f'{attrs} class="{class_name}"'
    current = match.group(1) if match.group(1) is not None else match.group(2)
    return f'{attrs[: match.start()]}class="{class_name} {current}"{attrs[match.end() :]}'


def _add_style(attrs: str, extra: str) -> str:
    match = re.search(r"\bstyle=(?:\"([^\"]*)\"|'([^']*)')", attrs, flags=re.I)
    if not match:
        return f'{attrs} style="{extra}"'
    current = match.group(1) if match.group(1) is not None else match.group(2)
    quote = '"' if match.group(1) is not None else "'"
    joined = current.rstrip(";") + ";" + extra
    return f"{attrs[: match.start()]}style={quote}{joined}{quote}{attrs[match.end() :]}"


def _apply_freeze(html: str, cols: int, rows: int) -> str:
    """Giữ cột và dòng cố định của Excel khi cuộn, đồng thời đánh số ô để sửa."""
    widths = _column_widths(html)
    left_at: list[int] = []
    running = 0
    for width in widths:
        left_at.append(running)
        running += width
    if cols > 0 and len(left_at) < cols:
        cols = 0

    td_re = re.compile(r"<t([dh])\b([^>]*)>", flags=re.I)
    tr_re = re.compile(r"<tr\b([^>]*)>(.*?)</tr>", flags=re.I | re.S)
    span_left: dict[int, int] = {}
    row_index = 0
    top_running = 0
    pieces: list[str] = []
    cursor = 0

    for match in tr_re.finditer(html):
        pieces.append(html[cursor:match.start()])
        attrs = match.group(1)
        body = match.group(2)
        top = top_running if row_index < rows else None
        if row_index < rows:
            top_running += _row_height(attrs)
        frozen = _freeze_row(body, td_re, cols, left_at, top, span_left, row_index)
        row_index += 1
        pieces.append("<tr" + attrs + ">" + frozen + "</tr>")
        cursor = match.end()
    pieces.append(html[cursor:])
    css = (
        "<style>"
        "table{border-collapse:separate !important;border-spacing:0 !important}"
        ".cong-freeze{position:sticky;z-index:2}"
        ".cong-freeze-row{position:sticky;z-index:3}"
        ".cong-freeze.cong-freeze-row{z-index:4}"
        ".cong-freeze-edge{box-shadow:1px 0 0 #8d8d8d}"
        "td{cursor:cell}"
        "td.cong-selected{outline:4px solid #1a73e8;outline-offset:-2px}"
        "td.cong-editing{cursor:text;outline:2px solid #1a73e8;outline-offset:-2px}"
        "</style>"
    )
    return "".join(pieces).replace("</head>", css + "</head>", 1)


def _freeze_row(
    body: str,
    td_re: re.Pattern[str],
    cols: int,
    left_at: list[int],
    top: int | None,
    span_left: dict[int, int],
    row: int,
) -> str:
    new_span: dict[int, int] = {}
    col = 0
    out: list[str] = []
    last = 0

    def skip_spans() -> None:
        nonlocal col
        while col in span_left:
            remain = span_left[col] - 1
            if remain > 0:
                new_span[col] = remain
            col += 1

    for match in td_re.finditer(body):
        out.append(body[last:match.start()])
        tag = match.group(1)
        attrs = match.group(2)
        colspan = _attr_int(attrs, "colspan", 1)
        rowspan = _attr_int(attrs, "rowspan", 1)
        skip_spans()
        classes: list[str] = []
        style: list[str] = []
        in_cols = cols > 0 and col < cols and col + colspan <= cols and col < len(left_at)
        if in_cols:
            classes.append("cong-freeze")
            style.append(f"left:{left_at[col]}px")
            if col + colspan == cols:
                classes.append("cong-freeze-edge")
        if top is not None:
            classes.append("cong-freeze-row")
            style.append(f"top:{top}px")
        if classes:
            attrs = _add_style(_add_class(attrs, " ".join(classes)), ";".join(style))
        attrs = f'{attrs} data-r="{row}" data-c="{col}"'
        out.append(f"<t{tag}{attrs}>")
        for index in range(col, col + colspan):
            if rowspan > 1:
                new_span[index] = rowspan - 1
        col += colspan
        last = match.end()
    out.append(body[last:])
    max_col = max(span_left, default=-1)
    for index in range(col, max_col + 1):
        if index in span_left and span_left[index] - 1 > 0:
            new_span[index] = span_left[index] - 1
    span_left.clear()
    span_left.update(new_span)
    return "".join(out)


def _prepare_sheet_html(path: Path, css: str, freeze_cols: int = 0, freeze_rows: int = 0) -> str:
    text = _decode_excel_html(path.read_bytes())
    text = re.sub(r"<script\b[^>]*>.*?</script>", "", text, flags=re.I | re.S)
    safe_css = _promote_excel_fills(css.replace("</style>", ""))
    text = _promote_excel_fills(text)
    style = f"<style>body{{margin:0;background:#fff}}{safe_css}</style>"
    text, count = re.subn(r"<link[^>]*stylesheet[^>]*>", style, text, count=1, flags=re.I)
    if not count:
        text = text.replace("</head>", style + "</head>", 1)
    text = re.sub(r"charset=[^\"'> ]+", "charset=utf-8", text, count=1, flags=re.I)
    # Excel dùng tên màu windowtext. Trình duyệt bỏ qua, nên lưới ô biến mất.
    text = re.sub(r"windowtext", "black", text, flags=re.I)
    # Nét dotted của Excel khi vẽ ra trình duyệt thành hàng chấm, không còn là lưới mảnh.
    text = re.sub(r"\bdotted\b", "solid", text, flags=re.I)
    # Màu nền gắn trên <tr> (cả dòng vàng) không phải màu từng ô. Ô không có màu riêng để trắng.
    text = text.replace(
        "</head>",
        "<style>td,th{background-color:#fff}</style></head>",
        1,
    )
    return _inject_editor(_apply_freeze(text, freeze_cols, freeze_rows))


_EDITOR_SCRIPT = r"""
<script>
(function () {
  var selected = null;
  var editing = false;
  var original = "";
  var undoStack = [];

  function visible(td) {
    return !!(td && td.getClientRects().length);
  }

  function find(row, col) {
    var list = document.querySelectorAll("td[data-r]");
    for (var i = 0; i < list.length; i++) {
      var td = list[i];
      var r = Number(td.getAttribute("data-r"));
      var c = Number(td.getAttribute("data-c"));
      var rs = Number(td.getAttribute("rowspan") || 1);
      var cs = Number(td.getAttribute("colspan") || 1);
      if (row >= r && row < r + rs && col >= c && col < c + cs) return td;
    }
    return null;
  }

  function neighbor(dr, dc) {
    if (!selected) return null;
    var row = Number(selected.getAttribute("data-r"));
    var col = Number(selected.getAttribute("data-c"));
    for (var step = 0; step < 80; step++) {
      row += dr;
      col += dc;
      if (row < 0 || col < 0) return null;
      var td = find(row, col);
      if (!td) return null;
      if (visible(td) && td !== selected) return td;
    }
    return null;
  }

  function caretEnd(td) {
    var range = document.createRange();
    range.selectNodeContents(td);
    range.collapse(false);
    var sel = window.getSelection();
    sel.removeAllRanges();
    sel.addRange(range);
  }

  function cellPlain(td) {
    return (td.textContent || "").replace(/\u00a0/g, " ").replace(/^\s+|\s+$/g, "");
  }

  function report(td) {
    if (!td || !td.hasAttribute("data-r") || !window.parent) return;
    try {
      window.parent.postMessage({
        type: "cong-edit",
        r: Number(td.getAttribute("data-r")),
        c: Number(td.getAttribute("data-c")),
        text: td.textContent || ""
      }, "*");
    } catch (err) {}
  }

  function pushUndo(changes) {
    if (!changes.length) return;
    undoStack.push(changes);
    if (undoStack.length > 100) undoStack.shift();
  }

  function undo() {
    var batch = undoStack.pop();
    if (!batch || !batch.length) return;
    for (var i = 0; i < batch.length; i++) {
      batch[i].td.textContent = batch[i].text;
      report(batch[i].td);
    }
    select(batch[0].td);
  }

  function pasteGrid(text) {
    if (!selected || text == null) return;
    var norm = String(text).replace(/\r\n/g, "\n").replace(/\r/g, "\n");
    if (norm.slice(-1) === "\n") norm = norm.slice(0, -1);
    if (!norm) return;
    var lines = norm.split("\n");
    var startR = Number(selected.getAttribute("data-r"));
    var startC = Number(selected.getAttribute("data-c"));
    var changes = [];
    var seen = [];
    for (var r = 0; r < lines.length; r++) {
      var cols = lines[r].split("\t");
      for (var c = 0; c < cols.length; c++) {
        var td = find(startR + r, startC + c);
        if (!td || !visible(td) || seen.indexOf(td) >= 0) continue;
        seen.push(td);
        if (td.textContent === cols[c]) continue;
        changes.push({td: td, text: td.textContent});
        td.textContent = cols[c];
        report(td);
      }
    }
    pushUndo(changes);
  }

  function finish(save) {
    if (!editing || !selected) return;
    var td = selected;
    if (!save) td.textContent = original;
    else if (td.textContent !== original) pushUndo([{td: td, text: original}]);
    td.removeAttribute("contenteditable");
    td.classList.remove("cong-editing");
    editing = false;
    report(td);
  }

  function select(td) {
    if (!td || td === selected) return;
    finish(true);
    if (selected) selected.classList.remove("cong-selected");
    selected = td;
    td.classList.add("cong-selected");
  }

  function startEdit(replaceText) {
    if (!selected) return;
    if (!editing) {
      original = selected.textContent;
      selected.setAttribute("contenteditable", "true");
      selected.classList.add("cong-editing");
      editing = true;
    }
    selected.focus();
    if (replaceText !== null) selected.textContent = replaceText;
    caretEnd(selected);
    if (replaceText !== null) report(selected);
  }

  document.addEventListener("mousedown", function (event) {
    var td = event.target.closest ? event.target.closest("td") : null;
    if (!td || !td.hasAttribute("data-r")) return;
    if (td === selected && editing) return;
    select(td);
  });

  document.addEventListener("dblclick", function (event) {
    var td = event.target.closest ? event.target.closest("td") : null;
    if (!td || !td.hasAttribute("data-r")) return;
    select(td);
    startEdit(null);
  });

  document.addEventListener("input", function (event) {
    var td = event.target && event.target.closest ? event.target.closest("td") : null;
    if (td) report(td);
  });

  document.addEventListener("copy", function (event) {
    if (!selected || editing || !event.clipboardData) return;
    event.preventDefault();
    event.clipboardData.setData("text/plain", cellPlain(selected));
  });

  document.addEventListener("paste", function (event) {
    if (!selected || editing) return;
    var data = event.clipboardData || window.clipboardData;
    if (!data) return;
    event.preventDefault();
    pasteGrid(data.getData("text/plain") || "");
  });

  document.addEventListener("keydown", function (event) {
    if (!selected) return;
    if (event.isComposing || event.key === "Process" || event.keyCode === 229) return;
    if ((event.ctrlKey || event.metaKey) && !event.altKey && String(event.key).toLowerCase() === "z" && !event.shiftKey) {
      if (editing) return;
      event.preventDefault();
      undo();
      return;
    }
    if (editing) {
      if (event.key === "Enter" && !event.shiftKey) {
        event.preventDefault();
        var down = neighbor(1, 0);
        finish(true);
        if (down) select(down);
      } else if (event.key === "Tab") {
        event.preventDefault();
        var side = neighbor(0, event.shiftKey ? -1 : 1);
        finish(true);
        if (side) select(side);
      } else if (event.key === "Escape") {
        event.preventDefault();
        finish(false);
      }
      return;
    }
    if (event.key === "Enter" || event.key === "F2") {
      event.preventDefault();
      startEdit(null);
      return;
    }
    if (event.key === "ArrowDown") { event.preventDefault(); var n = neighbor(1, 0); if (n) select(n); return; }
    if (event.key === "ArrowUp") { event.preventDefault(); var n = neighbor(-1, 0); if (n) select(n); return; }
    if (event.key === "ArrowRight") { event.preventDefault(); var n = neighbor(0, 1); if (n) select(n); return; }
    if (event.key === "ArrowLeft") { event.preventDefault(); var n = neighbor(0, -1); if (n) select(n); return; }
    if (event.key === "Delete" || event.key === "Backspace") {
      event.preventDefault();
      if (selected.textContent) pushUndo([{td: selected, text: selected.textContent}]);
      selected.textContent = "";
      report(selected);
      return;
    }
    if (event.key.length === 1 && !event.ctrlKey && !event.metaKey && !event.altKey) {
      event.preventDefault();
      startEdit(event.key);
    }
  });
})();
</script>
"""


def _inject_editor(html: str) -> str:
    def _repl(_match: re.Match[str]) -> str:
        return _EDITOR_SCRIPT + "</body>"

    if "</body>" in html.lower():
        return re.sub(r"</body>", _repl, html, count=1, flags=re.I)
    return html + _EDITOR_SCRIPT


def _excel_export(jobs: list[dict[str, str]]) -> None:
    """Một tiến trình Excel xuất hết các file, khỏi mở lại Excel cho từng file."""
    if not jobs:
        return
    with tempfile.TemporaryDirectory(prefix="check-cong-ps-") as tmp:
        job = Path(tmp) / "job.json"
        script = Path(tmp) / "export.ps1"
        job.write_text(json.dumps({"jobs": jobs}, ensure_ascii=False), encoding="utf-8")
        script.write_text(_EXCEL_PS, encoding="utf-8-sig")
        completed = subprocess.run(
            ["powershell", "-NoProfile", "-ExecutionPolicy", "Bypass", "-File", str(script), str(job)],
            capture_output=True,
            timeout=180,
            check=False,
        )
    missing = [item["html"] for item in jobs if not Path(item["html"]).exists()]
    if completed.returncode != 0 or missing:
        detail = (completed.stderr or completed.stdout or b"").decode("utf-8", errors="replace").strip()
        detail = detail.splitlines()[-1] if detail else "Excel không xuất được file"
        raise CheckCongFileError(f"Không giữ được định dạng Excel. {detail}")


def _freeze_by_sheet(content: bytes) -> dict[str, tuple[int, int]]:
    """Đọc ô khóa từ XML trong file, không mở cả workbook."""
    import zipfile
    from xml.etree import ElementTree as ET

    main = "http://schemas.openxmlformats.org/spreadsheetml/2006/main"
    rel_id = "{http://schemas.openxmlformats.org/officeDocument/2006/relationships}id"
    try:
        zf = zipfile.ZipFile(BytesIO(content))
    except zipfile.BadZipFile as exc:
        raise CheckCongFileError("File Excel bị hỏng, không đọc được.") from exc
    found: dict[str, tuple[int, int]] = {}
    try:
        workbook = ET.fromstring(zf.read("xl/workbook.xml"))
        rels = ET.fromstring(zf.read("xl/_rels/workbook.xml.rels"))
        targets = {
            rel.attrib.get("Id", ""): rel.attrib.get("Target", "")
            for rel in rels
            if rel.attrib.get("Id")
        }
        for sheet in workbook.findall(f"{{{main}}}sheets/{{{main}}}sheet"):
            name = sheet.attrib.get("name") or ""
            target = targets.get(sheet.attrib.get(rel_id, ""), "")
            target = target.lstrip("/")
            if target and not target.startswith("xl/"):
                target = "xl/" + target
            cols = rows = 0
            if target:
                try:
                    root = ET.fromstring(zf.read(target))
                except KeyError:
                    root = None
                pane = None if root is None else root.find(
                    f".//{{{main}}}sheetViews/{{{main}}}sheetView/{{{main}}}pane"
                )
                if pane is not None and (pane.attrib.get("state") or "") == "frozen":
                    cols = int(float(pane.attrib.get("xSplit") or 0))
                    rows = int(float(pane.attrib.get("ySplit") or 0))
            found[name] = (cols, rows)
    finally:
        zf.close()
    return found


def _sheets_from_export(folder: Path, names_path: Path, freezes: dict[str, tuple[int, int]]) -> list[dict]:
    files_dir = folder / "book_files"
    css_path = files_dir / "stylesheet.css"
    css = _decode_excel_html(css_path.read_bytes()) if css_path.exists() else ""
    sheet_paths = sorted(files_dir.glob("sheet*.htm"))
    names: list[str] = []
    if names_path.exists():
        names = [line.strip() for line in names_path.read_text(encoding="utf-8-sig").splitlines() if line.strip()]
    sheets = []
    for index, path in enumerate(sheet_paths):
        title = names[index] if index < len(names) else path.stem
        freeze_cols, freeze_rows = freezes.get(title, (0, 0))
        sheets.append({"ten": title, "html": _prepare_sheet_html(path, css, freeze_cols, freeze_rows)})
    return sheets


_OLE_MAGIC = b"\xd0\xcf\x11\xe0\xa1\xb1\x1a\xe1"


def _convert_xls(content: bytes, filename: str) -> bytes:
    try:
        from xls2xlsx import XLS2XLSX

        workbook = XLS2XLSX(content).to_xlsx()
        if workbook is None:
            raise ValueError("file .xls bị hỏng")
        buffer = BytesIO()
        workbook.save(buffer)
        return buffer.getvalue()
    except CheckCongFileError:
        raise
    except Exception as exc:
        raise CheckCongFileError(f"{filename}: không đọc được file .xls ({exc})") from exc


def _xlsb_cell_value(value):
    """pyxlsb trả ngày/giờ dạng số serial Excel — đổi sang datetime/time khi hợp lệ."""
    from pyxlsb import convert_date

    if isinstance(value, bool) or value is None:
        return value
    if isinstance(value, (int, float)):
        # Ngày Excel thường > 20000 (~1954); phần thập phân là giờ trong ngày.
        if value >= 20000:
            try:
                return convert_date(value)
            except Exception:
                return value
        if 0 < value < 1:
            try:
                dt = convert_date(value)
                return dt.time() if isinstance(dt, datetime) else value
            except Exception:
                return value
    return value


def _convert_xlsb(content: bytes, filename: str) -> bytes:
    """Đọc .xlsb (openpyxl không hỗ trợ) rồi ghi lại thành .xlsx, giữ vị trí ô."""
    try:
        from openpyxl import Workbook
        from pyxlsb import open_workbook

        out = Workbook()
        default = out.active
        first = True
        with open_workbook(BytesIO(content)) as book:
            if not book.sheets:
                raise ValueError("file .xlsb không có sheet")
            for sheet_name in book.sheets:
                title = (sheet_name or "Sheet")[:31] or "Sheet"
                if first:
                    ws = default
                    ws.title = title
                    first = False
                else:
                    ws = out.create_sheet(title=title)
                with book.get_sheet(sheet_name) as sheet:
                    for row in sheet.rows():
                        for cell in row:
                            if cell.v is None:
                                continue
                            # pyxlsb dùng chỉ số 0-based
                            ws.cell(
                                row=cell.r + 1,
                                column=cell.c + 1,
                                value=_xlsb_cell_value(cell.v),
                            )
        buffer = BytesIO()
        out.save(buffer)
        out.close()
        return buffer.getvalue()
    except CheckCongFileError:
        raise
    except Exception as exc:
        raise CheckCongFileError(f"{filename}: không đọc được file .xlsb ({exc})") from exc


def ensure_xlsx_bytes(content: bytes, filename: str) -> bytes:
    """Chuẩn hoá byte đầu file thành .xlsx. Nhận .xls/.xlsb (và .xls đặt nhầm đuôi .xlsx),
    và báo rõ khi người dùng tải nhầm trang HTML/XML.
    """
    name = (filename or "workbook.xlsx").strip() or "workbook.xlsx"
    lower = name.lower()
    if not content:
        raise CheckCongFileError(f"{name}: file trống")
    # .xlsb cũng là ZIP (magic PK) nhưng openpyxl không đọc được — phải chuyển trước.
    if lower.endswith(".xlsb"):
        return _convert_xlsb(content, name)
    if content[:2] == b"PK":
        return content
    if content[:8] == _OLE_MAGIC:
        return _convert_xls(content, name)
    head = content[:400].lstrip().lower()
    if head.startswith((b"<html", b"<!doctype", b"<?xml", b"<workbook")):
        raise CheckCongFileError(
            f"{name}: đây không phải file Excel. Hãy mở trong Excel, chọn Lưu thành .xlsx rồi tải lên lại."
        )
    if lower.endswith(".xls") and not lower.endswith((".xlsx", ".xlsm")):
        return _convert_xls(content, name)
    raise CheckCongFileError(f"{name}: không nhận ra định dạng Excel (.xlsx, .xlsm, .xls hoặc .xlsb)")


def _checked_upload(content: bytes, filename: str) -> tuple[str, str]:
    name = (filename or "workbook.xlsx").strip() or "workbook.xlsx"
    lower = name.lower()
    if not lower.endswith((".xlsx", ".xlsm", ".xls", ".xlsb")):
        raise CheckCongFileError(f"{name}: chỉ nhận file .xlsx, .xlsm, .xls hoặc .xlsb")
    if len(content) > MAX_BYTES:
        raise CheckCongFileError(f"{name}: file lớn hơn 25 MB")
    if not content:
        raise CheckCongFileError(f"{name}: file trống")
    suffix = ".xlsm" if lower.endswith(".xlsm") else ".xlsx"
    return name, suffix


# Bảng hiển thị nhẹ: chỉ giữ cố định dòng/cột (freeze), không giữ màu/đường kẻ Excel.
# Gridline dùng box-shadow inset (KHÔNG dùng border) để bề rộng ô khớp đúng colgroup,
# nhờ đó offset sticky của cột/dòng cố định không bị trôi -> không hở khe khi cuộn.
_SHEET_CSS = (
    "body{margin:0;background:#fff;color:#1A1C1D;font:13px/1.35 Inter,Arial,sans-serif}"
    "table{border-collapse:separate;border-spacing:0;table-layout:fixed}"
    "td{box-sizing:border-box;padding:2px 6px;overflow:hidden;white-space:nowrap;"
    "text-overflow:ellipsis;background:#fff;cursor:cell;vertical-align:middle;"
    "box-shadow:inset -1px -1px 0 #eef0f2}"
    # Trám 1px trắng sang phải/xuống dưới để bịt khe sub-pixel giữa các ô cố định.
    ".cong-freeze{position:sticky;z-index:2;background:#fff;"
    "box-shadow:inset -1px -1px 0 #eef0f2,1px 0 0 0 #fff}"
    ".cong-freeze-row{position:sticky;z-index:3;background:#fff;"
    "box-shadow:inset -1px -1px 0 #eef0f2,0 1px 0 0 #fff}"
    ".cong-freeze.cong-freeze-row{z-index:4;"
    "box-shadow:inset -1px -1px 0 #eef0f2,1px 0 0 0 #fff,0 1px 0 0 #fff,1px 1px 0 0 #fff}"
    ".cong-freeze-edge{box-shadow:inset -1px -1px 0 #eef0f2,2px 0 4px -1px rgba(0,0,0,.12)}"
    ".cong-freeze-row-edge{box-shadow:inset -1px -1px 0 #eef0f2,0 2px 4px -1px rgba(0,0,0,.12)}"
    ".cong-freeze-edge.cong-freeze-row-edge{box-shadow:inset -1px -1px 0 #eef0f2,"
    "2px 0 4px -1px rgba(0,0,0,.12),0 2px 4px -1px rgba(0,0,0,.12)}"
    "td.cong-selected{outline:4px solid #1a73e8;outline-offset:-2px}"
    "td.cong-editing{cursor:text;outline:2px solid #1a73e8;outline-offset:-2px}"
)


def _esc_html(text: str) -> str:
    return text.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")


def _num_text(value: float) -> str:
    """Số giờ dạng chuỗi gọn, giữ đủ chữ số thập phân (khớp đối chiếu phía JS)."""
    if isinstance(value, bool) or not isinstance(value, (int, float)) or not math.isfinite(value):
        return ""
    if float(value) == int(value):
        return str(int(value))
    return f"{float(value):.10f}".rstrip("0").rstrip(".")


def _cell_display(value: object) -> str:
    if value is None:
        return ""
    if isinstance(value, bool):
        return "1" if value else ""
    if isinstance(value, datetime):
        if value.hour or value.minute or value.second:
            return f"{value.hour}:{value.minute:02d}"
        return value.strftime("%d/%m/%Y")
    if isinstance(value, date):
        return value.strftime("%d/%m/%Y")
    if isinstance(value, time):
        return f"{value.hour}:{value.minute:02d}"
    if isinstance(value, (int, float)):
        return _num_text(float(value))
    return str(value)


def _col_width_px(ws, col: int) -> int:
    from openpyxl.utils import get_column_letter

    dim = ws.column_dimensions.get(get_column_letter(col))
    if dim is not None and dim.hidden:
        return 0
    width = dim.width if (dim is not None and dim.width is not None) else None
    if width is None:
        default = getattr(ws.sheet_format, "defaultColWidth", None)
        width = float(default) if default else 8.43
    return max(5, int(round(width * 7)) + 5)


def _row_height_px(ws, row: int) -> int:
    dim = ws.row_dimensions.get(row)
    if dim is not None and dim.hidden:
        return 0
    height = dim.height if (dim is not None and dim.height is not None) else None
    if height is None:
        default = getattr(ws.sheet_format, "defaultRowHeight", None)
        height = float(default) if default else 15.0
    return max(1, int(round(height * 96 / 72)))


# Cắt đuôi bảng khi Excel lưu một ô lệch rất xa (định dạng cả cột) — nếu không, lần đọc
# sẽ tạo hàng triệu ô trống rồi hết bộ nhớ hoặc báo lỗi.
_ROW_GAP = 200
_COL_GAP = 80
_ROW_CAP = 8000
_COL_CAP = 300
_BOOK_GUARD = threading.Lock()
_BOOK_CACHE: dict[tuple[str, int, int], object] = {}


class _CellValue:
    __slots__ = ("value",)

    def __init__(self, value: object) -> None:
        self.value = value


_EMPTY_CELL = _CellValue(None)


class _MergeRanges:
    __slots__ = ("ranges",)

    def __init__(self, ranges: list[str]) -> None:
        self.ranges = ranges


class _SheetView:
    """Lưới giá trị đã cắt ô trống thừa. `cell()` chỉ tra cứu, không tạo ô mới."""

    __slots__ = (
        "title",
        "max_row",
        "max_column",
        "merged_cells",
        "_values",
        "freeze_cols",
        "freeze_rows",
        "col_widths",
        "row_heights",
    )

    def __init__(
        self,
        title: str,
        max_row: int,
        max_column: int,
        merges: list[str],
        values: dict[tuple[int, int], _CellValue],
        freeze_cols: int,
        freeze_rows: int,
        col_widths: list[int],
        row_heights: list[int],
    ) -> None:
        self.title = title
        self.max_row = max_row
        self.max_column = max_column
        self.merged_cells = _MergeRanges(merges)
        self._values = values
        self.freeze_cols = freeze_cols
        self.freeze_rows = freeze_rows
        self.col_widths = col_widths
        self.row_heights = row_heights

    def cell(self, row: int, column: int) -> _CellValue:
        return self._values.get((row, column), _EMPTY_CELL)


class _Book:
    __slots__ = ("worksheets",)

    def __init__(self, sheets: list[_SheetView]) -> None:
        self.worksheets = sheets

    def close(self) -> None:
        return None


def _dense_end(indexes: set[int], gap: int, cap: int) -> int:
    ordered = sorted(index for index in indexes if 1 <= index <= cap)
    if not ordered:
        return 1
    end = ordered[0]
    for item in ordered[1:]:
        if item - end > gap:
            break
        end = item
    return end


def _excel_read_error(filename: str, exc: Exception) -> str:
    text = " ".join(str(exc).split())
    lower = text.lower()
    label = (filename or "File").strip() or "File"
    if "encrypt" in lower or "password" in lower:
        return f"{label}: file đang đặt mật khẩu, hãy bỏ mật khẩu rồi tải lên lại"
    if len(text) > 160:
        text = text[:160] + "…"
    if not text:
        text = exc.__class__.__name__
    return f"{label}: không đọc được file Excel ({text})"


def _freeze_counts(ws) -> tuple[int, int]:
    """Số cột/dòng Excel khóa thật (xSplit/ySplit).

    `freeze_panes` của openpyxl trả về ô góc đang nhìn thấy lúc lưu file. File được lưu
    khi đang cuộn tới ngày 8, dòng 40 thì ô đó nằm sâu trong bảng — nếu lấy làm mốc khóa
    thì cả cột ngày và các dòng nhân viên cũng bị ghim.
    """
    view = getattr(ws, "sheet_view", None)
    pane = getattr(view, "pane", None) if view is not None else None
    if pane is None or pane.state not in ("frozen", "frozenSplit"):
        return 0, 0
    return max(int(pane.xSplit or 0), 0), max(int(pane.ySplit or 0), 0)


def _clip_sheet(
    rows_with: set[int],
    cols_with: set[int],
    merge_bounds: list[tuple[int, int, int, int, str]],
) -> tuple[int, int, list[str]]:
    max_row = _dense_end(rows_with, _ROW_GAP, _ROW_CAP)
    max_col = _dense_end(cols_with, _COL_GAP, _COL_CAP)
    kept: list[str] = []
    row_cap = min(_ROW_CAP, max_row + _ROW_GAP)
    col_cap = min(_COL_CAP, max_col + _COL_GAP)
    for min_col, min_row, max_c, max_r, label in merge_bounds:
        if min_row > max_row or min_col > max_col or min_row < 1 or min_col < 1:
            continue
        if max_r > row_cap or max_c > col_cap:
            continue
        kept.append(label)
        if max_r > max_row:
            max_row = max_r
        if max_c > max_col:
            max_col = max_c
    return max_row, max_col, kept


def _sheet_view(ws) -> _SheetView:
    from openpyxl.utils import range_boundaries

    raw: dict[tuple[int, int], _CellValue] = {}
    rows_with: set[int] = set()
    cols_with: set[int] = set()
    for (row, col), cell in ws._cells.items():
        value = cell.value
        if value is None or value == "":
            continue
        if not isinstance(row, int) or not isinstance(col, int):
            continue
        raw[(row, col)] = _CellValue(value)
        rows_with.add(row)
        cols_with.add(col)
    merges: list[tuple[int, int, int, int, str]] = []
    for merged in ws.merged_cells.ranges:
        label = str(merged)
        try:
            min_col, min_row, max_c, max_r = range_boundaries(label)
        except (TypeError, ValueError):
            continue
        merges.append((min_col, min_row, max_c, max_r, label))
    max_row, max_col, kept = _clip_sheet(rows_with, cols_with, merges)
    values = {key: item for key, item in raw.items() if key[0] <= max_row and key[1] <= max_col}
    freeze_cols, freeze_rows = _freeze_counts(ws)
    widths = [_col_width_px(ws, col) for col in range(1, max_col + 1)]
    heights = [_row_height_px(ws, row) for row in range(1, max_row + 1)]
    return _SheetView(
        ws.title,
        max_row,
        max_col,
        kept,
        values,
        min(freeze_cols, max_col),
        min(freeze_rows, max_row),
        widths,
        heights,
    )


def _sheet_view_readonly(ws) -> _SheetView:
    """Đọc lần hai khi mở bình thường thất bại. Không có ô gộp, nhưng vẫn ra được bảng."""
    raw: dict[tuple[int, int], _CellValue] = {}
    rows_with: set[int] = set()
    cols_with: set[int] = set()
    empty_run = 0
    seen = False
    for row in ws.iter_rows(min_row=1, max_row=_ROW_CAP, min_col=1, max_col=_COL_CAP, values_only=False):
        hit = False
        for cell in row:
            value = getattr(cell, "value", None)
            if value is None or value == "":
                continue
            row_idx = getattr(cell, "row", None)
            col_idx = getattr(cell, "column", None)
            if not isinstance(row_idx, int) or not isinstance(col_idx, int):
                continue
            raw[(row_idx, col_idx)] = _CellValue(value)
            rows_with.add(row_idx)
            cols_with.add(col_idx)
            hit = True
        if hit:
            seen = True
            empty_run = 0
        elif seen:
            empty_run += 1
            if empty_run > _ROW_GAP:
                break
    max_row, max_col, _kept = _clip_sheet(rows_with, cols_with, [])
    values = {key: item for key, item in raw.items() if key[0] <= max_row and key[1] <= max_col}
    return _SheetView(ws.title, max_row, max_col, [], values, 0, 0, [72] * max_col, [20] * max_row)


def _open_book_full(content: bytes) -> _Book:
    from openpyxl import load_workbook

    workbook = load_workbook(BytesIO(content), data_only=True, keep_links=False)
    try:
        return _Book([_sheet_view(ws) for ws in workbook.worksheets])
    finally:
        workbook.close()


def _open_book_readonly(content: bytes) -> _Book:
    from openpyxl import load_workbook

    workbook = load_workbook(BytesIO(content), read_only=True, data_only=True, keep_links=False)
    sheets: list[_SheetView] = []
    try:
        for ws in workbook.worksheets:
            sheets.append(_sheet_view_readonly(ws))
    finally:
        workbook.close()
    return _Book(sheets)


def _open_book(content: bytes, filename: str) -> _Book:
    try:
        return _open_book_full(content)
    except CheckCongFileError:
        raise
    except Exception as first:
        try:
            return _open_book_readonly(content)
        except Exception:
            raise CheckCongFileError(_excel_read_error(filename, first)) from first


def _html_for_title(book: _Book, title: str) -> str:
    wanted = (title or "").strip()
    for view in book.worksheets:
        if view.title == wanted:
            return _build_sheet_html(view)
    raise CheckCongFileError(f"Không thấy sheet «{wanted or title}»")


def render_named_sheet_file(path: Path, filename: str, title: str) -> str:
    """Dựng HTML một sheet từ file đã lưu. Cache theo lần sửa file để đổi sheet không đọc lại."""
    stat = path.stat()
    key = (str(path.resolve()), int(getattr(stat, "st_mtime_ns", stat.st_mtime * 1_000_000_000)), stat.st_size)
    with _BOOK_GUARD:
        cached = _BOOK_CACHE.get(key)
    if not isinstance(cached, _Book):
        cached = _open_book(path.read_bytes(), filename)
        with _BOOK_GUARD:
            _BOOK_CACHE[key] = cached
            while len(_BOOK_CACHE) > 6:
                _BOOK_CACHE.pop(next(iter(_BOOK_CACHE)))
    return _html_for_title(cached, title)


def _build_sheet_html(view: _SheetView) -> str:
    """Dựng HTML bảng từ lưới đã cắt: mỗi dòng vật lý là một <tr>, data-r = dòng-1,
    data-c = cột-1 (khớp đúng toạ độ compare_cong, không còn lệch dòng), giữ ô gộp và
    phần cố định dòng/cột; không tô màu, không giữ định dạng Excel."""
    from openpyxl.utils import range_boundaries

    max_row = view.max_row or 1
    max_col = view.max_column or 1
    freeze_cols = min(view.freeze_cols, max_col)
    freeze_rows = min(view.freeze_rows, max_row)

    covered: set[tuple[int, int]] = set()
    span_at: dict[tuple[int, int], tuple[int, int]] = {}
    for merged in view.merged_cells.ranges:
        min_col, min_row, max_c, max_r = range_boundaries(str(merged))
        span_at[(min_row, min_col)] = (max_r - min_row + 1, max_c - min_col + 1)
        for r in range(min_row, max_r + 1):
            for c in range(min_col, max_c + 1):
                if (r, c) != (min_row, min_col):
                    covered.add((r, c))

    # Đọc nội dung 1 lần: lưu lại để dựng HTML, đồng thời đo bề rộng vừa đủ nội dung
    # mỗi cột -> không còn cắt chữ ("bị khuất"). Ô gộp nhiều cột không tính vào 1 cột.
    disp: list[list[str]] = [[""] * max_col for _ in range(max_row)]
    content_len = [0] * max_col
    for r in range(1, max_row + 1):
        row_cells = disp[r - 1]
        for c in range(1, max_col + 1):
            if (r, c) in covered:
                continue
            text = _cell_display(view.cell(r, c).value)
            if not text:
                continue
            row_cells[c - 1] = text
            if span_at.get((r, c), (1, 1))[1] == 1 and len(text) > content_len[c - 1]:
                content_len[c - 1] = len(text)

    # Bề rộng = max(bề rộng Excel, bề rộng vừa đủ nội dung); chặn trên 420px cho ô quá dài.
    widths: list[int] = []
    for c in range(1, max_col + 1):
        base = view.col_widths[c - 1] if c - 1 < len(view.col_widths) else 64
        if base <= 0:  # cột ẩn: giữ 0, không nới
            widths.append(0)
            continue
        need = content_len[c - 1] * 7 + 14 if content_len[c - 1] else 0
        widths.append(min(max(base, need), 420))
    left_at: list[int] = []
    run = 0
    for width in widths:
        left_at.append(run)
        run += width
    total_width = run  # tổng bề rộng -> đặt width cho table để table-layout:fixed có hiệu lực
    cols_html = "".join(f'<col style="width:{w}px">' for w in widths)

    rows_html: list[str] = []
    top_run = 0
    for r in range(1, max_row + 1):
        height = view.row_heights[r - 1] if r - 1 < len(view.row_heights) else 20
        top = top_run if r <= freeze_rows else None
        cells: list[str] = []
        for c in range(1, max_col + 1):
            if (r, c) in covered:
                continue
            text = disp[r - 1][c - 1]
            rowspan, colspan = span_at.get((r, c), (1, 1))
            end_c = c + colspan - 1
            end_r = r + rowspan - 1
            classes: list[str] = []
            styles: list[str] = []
            # Ô gộp tràn khỏi vùng khóa (ví dụ tiêu đề trải qua các cột ngày) không được ghim,
            # nếu không cả phần ngày bị dính theo khi cuộn.
            if freeze_cols and c <= freeze_cols and end_c <= freeze_cols:
                classes.append("cong-freeze")
                styles.append(f"left:{left_at[c - 1]}px")
                if end_c == freeze_cols:
                    classes.append("cong-freeze-edge")
            if top is not None and end_r <= freeze_rows:
                classes.append("cong-freeze-row")
                styles.append(f"top:{top}px")
                if end_r == freeze_rows:
                    classes.append("cong-freeze-row-edge")
            attrs = f' data-r="{r - 1}" data-c="{c - 1}"'
            if rowspan > 1:
                attrs += f' rowspan="{rowspan}"'
            if colspan > 1:
                attrs += f' colspan="{colspan}"'
            if classes:
                attrs += f' class="{" ".join(classes)}"'
            if styles:
                attrs += f' style="{";".join(styles)}"'
            cells.append(f"<td{attrs}>{_esc_html(text)}</td>")
        rows_html.append(f'<tr style="height:{height}px">{"".join(cells)}</tr>')
        if r <= freeze_rows:
            top_run += height

    return (
        '<!--aligned--><!DOCTYPE html><html lang="vi"><head><meta charset="utf-8">'
        f"<style>{_SHEET_CSS}</style></head><body>"
        f'<table style="width:{total_width}px">'
        f"<colgroup>{cols_html}</colgroup>{''.join(rows_html)}</table>"
        f"{_EDITOR_SCRIPT}</body></html>"
    )


def read_workbooks(
    files: list[tuple[bytes, str]],
    workbooks_out: list | None = None,
) -> list[dict]:
    """Đọc nhiều file và dựng HTML sheet đầu tiên. Sheet còn lại để trống, giao diện tải khi chọn.

    Nếu truyền `workbooks_out`, lưới đã đọc được append vào đó để compare_cong dùng lại,
    khỏi mở file lần hai. `_Book.close()` không làm gì — ô đã được sao ra khỏi openpyxl.
    """
    books: list[dict] = []
    for content, filename in files:
        name, _suffix = _checked_upload(content, filename)
        book = _open_book(content, name)
        if workbooks_out is not None:
            workbooks_out.append(book)
        if not book.worksheets:
            raise CheckCongFileError(f"{name}: không có sheet để hiển thị")
        sheets = [
            {
                "ten": view.title,
                "html": _build_sheet_html(view) if index == 0 else "",
            }
            for index, view in enumerate(book.worksheets)
        ]
        books.append({"ten_file": name, "so_sheet": len(sheets), "sheets": sheets})
    return books


def read_workbook(content: bytes, filename: str) -> dict:
    return read_workbooks([(content, filename)])[0]


def render_sheets(content: bytes) -> list[dict]:
    """Dựng lại danh sách sheet (ten + html) từ nội dung xlsx đã lưu, bằng logic hiển thị
    hiện tại. Dùng để render lại bản nháp đang mở sau khi đổi cách dựng bảng (bề rộng cột...)
    mà không bắt người dùng tải file lên lại. Không kiểm đuôi file (nội dung đã là xlsx hợp lệ)."""
    book = _open_book(content, "cong.xlsx")
    return [{"ten": view.title, "html": _build_sheet_html(view)} for view in book.worksheets]


_CODE_HEADERS = {"maso", "manv", "mnv", "msnv", "manhanvien"}
_HOUR_RE = re.compile(r"-?\d+(?:[.,]\d+)?")


def _fold(value: object) -> str:
    text = unicodedata.normalize("NFD", str(value or ""))
    text = "".join(ch for ch in text if unicodedata.category(ch) != "Mn")
    text = text.replace("đ", "d").replace("Đ", "D")
    return re.sub(r"[^a-z0-9]", "", text.lower())


def _day_number(value: object) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float)) and float(value) == int(value) and 1 <= int(value) <= 31:
        return int(value)
    if isinstance(value, str) and value.strip().isdigit():
        number = int(value.strip())
        if 1 <= number <= 31:
            return number
    return None


def _code(value: object) -> str:
    if not isinstance(value, str):
        return ""
    text = re.sub(r"\s+", "", value).upper()
    if not text or _fold(text) in _CODE_HEADERS or _day_number(text) is not None:
        return ""
    return text


def _month_hours(value: object) -> float:
    """Giờ trên công tháng. Mã chữ như Ro, F tính là 0. '8/H' lấy phần số 8."""
    if value is None or value == "":
        return 0.0
    if isinstance(value, bool):
        return 0.0
    if isinstance(value, (int, float)):
        number = float(value)
        return number if math.isfinite(number) else 0.0
    match = _HOUR_RE.search(str(value).replace(" ", ""))
    if not match:
        return 0.0
    return float(match.group(0).replace(",", "."))


def _plain_number(value: object) -> float | None:
    if isinstance(value, bool) or isinstance(value, (datetime, time)):
        return None
    if isinstance(value, (int, float)):
        number = float(value)
        return number if math.isfinite(number) else None
    if isinstance(value, str):
        text = value.strip()
        # Một số file chấm công lưu giờ dạng chữ với dấu phẩy thập phân kiểu VN (vd "8,5")
        # thay vì số thực — nếu không parse thì bị bỏ qua, cộng dồn ra 0 dù có dữ liệu thật.
        if _HOUR_RE.fullmatch(text):
            return float(text.replace(",", "."))
    return None


def _month_text(value: object) -> str:
    return "" if value is None else str(value).replace(" ", " ").strip()


def _month_text_issue(month_value: object, detail_total: float) -> str | None:
    """Cảnh báo ô công tháng không ghi giờ.

    - "trong": ô công tháng để trống — luôn cảnh báo.
    - "chu": ô công tháng chỉ ghi ký hiệu chữ (F, RO, H...) trong khi công chi tiết có giờ.
    Ô có số kèm chữ như "4,5/F" không tính ở đây.
    """
    if _plain_number(month_value) is not None:
        return None
    text = _month_text(month_value)
    if not text:
        return "trong"
    if detail_total >= 0.02 and not re.search(r"\d", text):
        return "chu"
    return None


def _min_day_hours(period: tuple[int, int] | None, day: int) -> float:
    """Giờ công tháng tối thiểu: ngày thường 8 giờ, thứ 7 làm 4 giờ."""
    if period and _is_saturday(period[1], period[0], day):
        return _FOUR_HOURS
    return 8.0


def _day_in_month(period: tuple[int, int] | None, day: int) -> bool:
    if not period:
        return True
    try:
        date(period[1], period[0], day)
    except ValueError:
        return False
    return True


def _fmt_hours(value: float) -> str:
    text = f"{value:.2f}".rstrip("0").rstrip(".")
    return text or "0"


def _day_spans(ws, day_row: int) -> dict[int, list[int]]:
    from openpyxl.utils import range_boundaries

    merged_end: dict[int, int] = {}
    for merged in ws.merged_cells.ranges:
        min_col, min_row, max_col, max_row = range_boundaries(str(merged))
        if min_row <= day_row <= max_row:
            merged_end[min_col] = max(merged_end.get(min_col, min_col), max_col)
    spans: dict[int, list[int]] = {}
    seen: set[int] = set()
    for col in range(1, (ws.max_column or 1) + 1):
        if col in seen:
            continue
        day = _day_number(ws.cell(day_row, col).value)
        if day is None or day in spans:
            continue
        end = merged_end.get(col, col)
        for index in range(col, end + 1):
            seen.add(index)
        spans[day] = list(range(col, end + 1))
    return spans


def _find_day_row(ws) -> int | None:
    best_row = None
    best_count = 0
    max_row = min(ws.max_row or 1, 25)  # tính 1 lần (max_row/max_column của openpyxl
    max_col = ws.max_column or 1        # duyệt lại toàn bộ ô mỗi lần truy cập)
    for row in range(1, max_row + 1):
        days = {
            day
            for col in range(1, max_col + 1)
            if (day := _day_number(ws.cell(row, col).value)) is not None
        }
        if len(days) > best_count:
            best_count = len(days)
            best_row = row
    if best_count < 8:
        return None
    return best_row


_HTML_CELL_RE = re.compile(r"<t[dh]\b([^>]*)>(.*?)</t[dh]>", re.I | re.S)
_HTML_TAG_RE = re.compile(r"<[^>]+>")
_HTML_DATA_R_RE = re.compile(r'data-r="(\d+)"')
_HTML_DATA_C_RE = re.compile(r'data-c="(\d+)"')


def _html_code_rows(html: str, code_col0: int) -> dict[str, int]:
    """Map mã nhân viên (đã chuẩn hoá) -> data-r thật trên HTML đã xuất, chỉ đọc đúng cột
    mã (data-c). Dùng để đối chiếu với dòng vật lý bên openpyxl mà tính độ lệch dòng."""
    out: dict[str, int] = {}
    for attrs, body in _HTML_CELL_RE.findall(html):
        col = _HTML_DATA_C_RE.search(attrs)
        if not col or int(col.group(1)) != code_col0:
            continue
        row = _HTML_DATA_R_RE.search(attrs)
        if not row:
            continue
        text = _HTML_TAG_RE.sub("", body).replace("&nbsp;", " ").replace(" ", " ")
        text = re.sub(r"[^0-9A-Za-z]", "", text).upper()
        if text and text not in out:
            out[text] = int(row.group(1))
    return out


def _row_shift(ws, html: str | None) -> int:
    """Excel đôi khi gộp mất một vài dòng trống không định dạng khi lưu ra HTML
    (SaveAs 44), làm số dòng vật lý (openpyxl) lệch so với data-r hiển thị thật trên
    trình duyệt — ví dụ mất 1 dòng thì mọi highlight/định vị phía dưới lệch 1 (bấm vào
    người này lại tô/định vị người ở dòng trên).

    Trước đây đối chiếu theo dòng chứa SỐ NGÀY (phần tiêu đề). Nhưng khi Excel gộp mất
    dòng nằm GIỮA tiêu đề và danh sách người thì tiêu đề vẫn khớp còn thân bảng lệch 1 —
    nên ở đây đối chiếu thẳng theo DÒNG MÃ NHÂN VIÊN (thân bảng): tìm data-r thật của mã
    trên HTML rồi so với dòng vật lý openpyxl, lấy độ lệch phổ biến nhất của vài mã đầu.
    """
    if not html:
        return 0
    # HTML dựng bằng openpyxl ghi data-r đúng dòng file, không cần quét cả bảng.
    if html.startswith("<!--aligned-->"):
        return 0
    day_row = _find_day_row(ws)
    if day_row is None:
        return 0
    code_col = _find_code_col(ws, day_row)
    if not code_col:
        return 0
    html_rows = _html_code_rows(html, code_col - 1)
    if not html_rows:
        return 0
    from collections import Counter

    shifts: Counter[int] = Counter()
    for code, rows in _people_blocks(ws, code_col, day_row + 1)[:12]:
        norm = re.sub(r"[^0-9A-Za-z]", "", code).upper()
        html_row = html_rows.get(norm)
        if html_row is None:
            continue
        shift = (rows[0] - 1) - html_row
        if shift >= 0:
            shifts[shift] += 1
    if not shifts:
        return 0
    return shifts.most_common(1)[0][0]


class _ShiftedMergedCells:
    """Dịch toạ độ các vùng merge theo cùng độ lệch dòng của _ShiftedSheet."""

    __slots__ = ("_raw", "_shift")

    def __init__(self, raw, shift: int) -> None:
        self._raw = raw
        self._shift = shift

    @property
    def ranges(self) -> list[str]:
        from openpyxl.utils import get_column_letter, range_boundaries

        shift = self._shift
        out = []
        for merged in self._raw.ranges:
            min_col, min_row, max_col, max_row = range_boundaries(str(merged))
            out.append(
                f"{get_column_letter(min_col)}{min_row - shift}:"
                f"{get_column_letter(max_col)}{max_row - shift}"
            )
        return out


class _ShiftedSheet:
    """Bọc worksheet để đọc lệch đi `shift` dòng — nhờ vậy số dòng "logic" (sau khi xử lý
    tiếp bằng công thức `row - 1` sẵn có ở khắp file này) khớp với data-r thực tế trên
    HTML, kể cả khi Excel gộp mất vài dòng trống phía trên khi xuất ra."""

    # Cache max_row/max_column/merged_cells 1 lần: openpyxl tính lại các giá trị này bằng
    # cách duyệt toàn bộ ô mỗi lần truy cập, mà compare_cong gọi rất nhiều trong vòng lặp
    # -> cache giúp bỏ hàng triệu lượt duyệt thừa. Luôn bọc (kể cả shift=0) để tận dụng.
    __slots__ = ("_ws", "_shift", "title", "max_column", "_max_row", "_merged")

    def __init__(self, ws, shift: int) -> None:
        self._ws = ws
        self._shift = shift
        self.title = ws.title
        self.max_column = ws.max_column
        raw = ws.max_row
        self._max_row = (raw - shift) if (raw and shift) else raw
        self._merged = _ShiftedMergedCells(ws.merged_cells, shift) if shift else ws.merged_cells

    @property
    def max_row(self):
        return self._max_row

    def cell(self, row: int, column: int):
        return self._ws.cell(row + self._shift, column) if self._shift else self._ws.cell(row, column)

    @property
    def merged_cells(self):
        return self._merged


def sheet_html_map(book: dict | None) -> dict[str, str]:
    """Map tên sheet -> HTML đã xuất (từ read_workbooks()), dùng để đối chiếu độ lệch
    dòng khi gọi compare_cong."""
    if not book:
        return {}
    return {
        sheet["ten"]: sheet["html"]
        for sheet in book.get("sheets") or []
        if sheet.get("html")
    }


def _find_code_col(ws, day_row: int) -> int | None:
    limit_row = min(day_row + 1, ws.max_row or day_row)
    limit_col = min(ws.max_column or 1, 12)
    for row in range(1, limit_row + 1):
        for col in range(1, limit_col + 1):
            if _fold(ws.cell(row, col).value) in _CODE_HEADERS:
                return col
    return None


_NAME_HEADERS = {"hovaten", "hoten", "tennhanvien", "hovatennv", "hotennv"}


def _find_name_cols(ws, day_row: int) -> list[int] | None:
    """Tìm (các) cột 'Họ và tên' — một số mẫu tách riêng họ/tên thành 2 cột liền nhau (gộp ô)."""
    from openpyxl.utils import range_boundaries

    limit_row = min(day_row + 1, ws.max_row or day_row)
    limit_col = min(ws.max_column or 1, 12)
    for row in range(1, limit_row + 1):
        for col in range(1, limit_col + 1):
            if _fold(ws.cell(row, col).value) not in _NAME_HEADERS:
                continue
            end_col = col
            for merged in ws.merged_cells.ranges:
                min_col, min_row, max_col, max_row = range_boundaries(str(merged))
                if min_row <= row <= max_row and min_col <= col <= max_col:
                    end_col = max(end_col, max_col)
                    break
            return list(range(col, end_col + 1))
    return None


def _place(code: str, side: str, sheet: str, rows: list[int], name_cols: list[int] | None, code_col: int) -> dict:
    """Vị trí một người, gồm cột họ tên và mã số (0-based, khớp data-c trên bảng)."""
    return {
        "ma_nv": code,
        "side": side,
        "sheet": sheet,
        "r": rows[0] - 1,
        "so_dong": len(rows),
        "cot_ten": [col - 1 for col in (name_cols or [])],
        "cot_ma": code_col - 1,
    }


def _read_name(ws, row: int, name_cols: list[int] | None) -> str:
    if not name_cols:
        return ""
    parts = []
    for col in name_cols:
        value = ws.cell(row, col).value
        if value is None:
            continue
        text = str(value).strip()
        if text:
            parts.append(text)
    return re.sub(r"\s+", " ", " ".join(parts)).strip()


def _name_tokens(value: str) -> frozenset[str]:
    """So khớp tên không phân biệt hoa/thường, dấu câu — vẫn giữ dấu tiếng Việt (để
    không coi 'Hòa' và 'Hoa' là cùng 1 tên), chỉ bỏ qua thứ tự từ và khoảng trắng thừa."""
    folded = unicodedata.normalize("NFC", value.strip().lower())
    folded = re.sub(r"[^\w\s]", "", folded, flags=re.UNICODE)
    return frozenset(folded.split())


def _people_blocks(ws, code_col: int, start_row: int) -> list[tuple[str, list[int]]]:
    blocks: list[tuple[str, list[int]]] = []
    row = start_row
    last_row = ws.max_row or start_row
    while row <= last_row:
        code = _code(ws.cell(row, code_col).value)
        if not code:
            row += 1
            continue
        group = [row]
        nxt = row + 1
        while nxt <= last_row and nxt <= row + 3 and not _code(ws.cell(nxt, code_col).value):
            group.append(nxt)
            nxt += 1
        blocks.append((code, group))
        row = group[-1] + 1
    return blocks


def _sum_detail_day(ws, rows: list[int], cols: list[int]) -> float:
    total = 0.0
    for row in rows:
        for col in cols:
            number = _plain_number(ws.cell(row, col).value)
            if number is not None:
                total += number
    return round(total, 2)


def _day_parts(ws, rows: list[int], cols: list[int]) -> tuple[float, float]:
    """Tổng giờ trong ngày và phần tăng ca (cột cuối của ngày)."""
    total = _sum_detail_day(ws, rows, cols)
    overtime = 0.0
    if len(cols) >= 2:
        for row in rows:
            number = _plain_number(ws.cell(row, cols[-1]).value)
            if number is not None:
                overtime += number
    return total, round(overtime, 2)


_FULL_DAY_HOURS = 7.98
# Thứ 7 làm 4 giờ: ca sáng phải về không muộn hơn 11:45.
_FOUR_HOURS = 4.0
_SATURDAY_LEAVE_LIMIT = 11 * 3600 + 45 * 60
_TIME_TOKEN_RE = re.compile(
    r"(?<!\d)(\d{1,2})[:hH.](\d{2})(?::(\d{2}))?(?!\d)"
)


def _seconds_from_hms(hour: int, minute: int, second: int = 0) -> int | None:
    if hour > 23 or minute > 59 or second > 59:
        return None
    return hour * 3600 + minute * 60 + second


def _value_punch_seconds(value: object) -> list[int]:
    """Chỉ lấy giờ chấm công (datetime/time/chuỗi giờ / serial Excel 0–1).

    Số ≥ 1 (vd. 8.0 giờ công) bỏ qua — không phải mốc vào/ra.
    """
    if value is None or value == "":
        return []
    if isinstance(value, bool):
        return []
    if isinstance(value, datetime):
        got = _seconds_from_hms(value.hour, value.minute, value.second)
        return [got] if got is not None else []
    if isinstance(value, time):
        got = _seconds_from_hms(value.hour, value.minute, value.second)
        return [got] if got is not None else []
    if isinstance(value, (int, float)):
        # Serial giờ Excel: 0.3125 = 07:30. Không lấy số giờ công (≥ 1).
        if 0 < float(value) < 1:
            total = int(round(float(value) * 24 * 3600)) % (24 * 3600)
            return [total]
        return []
    text = str(value).replace("\u00a0", " ").strip()
    if not text:
        return []
    found: list[int] = []
    for match in _TIME_TOKEN_RE.finditer(text):
        got = _seconds_from_hms(
            int(match.group(1)),
            int(match.group(2)),
            int(match.group(3) or 0),
        )
        if got is not None:
            found.append(got)
    return found


def _day_punch_range(ws, rows: list[int], cols: list[int]) -> tuple[int | None, int | None]:
    """Giờ vào = sớm nhất, giờ ra = muộn nhất trong các ô thời gian của ngày."""
    punches: list[int] = []
    for row in rows:
        for col in cols:
            punches.extend(_value_punch_seconds(ws.cell(row, col).value))
    if len(punches) < 2:
        return None, None
    return min(punches), max(punches)


def _is_blank_value(value: object) -> bool:
    if value is None:
        return True
    if isinstance(value, str) and not value.replace("\u00a0", " ").strip():
        return True
    return False


def _fmt_clock(seconds: int) -> str:
    hour, rem = divmod(int(seconds), 3600)
    minute = rem // 60
    return f"{hour}:{minute:02d}"


def _is_saturday(year: int, month: int, day: int) -> bool:
    try:
        return date(year, month, day).weekday() == 5
    except ValueError:
        return False


def _latest_punch_cell(ws, rows: list[int], cols: list[int]) -> tuple[int, int, int] | None:
    """Ô chứa giờ muộn nhất trong ngày (giờ về). Một mốc giờ cũng tính."""
    best: tuple[int, int, int] | None = None
    for row in rows:
        for col in cols:
            times = _value_punch_seconds(ws.cell(row, col).value)
            if not times:
                continue
            latest = max(times)
            if best is None or latest >= best[0]:
                best = (latest, row, col)
    return best


def _day_column_kinds(ws, start_row: int, spans: dict[int, list[int]]) -> dict[int, dict[int, str]]:
    """Mỗi cột trong ngày là giờ bấm (có mốc giờ) hoặc số giờ (toàn số)."""
    last_row = ws.max_row or start_row
    kinds: dict[int, dict[int, str]] = {}
    for day, cols in spans.items():
        day_kinds: dict[int, str] = {}
        for col in cols:
            times = 0
            numbers = 0
            for row in range(start_row, last_row + 1):
                value = ws.cell(row, col).value
                if _value_punch_seconds(value):
                    times += 1
                elif _plain_number(value) is not None:
                    numbers += 1
            if times > 0 and times >= numbers:
                day_kinds[col] = "punch"
            elif numbers > 0:
                day_kinds[col] = "hour"
            else:
                day_kinds[col] = "unknown"
        kinds[day] = day_kinds
    return kinds


def _blank_punch_slots(
    ws,
    rows: list[int],
    cols: list[int],
    kinds: dict[int, str],
) -> list[tuple[int, int]]:
    """Ô giờ bấm trống trên dòng đã có ít nhất một giờ bấm. Ô số giờ để trống thì bỏ qua."""
    found: list[tuple[int, int]] = []
    for row in rows:
        values = {col: ws.cell(row, col).value for col in cols}
        if not any(_value_punch_seconds(values[col]) for col in cols):
            continue
        earlier_number = (
            any(_plain_number(values[col]) is not None for col in cols[:-1]) if len(cols) >= 2 else False
        )
        for col in cols:
            if not _is_blank_value(values[col]):
                continue
            kind = kinds.get(col, "unknown")
            if kind == "hour":
                continue
            if kind == "unknown" and col == cols[-1] and earlier_number:
                continue
            found.append((row, col))
    return found


def _number_cells(ws, rows: list[int], cols: list[int]) -> list[dict]:
    cells: list[dict] = []
    for row in rows:
        for col in cols:
            if _plain_number(ws.cell(row, col).value) is None:
                continue
            cells.append({"sheet": ws.title, "r": row - 1, "c": col - 1, "tinh": True})
    return cells


def _append_blank_cells(
    mismatches: list[dict],
    code: str,
    day: int,
    person: dict,
) -> None:
    """Chỉ ô giờ bấm trống trên công chi tiết."""
    blanks = (person.get("blanks") or {}).get(day) or []
    if not blanks:
        return
    mismatches.append(
        {
            "ma_nv": code,
            "ngay": day,
            "gio_thang": "",
            "tong_chi_tiet": "",
            "loai": "trong",
            "dang_lech": True,
            "thang": [],
            "chi_tiet": blanks,
        }
    )


def _append_saturday_late(
    mismatches: list[dict],
    ws,
    value_row: int,
    spans: dict[int, list[int]],
    code: str,
    person: dict,
    month: int,
    year: int,
) -> None:
    """Thứ 7, nhân viên làm 4 giờ mà giờ về sau 11:45 thì lệch."""
    days = person.get("days") or {}
    leaves = person.get("leave") or {}
    numbers = person.get("numbers") or {}
    for day, cols in spans.items():
        if day not in days or not _is_saturday(year, month, day):
            continue
        total = days[day][0]
        month_value = ws.cell(value_row, cols[0]).value
        month_num = _plain_number(month_value)
        hours = round(float(month_num), 2) if month_num is not None else total
        if abs(hours - _FOUR_HOURS) >= 0.02:
            continue
        leave = leaves.get(day)
        if not leave or int(leave["seconds"]) <= _SATURDAY_LEAVE_LIMIT:
            continue
        detail_cells = [
            {
                "sheet": leave["sheet"],
                "r": leave["r"],
                "c": leave["c"],
                "tinh": True,
            }
        ]
        if month_num is None:
            detail_cells.extend(numbers.get(day) or [])
        mismatches.append(
            {
                "ma_nv": code,
                "ngay": day,
                "gio_thang": _fmt_hours(hours),
                "tong_chi_tiet": _fmt_clock(int(leave["seconds"])),
                "loai": "t7_4h",
                "dang_lech": True,
                "thang": [
                    {"sheet": ws.title, "r": value_row - 1, "c": cols[0] - 1, "tinh": True},
                ],
                "chi_tiet": detail_cells,
            }
        )


def _is_break_header(folded: str) -> bool:
    return "giailao" in folded or "giauilao" in folded


def _find_break_col(ws, day_row: int) -> int | None:
    limit_row = min(max(day_row, 1), 12)
    for row in range(1, limit_row + 1):
        for col in range(1, (ws.max_column or 1) + 1):
            if _is_break_header(_fold(ws.cell(row, col).value)):
                return col
    return None


def _is_ot_header(folded: str) -> bool:
    if not folded or "chunhat" in folded or "cnhaut" in folded:
        return False
    if folded in {"tgionthuong", "giothemgio"}:
        return True
    # "Tổng giờ tăng ca", kể cả chữ VNI "Toång giôø taêng ca".
    return ("tangca" in folded or "taengca" in folded) and "cong" not in folded and "coang" not in folded


def _find_ot_col(ws, day_row: int) -> int | None:
    limit_row = min(max(day_row, 1), 12)
    for row in range(1, limit_row + 1):
        for col in range(1, (ws.max_column or 1) + 1):
            if _is_ot_header(_fold(ws.cell(row, col).value)):
                return col
    return None


def _ot_value(ws, rows: list[int], col: int) -> tuple[int, float] | None:
    """Lấy ô giờ tăng ca của người đó, không lấy dòng tổng phía dưới."""
    for row in rows:
        number = _plain_number(ws.cell(row, col).value)
        if number is not None:
            return row, float(number)
    return None


def _detail_cells(ws, rows: list[int], cols: list[int], *, tinh: bool) -> list[dict]:
    return [
        {
            "sheet": ws.title,
            "r": row - 1,
            "c": col - 1,
            "tinh": tinh and not isinstance(ws.cell(row, col).value, (datetime, time)),
        }
        for row in rows
        for col in cols
    ]


def _append_ot_mismatch(
    mismatches: list[dict],
    ws,
    rows: list[int],
    spans: dict[int, list[int]],
    ot_col: int | None,
    code: str,
    person: dict,
) -> None:
    """Giờ tăng ca hai bên không bằng nhau thì tô đỏ cả hai ô."""
    ot_info = person.get("ot")
    if not ot_col or not ot_info:
        return
    found = _ot_value(ws, rows, ot_col)
    if not found:
        return
    month_row, month_ot = found
    month_ot = round(month_ot, 2)
    detail_ot = ot_info["value"]
    bad = abs(detail_ot - month_ot) >= 0.02
    gap = round(detail_ot - month_ot, 2)
    short_days = person.get("short") or []
    short_ot = round(sum(item["ot"] for item in short_days), 2)
    # Chỉ gắn ngày thiếu giờ khi phần lệch đúng bằng giờ tăng ca của những ngày đó.
    explained = bad and short_days and abs(gap - short_ot) < 0.02
    if not explained:
        short_days = []
    value_row = rows[0]
    month_cells = [
        {"sheet": ws.title, "r": month_row - 1, "c": ot_col - 1, "tinh": True},
    ]
    for item in short_days:
        for col in spans.get(item["day"], []):
            month_cells.append(
                {"sheet": ws.title, "r": value_row - 1, "c": col - 1, "tinh": False}
            )
    detail_cells = [
        {
            "sheet": ot_info["sheet"],
            "r": ot_info["r"],
            "c": ot_info["c"],
            "tinh": True,
        }
    ]
    for item in short_days:
        detail_cells.extend(item["cells"])
    days = [item["day"] for item in short_days]
    mismatches.append(
        {
            "ma_nv": code,
            "ngay": days[0] if days else 0,
            "gio_thang": _fmt_hours(month_ot),
            "tong_chi_tiet": _fmt_hours(detail_ot),
            "loai": "tang_ca",
            "dang_lech": bad,
            "ngay_thieu": days,
            "thang": month_cells,
            "chi_tiet": detail_cells,
        }
    )


def _append_break_mismatch(
    mismatches: list[dict],
    ws,
    rows: list[int],
    spans: dict[int, list[int]],
    break_col: int | None,
    code: str,
    person: dict,
    seven_days: set[int] | None = None,
    sheet_break: dict | None = None,
    break_configs: dict[str, dict] | None = None,
) -> None:
    """Giờ giải lao: ưu tiên giờ vào/ra × từng khung giải lao — không nhân số ngày khi đã có chấm công."""
    if not break_col:
        return
    found = _ot_value(ws, rows, break_col)
    if not found:
        return
    from app.check_cong.break_settings import (
        break_day_credit,
        config_for_sheet,
        windows_from_config,
    )

    month_row, month_break = found
    month_break = round(month_break, 2)
    value_row = rows[0]
    punches = person.get("punches") or {}
    per_day = person.get("days") or {}
    has_any_punch = any(
        arrive is not None and leave is not None and leave > arrive
        for arrive, leave in punches.values()
    )

    def _slots_of(config: dict | None) -> list[dict]:
        return windows_from_config(config)

    def _is_timed(slot_list: list[dict]) -> bool:
        return any(slot.get("timed") for slot in slot_list)

    # Khớp khung giờ đã cài theo tên sheet (và biến thể CẮT/CAT/CẮT1).
    resolved = sheet_break or config_for_sheet(ws.title, break_configs)
    slots = _slots_of(resolved)
    if not _is_timed(slots) and break_configs:
        for candidate in (ws.title, *(break_configs or {})):
            trial = config_for_sheet(str(candidate), break_configs)
            trial_slots = _slots_of(trial)
            if _is_timed(trial_slots):
                # Chỉ nhận khi tên ứng viên gần với sheet đang xét.
                from app.check_cong.break_settings import _sheet_key

                want = _sheet_key(ws.title)
                got = _sheet_key(candidate)
                if (
                    not want
                    or not got
                    or want == got
                    or want in got
                    or got in want
                    or want.startswith(got)
                    or got.startswith(want)
                ):
                    resolved, slots = trial, trial_slots
                    if want and (want == got or want in got or got in want):
                        break

    timed = _is_timed(slots)
    rate = round(sum(float(slot["gio"]) for slot in slots), 4)
    credited_days: list[int] = []
    day_credits: list[float] = []
    work_days: list[int] = []
    skipped: list[str] = []

    def _skip_reason(arrive: int | None, leave: int | None) -> str:
        timed_slots = [slot for slot in slots if slot.get("timed")]
        if not timed_slots or arrive is None or leave is None:
            return "thiếu giờ vào/ra"
        if all(arrive >= int(slot["end"]) for slot in timed_slots):
            return "đi sau giờ giải lao"
        if all(leave <= int(slot["start"]) for slot in timed_slots):
            return "về trước giờ giải lao"
        return "không giao khung giải lao"

    all_days = sorted(set(spans) | set(per_day) | set(punches))
    credited_set: set[int] = set()
    # Có chấm công + khung giờ → chỉ tính theo vào/ra từng khung (vd ngày 8 chỉ 0,15).
    punch_mode = timed and has_any_punch

    for day in all_days:
        cols = spans.get(day) or []
        month_hours = _plain_number(ws.cell(value_row, cols[0]).value) if cols else None
        detail_hours = float(per_day[day][0]) if day in per_day else 0.0
        arrive, leave = punches.get(day, (None, None))
        if arrive is not None and leave is not None and leave < arrive:
            leave += 24 * 3600
        has_punch = arrive is not None and leave is not None and leave > arrive
        present = (
            (month_hours is not None and round(month_hours, 2) >= 0.02)
            or detail_hours >= 0.02
            or has_punch
        )
        credit = 0.0
        if present:
            work_days.append(day)
            if punch_mode:
                if has_punch:
                    credit = break_day_credit(
                        slots, arrive, leave, full_day=True, use_punch=True
                    )
                    if credit <= 0:
                        skipped.append(f"ngày {day}: {_skip_reason(arrive, leave)}")
                else:
                    skipped.append(f"ngày {day}: thiếu giờ vào/ra")
            elif not has_any_punch:
                # Không có chấm công cả tháng mới fallback theo ngày có mặt.
                credit = break_day_credit(
                    slots, arrive, leave, full_day=True, use_punch=False
                )
            if credit > 0:
                credited_days.append(day)
                day_credits.append(credit)
                credited_set.add(day)

    detail_info = person.get("break")
    detail_break = detail_info["value"] if detail_info else None

    if punch_mode:
        # Luôn cộng từng ngày (có ngày chỉ hưởng một khung). Không nhân 27×0,3.
        expected = round(sum(day_credits), 2)
    elif has_any_punch and not timed:
        # Có vào/ra nhưng sheet chưa khớp khung đã cài → không bịa theo số ngày.
        # Tháng đã khớp chi tiết thì thôi, không cảnh báo giải lao.
        if detail_break is not None and abs(month_break - detail_break) < 0.02:
            return
        expected = round(detail_break if detail_break is not None else month_break, 2)
        skipped.append(f"sheet «{ws.title}» chưa khớp khung giờ giải lao đã cài")
    else:
        expected = round(len(credited_days) * rate, 2)

    month_bad = abs(month_break - expected) >= 0.02
    detail_bad = detail_break is not None and abs(detail_break - expected) >= 0.02
    # Chỉ gắn ô cột giải lao (tinh) — không gắn công từng ngày (tránh tô đỏ ngày 1).
    detail_cells: list[dict] = []
    if detail_info:
        detail_cells.append(
            {
                "sheet": detail_info["sheet"],
                "r": detail_info["r"],
                "c": detail_info["c"],
                "tinh": True,
            }
        )
    mismatches.append(
        {
            "ma_nv": code,
            "ngay": credited_days[0] if credited_days else 0,
            "gio_thang": _fmt_hours(month_break),
            "tong_chi_tiet": _fmt_hours(detail_break if detail_break is not None else expected),
            "loai": "giai_lao",
            "dang_lech": month_bad or detail_bad,
            "ngay_thieu": credited_days,
            "gio_moi_ngay": rate,
            "gio_dung": expected,
            "so_khung": len(slots),
            "theo_vao_ra": punch_mode,
            "so_ngay_lam": len(work_days),
            "ngay_bo_qua": skipped,
            "thang": [
                {"sheet": ws.title, "r": month_row - 1, "c": break_col - 1, "tinh": True},
            ],
            "chi_tiet": detail_cells,
        }
    )


def _mark(value: object) -> str:
    if not isinstance(value, str):
        return ""
    return re.sub(r"\s+", "", value).upper()


def _leave_marks(folded: str) -> set[str] | None:
    """Cột nghỉ tính 8 giờ cho mỗi ngày ghi đúng ký hiệu."""
    if folded == "p":
        return {"P"}
    if folded == "e":
        return {"E"}
    if folded in {"r", "cuoirctangrt"}:
        return {"R", "RC", "RT"}
    if folded in {"o", "omoktvsnd"}:
        return {"Ô", "KT", "ND", "VS", "ST", "ĐV"}
    if folded == "co":
        return {"CÔ"}
    if folded in {"ns", "thaisanns"}:
        return {"NS"}
    if folded in {"ro", "khonghuongluongro"}:
        return {"RO"}
    if folded in {"volido", "volidoo"}:
        return {"O"}
    return None


def _find_leave_cols(ws, day_row: int) -> list[tuple[int, set[str]]]:
    found: list[tuple[int, set[str]]] = []
    seen: set[int] = set()
    limit_row = min(max(day_row, 1), 12)
    for row in range(1, limit_row + 1):
        for col in range(1, (ws.max_column or 1) + 1):
            if col in seen:
                continue
            marks = _leave_marks(_fold(ws.cell(row, col).value))
            if not marks:
                continue
            seen.add(col)
            found.append((col, marks))
    return found


def _append_leave_mismatch(
    mismatches: list[dict],
    ws,
    rows: list[int],
    spans: dict[int, list[int]],
    leave_cols: list[tuple[int, set[str]]],
    code: str,
) -> None:
    """Mỗi ký hiệu nghỉ là 8 giờ. Cột tổng khác số ngày nhân 8 thì tô đỏ."""
    if not leave_cols:
        return
    value_row = rows[0]
    day_values: list[tuple[int, list[int], str]] = []
    cot_ngay: list[int] = []
    for day, cols in spans.items():
        day_values.append((day, cols, _mark(ws.cell(value_row, cols[0]).value)))
        cot_ngay.extend(col - 1 for col in cols)
    for col, marks in leave_cols:
        matched = [item for item in day_values if item[2] in marks]
        expected = round(len(matched) * 8, 2)
        number = _plain_number(ws.cell(value_row, col).value)
        actual = 0.0 if number is None else round(number, 2)
        bad = abs(actual - expected) >= 0.02
        mismatches.append(
            {
                "ma_nv": code,
                "ngay": matched[0][0] if matched else 0,
                "gio_thang": _fmt_hours(actual),
                "tong_chi_tiet": _fmt_hours(expected),
                "loai": "nghi",
                "dang_lech": bad,
                "ky_hieu": sorted(marks),
                "ngay_thieu": [day for day, _cols, _text in matched],
                "cot_ngay": cot_ngay,
                "thang": [
                    {"sheet": ws.title, "r": value_row - 1, "c": col - 1, "tinh": True},
                ],
                "chi_tiet": [],
            }
        )


_PERIOD_RE = re.compile(r"thang0*(\d{1,2})nam(20\d{2})")
_FILE_PERIOD_RE = re.compile(r"(?:thang|t)0*(\d{1,2})(20\d{2})")


def _sheet_period(ws) -> tuple[int, int] | None:
    """Đọc 'THÁNG 06 NĂM 2026' trên đầu bảng công."""
    limit_row = min(ws.max_row or 1, 8)
    limit_col = min(ws.max_column or 1, 40)
    for row in range(1, limit_row + 1):
        for col in range(1, limit_col + 1):
            match = _PERIOD_RE.search(_fold(ws.cell(row, col).value))
            if not match:
                continue
            month, year = int(match.group(1)), int(match.group(2))
            if 1 <= month <= 12:
                return month, year
    return None


def _filename_period(name: str) -> tuple[int, int] | None:
    match = _FILE_PERIOD_RE.search(_fold(name))
    if not match:
        return None
    month, year = int(match.group(1)), int(match.group(2))
    if 1 <= month <= 12:
        return month, year
    return None


def _workbook_period(wb, filename: str) -> tuple[int, int] | None:
    for ws in wb.worksheets:
        found = _sheet_period(ws)
        if found:
            return found
    return _filename_period(filename)


def _parse_one_date(text: str) -> date | None:
    """Đọc một ngày dd/mm/yyyy. Cả khoảng thì lấy ngày đầu."""
    from app.ldnt.service import parse_ngay_kham

    raw = str(text or "").strip()
    parsed = parse_ngay_kham(raw)
    if parsed:
        day, month, year = (int(part) for part in parsed[0].split("/"))
        if year < 100:
            year += 2000
        try:
            return date(year, month, day)
        except ValueError:
            return None
    match = re.fullmatch(r"(\d{4})-(\d{2})-(\d{2})", raw)
    if not match:
        return None
    try:
        return date(int(match.group(1)), int(match.group(2)), int(match.group(3)))
    except ValueError:
        return None


def _pregnancy_windows(co_thai: list[dict], con_nho: list[dict]) -> list[tuple[date, date]]:
    """Khoảng 7 giờ: ngày thông báo ở sổ có thai đến ngày xin nghỉ sinh ở sổ con nhỏ."""
    starts: list[date] = []
    ends: list[date] = []
    for row in co_thai:
        if _fold(row.get("nang_nhoc_doc_hai")) != "co":
            continue
        start = _parse_one_date(str(row.get("thoi_diem_thong_bao") or ""))
        if start:
            starts.append(start)
        own_end = _parse_one_date(str(row.get("ngay_nghi_sinh") or ""))
        if own_end:
            ends.append(own_end)
    for row in con_nho:
        end = _parse_one_date(str(row.get("ngay_nghi_sinh") or ""))
        if end:
            ends.append(end)
    unused = sorted(set(ends))
    windows: list[tuple[date, date]] = []
    for start in sorted(set(starts)):
        later = [end for end in unused if end >= start]
        if not later:
            continue
        end = later[0]
        unused.remove(end)
        windows.append((start, end))
    return windows


def _window_days(windows: list[tuple[date, date]], year: int, month: int) -> set[int]:
    from calendar import monthrange

    month_start = date(year, month, 1)
    month_end = date(year, month, monthrange(year, month)[1])
    days: set[int] = set()
    for start, end in windows:
        window_start = max(start, month_start)
        window_end = min(end, month_end)
        if window_start > window_end:
            continue
        days.update(range(window_start.day, window_end.day + 1))
    return days


def _seven_days_in_month(co_thai: list[dict], con_nho: list[dict], year: int, month: int) -> set[int]:
    """Ngày trong tháng phải ghi đúng 7 giờ vì làm nặng nhọc, độc hại."""
    return _window_days(_pregnancy_windows(co_thai, con_nho), year, month)


def _child_windows(con_nho: list[dict]) -> list[tuple[date, date]]:
    """Nuôi con nhỏ: từ ngày đi làm lại đến ngày con đủ 12 tháng."""
    windows: list[tuple[date, date]] = []
    for row in con_nho:
        start = _parse_one_date(str(row.get("ngay_di_lam_lai") or ""))
        end = _parse_one_date(str(row.get("ngay_con_du_12_thang") or ""))
        if start and end and start <= end:
            windows.append((start, end))
    return windows


def _child_days_in_month(con_nho: list[dict], year: int, month: int) -> set[int]:
    return _window_days(_child_windows(con_nho), year, month)


# Cache dữ liệu lao động nữ (khám thai / công 7h / nuôi con nhỏ) lấy từ Google Sheet.
# Gọi mạng mất ~3-4 giây nên cache trong bộ nhớ: lần đối chiếu lặp lại (tải lại file,
# mở lại bản nháp, kiểm nhiều người) dùng lại ngay. TTL ngắn để vẫn bắt kịp khi sổ LDNT
# được cập nhật (quá TTL sẽ tự lấy mới). Không cache khi lấy lỗi (ngoại lệ được ném tiếp).
_LDNT_PAYLOAD_TTL = 180.0  # giây
_LDNT_PAYLOAD_CACHE: dict[str, object] = {"at": 0.0, "data": None}
_LDNT_LOCK = threading.Lock()


def _ldnt_fresh(now: float) -> dict | None:
    cached = _LDNT_PAYLOAD_CACHE.get("data")
    if cached is not None and now - float(_LDNT_PAYLOAD_CACHE.get("at") or 0) < _LDNT_PAYLOAD_TTL:
        return cached  # type: ignore[return-value]
    return None


def _load_employees_cached() -> dict:
    import time as _time

    from app.ldnt.service import load_employees

    cached = _ldnt_fresh(_time.monotonic())
    if cached is not None:
        return cached
    # Khóa để nhiều request (hoặc luồng warm startup) không cùng gọi mạng một lúc.
    with _LDNT_LOCK:
        cached = _ldnt_fresh(_time.monotonic())  # luồng khác có thể vừa nạp xong
        if cached is not None:
            return cached
        data = load_employees()
        _LDNT_PAYLOAD_CACHE["at"] = _time.monotonic()
        _LDNT_PAYLOAD_CACHE["data"] = data
        return data


def warm_ldnt_cache() -> None:
    """Nạp sẵn cache LDNT (gọi lúc khởi động server) để lần đối chiếu đầu khỏi chờ mạng.
    Nuốt lỗi: Google Sheet hỏng/chưa cấu hình thì bỏ qua, lần đối chiếu sau tự thử lại."""
    try:
        _load_employees_cached()
    except Exception:
        pass


def _ldnt_month(year: int, month: int) -> tuple[dict[str, set[int]], dict[str, set[int]], dict[str, set[int]]]:
    """Ngày khám thai, ngày công 7 giờ khi có thai, và ngày nuôi con nhỏ trong tháng."""
    from app.ldnt.service import parse_ngay_kham

    payload = _load_employees_cached()
    kham: dict[str, set[int]] = {}
    seven: dict[str, set[int]] = {}
    child: dict[str, set[int]] = {}
    for person in payload["nhan_vien"]:
        code = str(person.get("ma_so") or "")
        if not code:
            continue
        rows = person.get("co_thai") or []
        days: set[int] = set()
        for row in rows:
            for visit in row.get("lan_kham") or []:
                for raw in visit.get("ngay") or []:
                    for text in parse_ngay_kham(str(raw)) or [str(raw)]:
                        parts = str(text).split("/")
                        if len(parts) != 3 or not all(part.isdigit() for part in parts):
                            continue
                        day, visit_month, visit_year = (int(part) for part in parts)
                        if visit_year < 100:
                            visit_year += 2000
                        if visit_month == month and visit_year == year and 1 <= day <= 31:
                            days.add(day)
        if days:
            kham[code] = days
        short = _seven_days_in_month(rows, person.get("con_nho") or [], year, month)
        if short:
            seven[code] = short
        infant = _child_days_in_month(person.get("con_nho") or [], year, month)
        if infant:
            child[code] = infant
    return kham, seven, child


def _not_seven(hours: float) -> bool:
    return hours >= 0.02 and abs(hours - 7) >= 0.02


def _over_seven(hours: float) -> bool:
    """Lớn hơn 7 giờ. Đúng 7 giờ hoặc thấp hơn thì không cảnh báo."""
    return round(hours * 100) - 700 >= 2


def _kham_days(year: int, month: int) -> dict[str, set[int]]:
    """Ngày khám thai trong tháng, lấy từ sổ lao động nữ có thai."""
    kham, _seven, _child = _ldnt_month(year, month)
    return kham


def _append_name_mismatch(
    mismatches: list[dict],
    code: str,
    name_thang: str,
    name_chi_tiet: str,
    thang_cells: list[dict],
    chi_tiet_cells: list[dict],
) -> None:
    """Cùng mã nhân viên nhưng tên ở 2 file khác nhau — có thể gõ nhầm mã hoặc trùng mã số."""
    mismatches.append(
        {
            "ma_nv": code,
            "ngay": 0,
            "gio_thang": name_thang,
            "tong_chi_tiet": name_chi_tiet,
            "loai": "ten_khong_khop",
            "dang_lech": True,
            "ky_hieu": [],
            "thang": thang_cells,
            "chi_tiet": chi_tiet_cells,
        }
    )


def _append_kham_overlap(
    mismatches: list[dict],
    code: str,
    day: int,
    month_cells: list[dict],
    gia_tri: str,
    when: str,
) -> None:
    """Ngày khám thai chỉ được ghi KT. Giá trị khác thì tô đỏ đúng ô đó."""
    mismatches.append(
        {
            "ma_nv": code,
            "ngay": day,
            "gio_thang": gia_tri,
            "tong_chi_tiet": "KT",
            "loai": "kham_thai",
            "dang_lech": _mark(gia_tri) != "KT",
            "ky_hieu": [when],
            "thang": month_cells,
            "chi_tiet": [],
        }
    )


def _append_seven_hours(
    mismatches: list[dict],
    code: str,
    day: int,
    month_cells: list[dict],
    month_value,
    detail_total: float,
    detail_cells: list[dict],
    when: str,
) -> None:
    """Ngày làm nặng nhọc, độc hại chỉ được ghi 7 giờ công. Số khác thì đỏ đúng ô đó."""
    month_hours = _plain_number(month_value)
    month_bad = month_hours is not None and _not_seven(month_hours)
    detail_bad = _not_seven(detail_total)
    mismatches.append(
        {
            "ma_nv": code,
            "ngay": day,
            "gio_thang": "" if month_value is None else str(month_value).strip(),
            "tong_chi_tiet": "7",
            "chi_tiet": detail_cells,
        }
    )


def _append_child_hours(
    mismatches: list[dict],
    code: str,
    day: int,
    month_cells: list[dict],
    month_value,
    detail_total: float,
    detail_cells: list[dict],
    when: str,
) -> None:
    """Nuôi con nhỏ thì giờ công là 7. Lớn hơn 7 thì đỏ đúng ô đó."""
    month_hours = _plain_number(month_value)
    month_bad = month_hours is not None and _over_seven(month_hours)
    detail_bad = _over_seven(detail_total)
    mismatches.append(
        {
            "ma_nv": code,
            "ngay": day,
            "gio_thang": "" if month_value is None else str(month_value).strip(),
            "tong_chi_tiet": "7",
            "loai": "con_nho",
            "dang_lech": month_bad or detail_bad,
            "ky_hieu": [when],
            "thang": month_cells,
            "chi_tiet": detail_cells,
        }
    )


def compare_cong(
    thang_content: bytes,
    chi_tiet_content: bytes,
    *,
    thang_name: str = "",
    chi_tiet_name: str = "",
    break_config: dict[str, dict] | None = None,
    break_rates: dict[str, float] | None = None,
    thang_sheets_html: dict[str, str] | None = None,
    chi_tiet_sheets_html: dict[str, str] | None = None,
    thang_wb=None,
    chi_tiet_wb=None,
) -> tuple[list[dict], str | None, list[dict]]:
    """Đối chiếu giờ từng ngày, giờ tăng ca, giờ giải lao, ngày khám thai và công 7 giờ.

    Có thể truyền sẵn `thang_wb`/`chi_tiet_wb` (workbook openpyxl đã load, ví dụ từ
    read_workbooks) để khỏi load file lần nữa; khi đó bên gọi tự đóng workbook.
    """
    from app.check_cong.break_settings import config_for_sheet

    configs = dict(break_config or {})
    if break_rates and not configs:
        configs = {
            name: {"bat_dau": "", "ket_thuc": "", "gio": float(rate)}
            for name, rate in break_rates.items()
        }
    # Dùng lại workbook truyền vào nếu có (không load lại); chỉ đóng workbook tự load.
    close_chi = chi_tiet_wb is None
    close_thang = thang_wb is None
    chi_tiet = (
        chi_tiet_wb
        if chi_tiet_wb is not None
        else _open_book(chi_tiet_content, chi_tiet_name or "cong-chi-tiet.xlsx")
    )
    thang = thang_wb if thang_wb is not None else _open_book(thang_content, thang_name or "cong-thang.xlsx")
    try:
        period = _workbook_period(thang, thang_name) or _workbook_period(chi_tiet, chi_tiet_name)
        kham: dict[str, set[int]] = {}
        seven: dict[str, set[int]] = {}
        child: dict[str, set[int]] = {}
        canh_bao: str | None = None
        if period is None:
            canh_bao = (
                "Không thấy tháng/năm trên bảng công nên chưa đối chiếu ngày khám thai, giờ công 7 giờ và thứ 7 làm 4 giờ."
            )
        else:
            from app.ldnt.service import LdntAccessError

            try:
                month_no, year_no = period
                kham, seven, child = _ldnt_month(year_no, month_no)
            except LdntAccessError as exc:
                canh_bao = f"Chưa đối chiếu ngày khám thai và giờ công 7 giờ: {exc.detail}"
        detail: dict[str, dict] = {}
        vi_tri: list[dict] = []
        for raw_ws in chi_tiet.worksheets:
            day_row = _find_day_row(raw_ws)
            if not day_row:
                continue
            shift = _row_shift(raw_ws, (chi_tiet_sheets_html or {}).get(raw_ws.title))
            ws = _ShiftedSheet(raw_ws, shift)  # luôn bọc: tận dụng cache max_row/max_column
            day_row -= shift
            code_col = _find_code_col(ws, day_row)
            if not code_col:
                continue
            spans = _day_spans(ws, day_row)
            ot_col = _find_ot_col(ws, day_row)
            break_col = _find_break_col(ws, day_row)
            name_cols = _find_name_cols(ws, day_row)
            column_kinds = _day_column_kinds(ws, day_row + 1, spans)
            for code, rows in _people_blocks(ws, code_col, day_row + 1):
                vi_tri.append(_place(code, "chi-tiet", ws.title, rows, name_cols, code_col))
                name = _read_name(ws, rows[0], name_cols)
                name_cells = [
                    {"sheet": ws.title, "r": rows[0] - 1, "c": col - 1}
                    for col in (name_cols or [])
                ]
                name_cells.append({"sheet": ws.title, "r": rows[0] - 1, "c": code_col - 1})
                per_day: dict[int, tuple[float, str, list[dict]]] = {}
                punches: dict[int, tuple[int | None, int | None]] = {}
                short_days: list[dict] = []
                blanks: dict[int, list[dict]] = {}
                leaves: dict[int, dict] = {}
                numbers: dict[int, list[dict]] = {}
                for day, cols in spans.items():
                    total, overtime = _day_parts(ws, rows, cols)
                    cells = _detail_cells(ws, rows, cols, tinh=True)
                    per_day[day] = (total, ws.title, cells)
                    punches[day] = _day_punch_range(ws, rows, cols)
                    latest = _latest_punch_cell(ws, rows, cols)
                    if latest:
                        seconds, punch_row, punch_col = latest
                        leaves[day] = {
                            "seconds": seconds,
                            "sheet": ws.title,
                            "r": punch_row - 1,
                            "c": punch_col - 1,
                        }
                    slots = _blank_punch_slots(ws, rows, cols, column_kinds.get(day) or {})
                    if slots:
                        blanks[day] = [
                            {"sheet": ws.title, "r": row - 1, "c": col - 1, "tinh": True}
                            for row, col in slots
                        ]
                    hour_cells = _number_cells(ws, rows, cols)
                    if hour_cells:
                        numbers[day] = hour_cells
                    # Ngày thường đủ từ 8 giờ. Ngày công 7 giờ thì đủ từ 7 giờ.
                    full_at = 6.98 if day in ((seven.get(code) or set()) | (child.get(code) or set())) else _FULL_DAY_HOURS
                    if total < full_at and overtime >= 0.02:
                        short_days.append(
                            {
                                "day": day,
                                "ot": overtime,
                                "cells": _detail_cells(ws, rows, cols, tinh=False),
                            }
                        )
                ot_cell = None
                if ot_col:
                    found = _ot_value(ws, rows, ot_col)
                    if found:
                        row, value = found
                        ot_cell = {
                            "value": round(value, 2),
                            "sheet": ws.title,
                            "r": row - 1,
                            "c": ot_col - 1,
                        }
                break_cell = None
                if break_col:
                    break_found = _ot_value(ws, rows, break_col)
                    if break_found:
                        break_row, break_value = break_found
                        break_cell = {
                            "value": round(break_value, 2),
                            "sheet": ws.title,
                            "r": break_row - 1,
                            "c": break_col - 1,
                        }
                prior = detail.get(code)
                if prior:
                    prior["days"].update(per_day)
                    prior["punches"].update(punches)
                    prior["short"].extend(short_days)
                    prior["blanks"].update(blanks)
                    prior["leave"].update(leaves)
                    prior["numbers"].update(numbers)
                    if ot_cell and not prior.get("ot"):
                        prior["ot"] = ot_cell
                    if break_cell and not prior.get("break"):
                        prior["break"] = break_cell
                    if name and not prior.get("name"):
                        prior["name"] = name
                        prior["name_cells"] = name_cells
                else:
                    detail[code] = {
                        "days": per_day,
                        "punches": punches,
                        "ot": ot_cell,
                        "short": short_days,
                        "break": break_cell,
                        "name": name,
                        "name_cells": name_cells,
                        "blanks": blanks,
                        "leave": leaves,
                        "numbers": numbers,
                    }

        mismatches: list[dict] = []
        seen_seven: set[tuple[str, int]] = set()
        seen_child: set[tuple[str, int]] = set()
        for raw_ws in thang.worksheets:
            day_row = _find_day_row(raw_ws)
            if not day_row:
                continue
            shift = _row_shift(raw_ws, (thang_sheets_html or {}).get(raw_ws.title))
            ws = _ShiftedSheet(raw_ws, shift)  # luôn bọc: tận dụng cache max_row/max_column
            day_row -= shift
            code_col = _find_code_col(ws, day_row)
            if not code_col:
                continue
            spans = _day_spans(ws, day_row)
            ot_col = _find_ot_col(ws, day_row)
            break_col = _find_break_col(ws, day_row)
            leave_cols = _find_leave_cols(ws, day_row)
            name_cols = _find_name_cols(ws, day_row)
            for code, rows in _people_blocks(ws, code_col, day_row + 1):
                vi_tri.append(_place(code, "thang", ws.title, rows, name_cols, code_col))
                _append_leave_mismatch(mismatches, ws, rows, spans, leave_cols, code)
                linked_detail = detail.get(code)
                if linked_detail:
                    name_thang = _read_name(ws, rows[0], name_cols)
                    name_chi_tiet = linked_detail.get("name") or ""
                    if name_thang and name_chi_tiet and _name_tokens(name_thang) != _name_tokens(name_chi_tiet):
                        name_cells_thang = [
                            {"sheet": ws.title, "r": rows[0] - 1, "c": col - 1}
                            for col in (name_cols or [])
                        ]
                        name_cells_thang.append({"sheet": ws.title, "r": rows[0] - 1, "c": code_col - 1})
                        _append_name_mismatch(
                            mismatches,
                            code,
                            name_thang,
                            name_chi_tiet,
                            name_cells_thang,
                            linked_detail.get("name_cells") or [],
                        )
                value_row = rows[0]
                if period and code in kham:
                    month_no, year_no = period
                    for day in sorted(kham[code]):
                        cols = spans.get(day)
                        if not cols:
                            continue
                        gia_tri = ws.cell(value_row, cols[0]).value
                        _append_kham_overlap(
                            mismatches,
                            code,
                            day,
                            [
                                {
                                    "sheet": ws.title,
                                    "r": value_row - 1,
                                    "c": cols[0] - 1,
                                    "tinh": True,
                                    "ngay": day,
                                }
                            ],
                            "" if gia_tri is None else str(gia_tri).strip(),
                            f"{day:02d}/{month_no:02d}/{year_no:04d}",
                        )
                if period and code in seven:
                    month_no, year_no = period
                    linked = detail.get(code)
                    for day in sorted(seven[code]):
                        cols = spans.get(day)
                        if not cols:
                            continue
                        seen_seven.add((code, day))
                        month_value = ws.cell(value_row, cols[0]).value
                        detail_total = 0.0
                        detail_cells: list[dict] = []
                        if linked and day in linked["days"]:
                            detail_total, _detail_sheet, detail_cells = linked["days"][day]
                        _append_seven_hours(
                            mismatches,
                            code,
                            day,
                            [
                                {
                                    "sheet": ws.title,
                                    "r": value_row - 1,
                                    "c": cols[0] - 1,
                                    "tinh": True,
                                    "ngay": day,
                                }
                            ],
                            month_value,
                            detail_total,
                            detail_cells,
                            f"{day:02d}/{month_no:02d}/{year_no:04d}",
                        )
                if period and code in child:
                    month_no, year_no = period
                    linked = detail.get(code)
                    for day in sorted(child[code]):
                        cols = spans.get(day)
                        if not cols:
                            continue
                        seen_child.add((code, day))
                        month_value = ws.cell(value_row, cols[0]).value
                        detail_total = 0.0
                        detail_cells: list[dict] = []
                        if linked and day in linked["days"]:
                            detail_total, _detail_sheet, detail_cells = linked["days"][day]
                        _append_child_hours(
                            mismatches,
                            code,
                            day,
                            [
                                {
                                    "sheet": ws.title,
                                    "r": value_row - 1,
                                    "c": cols[0] - 1,
                                    "tinh": True,
                                    "ngay": day,
                                }
                            ],
                            month_value,
                            detail_total,
                            detail_cells,
                            f"{day:02d}/{month_no:02d}/{year_no:04d}",
                        )
                person = detail.get(code)
                per_day = person["days"] if person else {}
                # Ngày khám thai / công 7 giờ (mang thai, nuôi con nhỏ) có quy tắc riêng: bỏ qua mức tối thiểu.
                exempt_days = (kham.get(code) or set()) | (seven.get(code) or set()) | (child.get(code) or set())
                for day, cols in spans.items():
                    if not _day_in_month(period, day):  # vd ngày 31 của tháng 30 ngày
                        continue
                    has_detail = day in per_day
                    if has_detail:
                        total, _detail_sheet, detail_cells = per_day[day]
                    else:
                        total, detail_cells = 0.0, []
                    month_value = ws.cell(value_row, cols[0]).value
                    month_number = _plain_number(month_value)
                    month_is_number = month_number is not None
                    month_hours = round(month_number, 2) if month_number is not None else 0.0
                    month_issue = _month_text_issue(month_value, total)
                    min_hours = None if day in exempt_days else _min_day_hours(period, day)
                    if (
                        month_issue is None
                        and min_hours is not None
                        and month_is_number
                        and month_hours < min_hours - 0.02
                    ):
                        month_issue = "duoi_muc"
                    if not has_detail and month_issue is None and min_hours is None:
                        continue
                    mismatches.append(
                        {
                            "ma_nv": code,
                            "ngay": day,
                            "gio_thang": (
                                _month_text(month_value)
                                if month_issue in ("trong", "chu")
                                else _fmt_hours(month_hours)
                            ),
                            "tong_chi_tiet": _fmt_hours(total) if has_detail else "",
                            "loai": "ngay",
                            "canh_bao_thang": month_issue,
                            "gio_toi_thieu": min_hours,
                            "khong_chi_tiet": not has_detail,
                            "dang_lech": (
                                (has_detail and month_is_number and abs(month_hours - total) >= 0.02)
                                or month_issue is not None
                            ),
                            "thang": [
                                {"sheet": ws.title, "r": value_row - 1, "c": col - 1, "tinh": True}
                                for col in cols
                            ],
                            "chi_tiet": detail_cells,
                        }
                    )
                    if not has_detail:
                        continue
                    _append_blank_cells(mismatches, code, day, person)
                if not person:
                    continue
                if period:
                    month_no, year_no = period
                    _append_saturday_late(
                        mismatches, ws, value_row, spans, code, person, month_no, year_no
                    )
                _append_ot_mismatch(mismatches, ws, rows, spans, ot_col, code, person)
                sheet_break = config_for_sheet(ws.title, configs)
                _append_break_mismatch(
                    mismatches,
                    ws,
                    rows,
                    spans,
                    break_col,
                    code,
                    person,
                    (seven.get(code) or set()) | (child.get(code) or set()),
                    sheet_break,
                    break_configs=configs,
                )
        if period:
            month_no, year_no = period
            for code, person in detail.items():
                for day in sorted(seven.get(code) or ()):
                    if (code, day) in seen_seven or day not in person["days"]:
                        continue
                    total, _detail_sheet, cells = person["days"][day]
                    _append_seven_hours(
                        mismatches,
                        code,
                        day,
                        [],
                        None,
                        total,
                        cells,
                        f"{day:02d}/{month_no:02d}/{year_no:04d}",
                    )
            for code, person in detail.items():
                for day in sorted(child.get(code) or ()):
                    if (code, day) in seen_child or day not in person["days"]:
                        continue
                    total, _detail_sheet, cells = person["days"][day]
                    _append_child_hours(
                        mismatches,
                        code,
                        day,
                        [],
                        None,
                        total,
                        cells,
                        f"{day:02d}/{month_no:02d}/{year_no:04d}",
                    )
        return mismatches, canh_bao, vi_tri
    finally:
        if close_chi:  # chỉ đóng workbook do chính hàm này load
            chi_tiet.close()
        if close_thang:
            thang.close()
