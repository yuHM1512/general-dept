"""Cài đặt giờ giải lao theo tên sheet công tháng, lưu bảng cong_giai_lao.

Một sheet có thể có nhiều khung giờ. Mỗi khung là một dòng trong cong_giai_lao.
"""
from __future__ import annotations

import re
import unicodedata
from datetime import date
from pathlib import Path

from sqlalchemy import delete, func
from sqlmodel import Session, select

from app.check_cong.models import CongGiaiLao
from app.mtcl.models import MtclDepartment

DEFAULT_BREAK_PER_DAY = 0.3
_LEGACY_PATH = Path(__file__).resolve().parent.parent.parent / "data" / "check_cong_break_settings.json"
_TIME_RE = re.compile(r"^(\d{1,2})[:hH.](\d{1,2})(?::(\d{1,2}))?$")

# don_vi trên general_employees ↔ department.name
_UNIT_ALIASES = {
    "pth": "ptonghop",
    "phongtonghop": "ptonghop",
    "tyt": "yte",
    "yte": "yte",
    "pkt": "pkt",
    "pktcn": "pktcn",
    "pkdxnk": "pkdxnk",
    "pqlcl": "pqlcl",
}


def parse_time_seconds(value: object) -> int | None:
    """Đổi chuỗi giờ thành số giây trong ngày. Không hợp lệ thì None."""
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        return None
    raw = str(value or "").strip()
    if not raw:
        return None
    match = _TIME_RE.fullmatch(raw)
    if not match:
        return None
    hour = int(match.group(1))
    minute = int(match.group(2))
    second = int(match.group(3) or 0)
    if hour > 23 or minute > 59 or second > 59:
        return None
    return hour * 3600 + minute * 60 + second


def _parse_time(value: object) -> int | None:
    return parse_time_seconds(value)


def _fmt_time(value: object) -> str:
    seconds = _parse_time(value)
    if seconds is None:
        return ""
    hour, rem = divmod(seconds, 3600)
    minute, second = divmod(rem, 60)
    if second:
        return f"{hour:02d}:{minute:02d}:{second:02d}"
    return f"{hour:02d}:{minute:02d}"


def duration_hours(bat_dau: object, ket_thuc: object) -> float | None:
    """(phút kết thúc - phút bắt đầu) / 60."""
    start = _parse_time(bat_dau)
    end = _parse_time(ket_thuc)
    if start is None or end is None or end <= start:
        return None
    phut = (end - start) / 60
    return round((phut / 60) * 10000) / 10000


def _slot_from_item(item: dict) -> dict | None:
    name = str(item.get("sheet_name") or "").strip()
    if not name:
        return None
    bat_dau = _fmt_time(item.get("bat_dau") or item.get("time_start"))
    ket_thuc = _fmt_time(item.get("ket_thuc") or item.get("time_end"))
    computed = duration_hours(bat_dau, ket_thuc)
    try:
        gio = float(item.get("gio", DEFAULT_BREAK_PER_DAY))
    except (TypeError, ValueError):
        gio = DEFAULT_BREAK_PER_DAY
    if computed is not None:
        gio = computed
    if gio < 0:
        gio = 0.0
    return {
        "sheet_name": name,
        "bat_dau": bat_dau,
        "ket_thuc": ket_thuc,
        "gio": round(gio, 4),
    }


def _normalize(items: list[dict] | None) -> list[dict]:
    """Giữ mọi khung giờ của cùng một sheet, đúng thứ tự nhập."""
    grouped: dict[str, list[dict]] = {}
    for item in items or []:
        if not isinstance(item, dict):
            continue
        slot = _slot_from_item(item)
        if slot is None:
            continue
        grouped.setdefault(slot["sheet_name"], []).append(slot)
    cleaned: list[dict] = []
    for name in sorted(grouped, key=str.casefold):
        for index, row in enumerate(grouped[name]):
            row["thu_tu"] = index
            cleaned.append(row)
    return cleaned


def _fold_unit(value: object) -> str:
    raw = str(value or "").strip().casefold()
    if not raw:
        return ""
    normalized = unicodedata.normalize("NFD", raw)
    stripped = "".join(ch for ch in normalized if unicodedata.category(ch) != "Mn")
    return re.sub(r"[^a-z0-9]+", "", stripped)


def _unit_key(value: object) -> str:
    folded = _fold_unit(value)
    return _UNIT_ALIASES.get(folded, folded)


def resolve_id_depart(session: Session, don_vi: object) -> int | None:
    """Map đơn vị người đăng nhập → department.id. Không khớp thì None."""
    key = _unit_key(don_vi)
    if not key:
        return None
    best: tuple[int, int] | None = None
    for row in session.exec(select(MtclDepartment)).all():
        if not row.id:
            continue
        dept_key = _unit_key(row.name)
        if not dept_key:
            continue
        if key == dept_key or key in dept_key or dept_key in key:
            score = 0 if key == dept_key else 1
            if best is None or score < best[0]:
                best = (score, int(row.id))
    return best[1] if best else None


def _rows_to_items(rows: list[CongGiaiLao]) -> list[dict]:
    return _normalize(
        [
            {
                "sheet_name": row.sheet_name or "",
                "bat_dau": row.time_start or "",
                "ket_thuc": row.time_end or "",
            }
            for row in rows
        ]
    )


def _load_legacy_json() -> list[dict]:
    if not _LEGACY_PATH.exists():
        return []
    try:
        import json

        payload = json.loads(_LEGACY_PATH.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return []
    if isinstance(payload, dict):
        return _normalize(payload.get("items"))
    if isinstance(payload, list):
        return _normalize(payload)
    return []


_schema_ready = False


def ensure_break_schema() -> None:
    """Bỏ khóa duy nhất (đơn vị, sheet) và thêm cột thứ tự khung. Chạy được cả khi startup không migrate."""
    global _schema_ready
    if _schema_ready:
        return
    from sqlalchemy import inspect, text

    from app.db import engine

    with engine.begin() as conn:
        insp = inspect(conn)
        if "cong_giai_lao" not in insp.get_table_names():
            return
        cols = {c["name"] for c in insp.get_columns("cong_giai_lao")}
        if "thu_tu" not in cols:
            conn.execute(text("ALTER TABLE cong_giai_lao ADD COLUMN thu_tu INTEGER"))
        conn.execute(text("DROP INDEX IF EXISTS ux_cong_giai_lao_depart_sheet"))
        conn.execute(
            text(
                "CREATE INDEX IF NOT EXISTS ix_cong_giai_lao_depart_sheet "
                "ON cong_giai_lao(id_depart, sheet_name)"
            )
        )
    _schema_ready = True


def _next_ids(session: Session, count: int) -> list[int]:
    current = session.exec(select(func.max(CongGiaiLao.id))).one()
    start = int(current or 0) + 1
    return list(range(start, start + count))


def load_break_settings(session: Session, id_depart: int) -> list[dict]:
    ensure_break_schema()
    rows = list(
        session.exec(
            select(CongGiaiLao)
            .where(CongGiaiLao.id_depart == id_depart)
            .order_by(CongGiaiLao.sheet_name, CongGiaiLao.thu_tu, CongGiaiLao.id)
        ).all()
    )
    if rows:
        return _rows_to_items(rows)
    # Chưa có trong DB: đọc file JSON cũ (nếu còn) chỉ để hiển thị, chưa ghi DB.
    return _load_legacy_json()


def save_break_settings(session: Session, id_depart: int, items: list[dict]) -> list[dict]:
    ensure_break_schema()
    cleaned = _normalize(items)
    session.exec(delete(CongGiaiLao).where(CongGiaiLao.id_depart == id_depart))
    today = date.today()
    ids = _next_ids(session, len(cleaned))
    for index, item in enumerate(cleaned):
        session.add(
            CongGiaiLao(
                id=ids[index],
                id_depart=id_depart,
                sheet_name=item["sheet_name"],
                thu_tu=int(item["thu_tu"]),
                time_start=item["bat_dau"] or None,
                time_end=item["ket_thuc"] or None,
                created_at=today,
                updated_at=today,
            )
        )
    session.commit()
    return cleaned


def config_from_items(items: list[dict]) -> dict[str, dict]:
    """sheet_name → {bat_dau, ket_thuc, gio, khung}. gio là tổng giờ nếu đi qua hết các khung."""
    grouped: dict[str, list[dict]] = {}
    for row in items:
        name = str(row.get("sheet_name") or "").strip()
        if not name:
            continue
        grouped.setdefault(name, []).append(row)
    result: dict[str, dict] = {}
    for name, slots in grouped.items():
        khung = [
            {
                "bat_dau": str(slot.get("bat_dau") or ""),
                "ket_thuc": str(slot.get("ket_thuc") or ""),
                "gio": round(float(slot.get("gio") or 0), 4),
            }
            for slot in slots
        ]
        first = khung[0]
        result[name] = {
            "bat_dau": first["bat_dau"],
            "ket_thuc": first["ket_thuc"],
            "gio": round(sum(slot["gio"] for slot in khung), 4),
            "khung": khung,
        }
    return result


def break_map(session: Session | None = None, id_depart: int | None = None) -> dict[str, float]:
    if session is None or id_depart is None:
        return {}
    source = load_break_settings(session, id_depart)
    totals: dict[str, float] = {}
    for row in source:
        name = row["sheet_name"]
        totals[name] = round(totals.get(name, 0.0) + float(row["gio"]), 4)
    return totals


def break_config_map(
    session: Session | None = None,
    id_depart: int | None = None,
) -> dict[str, dict]:
    """sheet_name → {bat_dau, ket_thuc, gio, khung}."""
    if session is None or id_depart is None:
        return {}
    return config_from_items(load_break_settings(session, id_depart))


def windows_from_config(config: dict | None) -> list[dict]:
    """Mỗi khung: bat_dau, ket_thuc, gio, start/end (giây), timed."""
    source = config or {}
    raw = source.get("khung")
    if not isinstance(raw, list) or not raw:
        raw = [
            {
                "bat_dau": source.get("bat_dau") or "",
                "ket_thuc": source.get("ket_thuc") or "",
                "gio": source.get("gio", DEFAULT_BREAK_PER_DAY),
            }
        ]
    slots: list[dict] = []
    for item in raw:
        if not isinstance(item, dict):
            continue
        try:
            gio = float(item.get("gio", DEFAULT_BREAK_PER_DAY))
        except (TypeError, ValueError):
            gio = DEFAULT_BREAK_PER_DAY
        if gio < 0:
            gio = 0.0
        start = parse_time_seconds(item.get("bat_dau"))
        end = parse_time_seconds(item.get("ket_thuc"))
        slots.append(
            {
                "bat_dau": str(item.get("bat_dau") or ""),
                "ket_thuc": str(item.get("ket_thuc") or ""),
                "gio": round(gio, 4),
                "start": start,
                "end": end,
                "timed": start is not None and end is not None and end > start,
            }
        )
    if not slots:
        slots.append(
            {
                "bat_dau": "",
                "ket_thuc": "",
                "gio": DEFAULT_BREAK_PER_DAY,
                "start": None,
                "end": None,
                "timed": False,
            }
        )
    return slots


def break_day_credit(
    slots: list[dict],
    arrive: int | None,
    leave: int | None,
    *,
    full_day: bool,
    use_punch: bool,
) -> float:
    """Giờ giải lao của một ngày theo giờ vào/ra công chi tiết.

    Quy tắc từng khung đã nhập đủ mốc (use_punch=True):
    - Đi làm trước giờ GL, về trong hoặc sau GL → tính
    - Đi làm trước giờ GL, về trước GL → không tính
    - Đi làm trong giờ GL, về trong hoặc sau GL → tính
    - Đi làm sau giờ GL → không tính
    (cài đặt: arrive < end và leave > start)

    Khung chưa nhập giờ: cộng mức khung khi ngày đủ công.
    Không dùng giờ vào/ra: ngày đủ công được cộng tổng mọi khung.
    """
    if not use_punch:
        if not full_day:
            return 0.0
        return sum(float(slot["gio"]) for slot in slots)
    total = 0.0
    worked = arrive is not None and leave is not None and leave > arrive
    for slot in slots:
        if slot.get("timed"):
            if worked and arrive < int(slot["end"]) and leave > int(slot["start"]):
                total += float(slot["gio"])
        elif full_day:
            total += float(slot["gio"])
    return total


def break_for_sheet(sheet_name: str, mapping: dict[str, float] | None = None) -> float:
    rates = mapping if mapping is not None else {}
    if sheet_name in rates:
        return rates[sheet_name]
    return DEFAULT_BREAK_PER_DAY


def _sheet_key(value: object) -> str:
    """Khóa so khớp tên sheet: bỏ dấu, khoảng trắng, không phân biệt hoa thường (CẮT ≡ CAT)."""
    text = unicodedata.normalize("NFD", str(value or "").strip())
    text = "".join(ch for ch in text if unicodedata.category(ch) != "Mn")
    text = text.replace("đ", "d").replace("Đ", "D")
    return re.sub(r"[^a-z0-9]+", "", text.casefold())


def _lookup_sheet_config(sheet_name: str, configs: dict[str, dict]) -> dict | None:
    if not configs:
        return None
    if sheet_name in configs:
        return configs[sheet_name]
    want = _sheet_key(sheet_name)
    if not want:
        return None
    exact: dict | None = None
    loose_hits: list[tuple[int, dict]] = []
    for name, row in configs.items():
        key = _sheet_key(name)
        if not key:
            continue
        if key == want:
            exact = row
            break
        if (
            key.startswith(want)
            or want.startswith(key)
            or key in want
            or want in key
        ):
            # Ưu tiên tên gần nhất (cat ↔ cat1).
            loose_hits.append((abs(len(key) - len(want)), row))
    if exact is not None:
        return exact
    if not loose_hits:
        return None
    loose_hits.sort(key=lambda item: item[0])
    best_dist = loose_hits[0][0]
    best = [row for dist, row in loose_hits if dist == best_dist]
    return best[0] if len(best) == 1 else best[0]


def config_for_sheet(sheet_name: str, mapping: dict[str, dict] | None = None) -> dict:
    configs = mapping if mapping is not None else {}
    found = _lookup_sheet_config(sheet_name, configs)
    if found:
        if found.get("khung"):
            return found
        gio = float(found.get("gio") or DEFAULT_BREAK_PER_DAY)
        return {
            **found,
            "gio": gio,
            "khung": [
                {
                    "bat_dau": found.get("bat_dau") or "",
                    "ket_thuc": found.get("ket_thuc") or "",
                    "gio": gio,
                }
            ],
        }
    return {
        "bat_dau": "",
        "ket_thuc": "",
        "gio": DEFAULT_BREAK_PER_DAY,
        "khung": [{"bat_dau": "", "ket_thuc": "", "gio": DEFAULT_BREAK_PER_DAY}],
    }
