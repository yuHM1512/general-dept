from __future__ import annotations

import unittest
from datetime import date

from app.output_compare.export import build_export_workbook
from app.output_compare.plans import build_plan_cumulative, parent_mono
from app.output_compare.schemas import ExportRequest
from app.output_compare.service import (
    build_compare, extract_style_code, parse_to_tokens, parse_unit_map, visible_units,
)

D1, D2 = date(2026, 8, 10), date(2026, 8, 11)
UNITS = parse_unit_map("XN1-V1:U1,XN2:U2,XN3:U3")


def b8(to, to_qd, ngay, style, sl, xn="U2"):
    return {"xn_quydoi": xn, "to": to, "to_quy_doi": to_qd, "ngay": ngay,
            "ma_hang": f"TMBDES-{style}", "ma_hang_rut_gon": style, "san_luong": sl}


def hl(mono, style, line, ngay, qty, don_vi="XN2"):
    return {"don_vi": don_vi, "mono": mono, "style_no": style, "line_no": line, "ngay_sx": ngay, "qty": qty}


class OutputCompareTests(unittest.TestCase):
    def test_parse_to_tokens(self):
        self.assertEqual(parse_to_tokens("4/2,7/2"), {"4", "7"})
        self.assertEqual(parse_to_tokens("4/2+7/2"), {"4", "7"})
        self.assertEqual(parse_to_tokens("1A/V2,1B/V2"), {"1A", "1B"})
        self.assertEqual(parse_to_tokens("17/DT"), {"17"})

    def test_sums_split_rows_and_keeps_two_styles_as_two_rows(self):
        rows = build_compare(
            [hl("#360263", "360263", 7, D1, 147), hl("#360326 - bản sao 1", "360326", 7, D1, 80)],
            [b8("4/2+7/2", "U2 - L7", D1, "360263", 100), b8("4/2+7/2", "U2 - L7", D1, "360263", 20),
             b8("4/2+7/2", "U2 - L7", D1, "360326", 110)],
            UNITS,
        )
        by_style = {r["ma_hang"]: r for r in rows}
        self.assertEqual(len(rows), 2)
        self.assertEqual(by_style["360263"]["b8_qty"], 120)
        self.assertEqual(by_style["360263"]["diff"], 27)
        self.assertEqual(by_style["360326"]["diff"], -30)

    def test_merged_team_maps_by_line_number(self):
        # Tổ ghép "4/2,7/2" -> U2 - L7; chuyền treo khai LineNo = 4
        rows = build_compare([hl("#A", "111", 4, D1, 50)], [b8("4/2,7/2", "U2 - L7", D1, "111", 50)], UNITS)
        self.assertEqual(rows[0]["to"], "U2 - L7")
        self.assertEqual(rows[0]["diff"], 0)

    def test_one_side_missing_and_non_hanging_teams_excluded(self):
        rows = build_compare(
            [hl("#352847", "352847", 3, D1, 168), hl("#352847", "352847", 3, D2, 156)],
            [b8("3/2,5/2", "U2 - L3", D1, "352847", 165),
             b8("6/2", "U2 - L6", D1, "339716", 525)],  # tổ 6 không chạy chuyền treo
            UNITS,
        )
        self.assertEqual({r["to"] for r in rows}, {"U2 - L3"})
        d2 = [r for r in rows if r["ngay"] == D2.isoformat()][0]
        self.assertIsNone(d2["b8_qty"])
        self.assertIsNone(d2["diff"])

    def test_style_normalisation(self):
        rows = build_compare([hl("#X", "#352847 ", 3, D1, 10)], [b8("3/2", "U2 - L3", D1, "352847", 10)], UNITS)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["diff"], 0)

    def test_team_hint_keeps_team_when_unit_stopped_pushing(self):
        rows = build_compare(
            [], [b8("3/2,5/2", "U2 - L3", D2, "352847", 165), b8("6/2", "U2 - L6", D2, "339716", 525)],
            UNITS, team_hint_rows=[hl("#352847", "352847", 3, D1, 168)],
        )
        self.assertEqual([(r["to"], r["hl_qty"], r["b8_qty"]) for r in rows], [("U2 - L3", None, 165)])

    def test_plan_style_containing_b8_code_is_matched(self):
        # tPlanMaster.StyleNo nhập "PL-26-360326-SS27" thay vì "360326"
        rows = build_compare([hl("PL-26-360326-SS27-002", "PL-26-360326-SS27", 7, D1, 200)],
                             [b8("4/2,7/2", "U2 - L7", D1, "360326", 200)], UNITS)
        self.assertEqual(len(rows), 1)
        self.assertEqual((rows[0]["ma_hang"], rows[0]["diff"]), ("360326", 0))
        self.assertEqual(rows[0]["style_ke_hoach"], ["PL-26-360326-SS27"])

    def test_different_style_same_team_day_is_flagged(self):
        rows = build_compare([hl("PL-26-360263-SS27-001", "360263", 7, D1, 200)],
                             [b8("4/2,7/2", "U2 - L7", D1, "360326", 200)], UNITS)
        by_style = {r["ma_hang"]: r for r in rows}
        self.assertEqual(by_style["360263"]["peer_styles"], ["360326"])
        self.assertEqual(by_style["360326"]["peer_styles"], ["360263"])

    def test_extract_style_code(self):
        self.assertEqual(extract_style_code("PL-26-360326-SS27"), "360326")
        self.assertEqual(extract_style_code("TMBDES-351265"), "351265")
        self.assertEqual(extract_style_code("352847AW26-T2+3"), "352847")
        self.assertEqual(extract_style_code("", "PL-26-329242-SS27-01 - TỔ 1"), "329242")
        self.assertIsNone(extract_style_code("ABC-12345"))
        self.assertIsNone(extract_style_code("111111-222222"))  # 2 mã -> không đoán

    def test_style_code_extracted_even_when_bravo8_has_other_style(self):
        # Bravo8 cùng tổ/ngày chỉ có 360263; chuyền treo ghi "PL-26-360326-SS27" -> hiện mã 360326
        rows = build_compare([hl("PL-26-360326-SS27-002", "PL-26-360326-SS27", 7, D1, 200)],
                             [b8("4/2,7/2", "U2 - L7", D1, "360263", 200)], UNITS)
        by_style = {r["ma_hang"]: r for r in rows}
        self.assertEqual(set(by_style), {"360326", "360263"})
        self.assertEqual(by_style["360326"]["peer_styles"], ["360263"])

    def test_bravo8_full_code_used_when_short_code_missing(self):
        rows = build_compare([hl("#A", "351265", 3, D1, 50)],
                             [{"xn_quydoi": "U2", "to": "3/2", "to_quy_doi": "U2 - L3", "ngay": D1,
                               "ma_hang": "TMBDES-351265", "ma_hang_rut_gon": None, "san_luong": 50}], UNITS)
        self.assertEqual(len(rows), 1)
        self.assertEqual(rows[0]["diff"], 0)


class OutputCompareScopeTests(unittest.TestCase):
    def scope(self, role="user", don_vi="", full="P.TH"):
        return visible_units({"role": role, "don_vi": don_vi}, UNITS, full)

    def test_admin_and_full_access_units_see_all(self):
        self.assertIsNone(self.scope(role="admin", don_vi="XN2"))
        self.assertIsNone(self.scope(role="Admin", don_vi="P.KTCN"))
        self.assertIsNone(self.scope(don_vi="P.TH"))
        self.assertIsNone(self.scope(don_vi="p.th ", full="P.TH, P.KTCN"))

    def test_unit_user_sees_only_own_unit(self):
        self.assertEqual(self.scope(don_vi="XN2"), {"U2"})
        self.assertEqual(self.scope(don_vi="xn3"), {"U3"})
        self.assertEqual(self.scope(don_vi="XN1-V1"), {"U1"})

    def test_other_units_and_anonymous_see_nothing(self):
        self.assertEqual(self.scope(don_vi="XNDT"), set())
        self.assertEqual(self.scope(don_vi=""), set())
        self.assertEqual(self.scope(don_vi="P.TH", full=""), set())
        self.assertEqual(visible_units(None, UNITS, "P.TH"), set())


class OutputCompareExportTests(unittest.TestCase):
    def test_export_workbook_has_status_note_and_numeric_cells(self):
        from io import BytesIO

        from openpyxl import load_workbook

        req = ExportRequest.model_validate({
            "date_from": "2026-11-01", "date_to": "2026-11-30", "filter_note": "XN: U2 · Ngưỡng 3%",
            "rows": [
                {"ngay": "2026-11-05", "xi_nghiep": "U2", "to": "U2 - L7", "ma_hang": "360326",
                 "ma_hang_b8": "TMBDES-360326", "style_ke_hoach": ["PL-26-360326-SS27"],
                 "monos": ["PL-26-360326-SS27-002", "PL-26-360326-SS27-003"],
                 "hl_qty": 210, "b8_qty": 200, "diff": 10, "diff_pct": 5.0,
                 "trang_thai": "Lệch", "nhom_xu_ly": "Kế hoạch ghi sai mã"},
                {"ngay": "2026-11-06", "xi_nghiep": "U2", "to": "U2 - L7", "ma_hang": "360263",
                 "hl_qty": 150, "trang_thai": "Khác mã hàng", "ghi_chu": "B8 ghi: 360326"},
            ],
        })
        ws = load_workbook(BytesIO(build_export_workbook(req))).active
        header = [c.value for c in ws[4]]
        self.assertIn("Trạng thái", header)
        self.assertIn("KH ghi", header)
        first = dict(zip(header, [c.value for c in ws[5]]))
        self.assertEqual(first["Chuyền treo"], 210)
        self.assertEqual(first["KH ghi"], "PL-26-360326-SS27")
        self.assertAlmostEqual(first["%"], 0.05)
        self.assertEqual(first["MONo (chuyền treo)"], "PL-26-360326-SS27-002\nPL-26-360326-SS27-003")
        second = dict(zip(header, [c.value for c in ws[6]]))
        self.assertIsNone(second["Bravo8"])
        self.assertEqual((second["Trạng thái"], second["Ghi chú"]), ("Khác mã hàng", "B8 ghi: 360326"))
        self.assertEqual(ws.auto_filter.ref, "A4:N6")

    def test_export_rejects_too_many_rows(self):
        from pydantic import ValidationError

        row = {"ngay": "2026-11-05", "xi_nghiep": "U2", "to": "U2 - L1", "trang_thai": "Khớp"}
        with self.assertRaises(ValidationError):
            ExportRequest.model_validate({"date_from": "2026-11-01", "date_to": "2026-11-30",
                                          "rows": [row] * 20001})


def b8rc(to_qd, ngay, style, sl, rc, xn="U2", to="7/2"):
    return {**b8(to, to_qd, ngay, style, sl, xn), "ngay_rc": rc}


def days(start, n):
    from datetime import timedelta
    return [start + timedelta(days=i) for i in range(n)]


class OutputComparePlanTests(unittest.TestCase):
    N1, N30 = date(2026, 11, 1), date(2026, 11, 30)

    def plans(self, hl_rows, b8_rows, **kw):
        return build_plan_cumulative(hl_rows, b8_rows, UNITS, kw.pop("df", self.N1), kw.pop("dt", self.N30), **kw)

    def test_parent_mono(self):
        self.assertEqual(parent_mono("#360326 - bản sao 1"), "#360326")
        self.assertEqual(parent_mono("PL-26-360326-SS27-002"), "PL-26-360326-SS27-002")

    def test_copies_merge_into_parent_and_match_b8_plan_by_overlapping_days(self):
        d = days(date(2026, 11, 3), 5)
        hl_rows = [hl("#360326", "360326", 7, x, 100) for x in d] + [hl("#360326 - bản sao 1", "360326", 7, d[0], 20)]
        b8_rows = [b8rc("U2 - L7", x, "360326", 104, d[0]) for x in d]
        [p] = self.plans(hl_rows, b8_rows)
        self.assertEqual((p["ke_hoach_treo"], p["luy_ke_treo"], p["luy_ke_b8"], p["chenh"]), (["#360326"], 520, 520, 0))
        self.assertEqual(p["ghep"], "both")
        self.assertEqual(p["ke_hoach_b8"][0]["ngay_rc"], "2026-11-03")

    def test_same_style_two_plans_split_by_dates(self):
        a, b = days(date(2026, 11, 2), 6), days(date(2026, 11, 20), 6)
        hl_rows = [hl("PL-A-001", "351265", 7, x, 10) for x in a] + [hl("PL-A-002", "351265", 7, x, 30) for x in b]
        b8_rows = [b8rc("U2 - L7", x, "351265", 10, a[0]) for x in a] + [b8rc("U2 - L7", x, "351265", 29, b[0]) for x in b]
        out = self.plans(hl_rows, b8_rows)
        self.assertEqual([(p["ke_hoach_treo"], p["chenh"]) for p in out], [(["PL-A-001"], 0), (["PL-A-002"], 6)])

    def test_single_changeover_day_does_not_link_plans(self):
        a, b = days(date(2026, 11, 2), 6), days(date(2026, 11, 7), 6)   # trùng đúng ngày 07/11
        hl_rows = [hl("PL-A-001", "351265", 7, x, 10) for x in a]
        b8_rows = [b8rc("U2 - L7", x, "351265", 10, b[0]) for x in b]
        self.assertEqual(sorted(p["ghep"] for p in self.plans(hl_rows, b8_rows)), ["only_b8", "only_hl"])

    def test_near_start_pairs_when_no_common_day(self):
        hl_rows = [hl("PL-A-001", "351265", 7, x, 10) for x in days(date(2026, 11, 2), 3)]
        b8_rows = [b8rc("U2 - L7", x, "351265", 10, None) for x in days(date(2026, 11, 6), 3)]
        [p] = self.plans(hl_rows, b8_rows)
        self.assertEqual((p["ghep"], p["chenh"]), ("both_near", 0))

    def test_cumulative_includes_history_before_range_and_flags_truncated_hanging(self):
        b8_rows = [b8rc("U2 - L7", x, "351265", 100, date(2026, 10, 26)) for x in days(date(2026, 10, 26), 10)]
        hl_rows = [hl("PL-A-001", "351265", 7, x, 100) for x in days(date(2026, 11, 2), 3)]
        [p] = self.plans(hl_rows, b8_rows, hl_data_start={"U2": date(2026, 11, 2)})
        self.assertEqual((p["luy_ke_treo"], p["luy_ke_b8"]), (300, 1000))
        self.assertTrue(p["treo_thieu_dau_ky"])
        self.assertEqual((p["tinh_tu"], p["luy_ke_b8_cung_ky"]), ("2026-11-02", 300))
        self.assertEqual(p["chenh_cung_ky"], 0)

    def test_plans_outside_range_and_non_hanging_teams_excluded(self):
        hl_rows = [hl("PL-A-001", "351265", 7, x, 10) for x in days(date(2026, 11, 2), 3)]
        b8_rows = [b8rc("U2 - L7", x, "351265", 10, date(2026, 10, 1)) for x in days(date(2026, 10, 1), 3)]
        b8_rows += [b8rc("U2 - L6", date(2026, 11, 2), "339716", 525, date(2026, 11, 2), to="6/2")]
        out = self.plans(hl_rows, b8_rows)
        self.assertEqual([(p["to"], p["ghep"]) for p in out], [("U2 - L7", "only_hl")])


if __name__ == "__main__":
    unittest.main()


class CmDailyApiTests(unittest.TestCase):
    """GET /api/hanging-output/cm-daily — TV tổng app chuyền treo đọc doanh thu CM (USD)."""

    def setUp(self):
        from unittest.mock import patch

        from app.output_compare import routes

        self.routes = routes
        self.patch = patch
        for p in (patch.object(routes.settings, "hanging_output_api_key", "k"),
                  patch.object(routes.settings, "hanging_unit_map", "XN2:U2,XN3:U3")):
            p.start()
            self.addCleanup(p.stop)

    def get(self, key="k", don_vi="XN2", day=date(2026, 12, 21)):  # noqa: B008
        from types import SimpleNamespace
        return self.routes.hanging_cm_daily(SimpleNamespace(headers={"X-API-Key": key}), don_vi=don_vi, day=day)

    def test_rows_tokens_and_total(self):
        rows = [
            {"to": "6/2", "to_quy_doi": "U2 - L6", "ma_hang": "TMBDES-339716", "ma_hang_rut_gon": "339716",
             "cm_usd": 1442, "san_luong": 300},
            {"to": "2/2,8/2", "to_quy_doi": "U2 - L2", "ma_hang": "TMBDES-353081", "ma_hang_rut_gon": "353081",
             "cm_usd": 1223, "san_luong": 400},
        ]
        with self.patch.object(self.routes, "fetch_cm_daily",
                               return_value=(rows, date(2026, 12, 21), D2)) as f:
            body = self.get()
        f.assert_called_once_with("U2", date(2026, 12, 21))
        self.assertEqual(body["xi_nghiep"], "U2")
        self.assertEqual(body["total_cm_usd"], 2665)
        self.assertEqual(body["latest_date"], "2026-08-11")
        self.assertEqual([r["tokens"] for r in body["rows"]], [["2", "8"], ["6"]])

    def test_empty_day_has_no_total(self):
        with self.patch.object(self.routes, "fetch_cm_daily", return_value=([], date(2026, 12, 21), D1)):
            body = self.get()
        self.assertIsNone(body["total_cm_usd"])
        self.assertEqual(body["rows"], [])

    def test_no_date_returns_latest_day(self):
        with self.patch.object(self.routes, "fetch_cm_daily", return_value=([], D2, D2)) as f:
            body = self.get(day=None)
        f.assert_called_once_with("U2", None)
        self.assertEqual((body["date"], body["latest_date"]), ("2026-08-11", "2026-08-11"))

    def test_requires_key_and_known_unit(self):
        from fastapi import HTTPException
        with self.patch.object(self.routes, "fetch_cm_daily", side_effect=AssertionError("no query")):
            with self.assertRaises(HTTPException) as e:
                self.get(key="sai")
            self.assertEqual(e.exception.status_code, 403)
            with self.assertRaises(HTTPException) as e:
                self.get(don_vi="XN9")
            self.assertEqual(e.exception.status_code, 422)
