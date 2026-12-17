"""Cần Postgres: đặt TEST_DATABASE_URL trỏ tới một DB trống dành riêng cho test (test sẽ xoá phiếu trong đó)."""
from __future__ import annotations

import os
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

TEST_URL = os.environ.get("TEST_DATABASE_URL", "")
if TEST_URL:
    os.environ["DATABASE_URL"] = TEST_URL
    os.environ["AVG_SALARY_DATABASE_URL"] = ""  # trống = dùng DATABASE_URL
    os.environ["SMTP_HOST"] = ""          # không bao giờ gửi email thật khi chạy test
    os.environ["CREATE_TABLES_ON_STARTUP"] = "false"

PNG = b"\x89PNG\r\n\x1a\n" + b"0" * 32
PHIEU = {
    "khach_hang": "KH Test", "ho_ten": "Nguyễn A", "don_vi": "XNM2",
    "khu_vuc": "Tổ May 4/2", "chu_de": "5S", "mo_ta": "<b>Hàng để lối đi</b>",
}


@unittest.skipUnless(TEST_URL, "TEST_DATABASE_URL chưa đặt")
class CustomerTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        from sqlmodel import Session

        from app.db import create_db_and_tables, engine
        from app.models import GeneralEmployee

        create_db_and_tables()
        cls.engine = engine
        people = [
            ("AD", "P.KTCN", "", "", "admin"), ("TH", "P.TH", "KSHT", "", "user"), ("G2", "XN2", "", "GĐXN", "user"),
            ("G3", "XN3", "", "GĐXN", "user"), ("KD", "P.KDXNK", "", "Trưởng phòng", "user"),
        ]
        with Session(engine) as session:
            for ma, don_vi, bo_phan, chuc_vu, role in people:
                session.merge(GeneralEmployee(
                    ma_nv=ma, ho_ten=ma, don_vi=don_vi, bo_phan=bo_phan, chuc_vu=chuc_vu, role=role,
                    email=f"{ma.lower()}@example.test",
                ))
            session.commit()

    def setUp(self) -> None:
        from sqlalchemy import delete
        from sqlmodel import Session

        from app.customer import service
        from app.customer.models import CustomerCaiDat, CustomerChuDe, CustomerEmailKhac, CustomerKhuVuc, CustomerNguoiNhan, CustomerPhieu

        with Session(self.engine) as session:
            session.exec(delete(CustomerPhieu))
            session.exec(delete(CustomerNguoiNhan))
            session.exec(delete(CustomerCaiDat))
            session.exec(delete(CustomerChuDe))
            session.exec(delete(CustomerEmailKhac))
            session.exec(delete(CustomerKhuVuc))
            session.commit()
        service.seed_danh_muc(self.engine)
        service._rate_hits.clear()
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        image_dir = patch.object(service, "IMAGE_DIR", Path(tmp.name))
        image_dir.start()
        self.addCleanup(image_dir.stop)

    def client(self, ma_nv: str | None = None):
        from starlette.testclient import TestClient

        from app.main import app

        client = TestClient(app, follow_redirects=False)
        if ma_nv:
            self.assertEqual(client.post("/login", data={"ma_nv": ma_nv}).status_code, 303)
        return client

    def submit(self, files=None, **changes):
        return self.client().post("/customer/phieu", data={**PHIEU, **changes}, files=files)

    def test_public_can_view_but_not_edit(self) -> None:
        self.submit(files=[("images", ("a.png", PNG, "image/png"))])
        guest = self.client()
        self.assertEqual(guest.get("/customer").status_code, 200)
        self.assertEqual(guest.get("/customer/theo-doi").status_code, 200)
        row = guest.get("/api/customer/phieu").json()[0]
        self.assertEqual(row["email_trang_thai"], "")
        self.assertEqual(guest.get(row["hinh_anh"][0]).content, PNG)
        self.assertEqual(guest.get(f"/api/customer/phieu/{row['id']}/anh/khac.png").status_code, 404)
        self.assertEqual(guest.get("/customer/cai-dat").status_code, 303)
        self.assertEqual(guest.get("/api/customer/khach-hang").status_code, 401)
        url = f"/api/customer/phieu/{row['id']}"
        self.assertEqual(guest.patch(f"{url}/trang-thai", json={"trang_thai": "HOAN_THANH"}).status_code, 401)
        self.assertEqual(guest.post(f"{url}/xu-ly", data={"trang_thai": "HOAN_THANH"}).status_code, 401)
        self.assertEqual(guest.delete(url).status_code, 401)

    def test_every_route_is_closed_unless_listed(self) -> None:
        """Route mới mặc định phải đóng với khách; phần cài đặt đóng với cả nhân viên thường."""
        from app.customer.routes import router

        guest_allowed = {
            ("GET", "/customer"), ("GET", "/customer/"), ("POST", "/customer/phieu"), ("GET", "/customer/theo-doi"),
            ("GET", "/api/customer/phieu"), ("GET", "/api/customer/phieu/{phieu_id}/anh/{name}"),
        }
        staff_allowed = {
            ("PATCH", "/api/customer/phieu/{phieu_id}/trang-thai"), ("POST", "/api/customer/phieu/{phieu_id}/xu-ly"),
        }
        valid = {
            "/api/customer/cai-dat": {"json": {"gui_email": True}},
            "/api/customer/khach-hang": {"json": {"ten": "X"}},
            "/api/customer/khach-hang/{khach_hang_id}": {"json": {"active": False}},
            "/api/customer/chu-de": {"json": {"ten": "X"}},
            "/api/customer/chu-de/{chu_de_id}": {"json": {"active": False}},
            "/api/customer/khu-vuc": {"json": {"don_vi": "XNM2", "ten": "X"}},
            "/api/customer/khu-vuc/{khu_vuc_id}": {"json": {"active": False}},
            "/api/customer/email-khac": {"json": {"ten": "X", "email": "x@y.zz", "chu_de": ["5S"], "don_vi": ["XNM2"]}},
            "/api/customer/nguoi-nhan": {"json": {"chu_de": "5S", "don_vi": "XNM2", "ma_nv": "G2", "nhan": True}},
        }
        guest, staff, closed = self.client(), self.client("G2"), 0
        for route in router.routes:
            for method in route.methods - {"HEAD"}:
                key = (method, route.path)
                if key in guest_allowed:
                    continue
                url = route.path.format(phieu_id=1, khach_hang_id=1, chu_de_id=1, email_khac_id=1, khu_vuc_id=1, name="a.png") if "{" in route.path else route.path
                kwargs = valid.get(route.path, {}) if method in {"POST", "PUT", "PATCH"} else {"params": {"chu_de": "5S", "don_vi": "XNM2"}}
                with self.subTest(key):
                    closed += 1
                    self.assertIn(guest.request(method, url, **kwargs).status_code, {303, 401})
                    if key not in staff_allowed:
                        self.assertEqual(staff.request(method, url, **kwargs).status_code, 403)
        self.assertGreaterEqual(closed, 22)

    def test_customer_pages_are_bilingual(self) -> None:
        from app.customer.catalog import DON_VI, DON_VI_THUC_HIEN, TIENG_ANH, TRANG_THAI

        shown = {*TRANG_THAI.values(), *DON_VI_THUC_HIEN, *(k for dv in DON_VI for k in dv.khu_vuc)}
        # Tên riêng / mã, hiển thị nguyên văn
        self.assertEqual(shown - TIENG_ANH.keys(), {"Lab", "Ban Tổng Bảo", *(dv.ten for dv in DON_VI)})
        self.assertEqual(TIENG_ANH["Tổ May 4/2"], "Sewing line 4/2")
        self.assertIn("/ Please select a topic.", self.submit(chu_de="").json()["detail"])
        self.assertIn(" - Tổ May 4/2 - ", self.submit().json()["ma_phieu"])     # mã phiếu giữ tiếng Việt

    def test_submit_numbers_and_validation(self) -> None:
        first, second = self.submit(), self.submit()
        self.assertEqual(first.status_code, 201, first.text)
        self.assertRegex(first.json()["ma_phieu"], r"^5S - \d{6} - XNM2 - Tổ May 4/2 - #1$")
        self.assertTrue(second.json()["ma_phieu"].endswith(" - #2"))
        for bad in ({"khach_hang": " "}, {"ho_ten": ""}, {"don_vi": "X"}, {"khu_vuc": "Tổ May 1/3"}, {"chu_de": ""}):
            self.assertEqual(self.submit(**bad).status_code, 422, bad)
        fake = [("images", ("a.png", b"<script>", "image/png"))]
        self.assertEqual(self.submit(files=fake).status_code, 422)
        too_many = [("images", (f"{i}.png", PNG, "image/png")) for i in range(6)]
        self.assertEqual(self.submit(files=too_many).status_code, 422)
        self.assertEqual(len(self.client("AD").get("/api/customer/phieu").json()), 2)

    def test_sequence_is_per_topic_and_area(self) -> None:
        self.submit()
        for changes in ({"chu_de": "Kỹ thuật"}, {"khu_vuc": "Tổ Cắt"}, {"don_vi": "XNM3", "khu_vuc": "Tổ Cắt"}):
            self.assertTrue(self.submit(**changes).json()["ma_phieu"].endswith(" - #1"), changes)

    def test_admin_manages_customers(self) -> None:
        url = "/api/customer/khach-hang"
        admin = self.client("AD")
        self.assertLessEqual({"DECATHLON", "HANES"}, {r["ten"] for r in admin.get(url).json()})
        row = admin.post(url, json={"ten": "KH MỚI"}).json()
        self.assertEqual(admin.post(url, json={"ten": "kh mới"}).status_code, 409)
        self.assertIn("KH M", self.client().get("/customer").text)
        self.assertEqual(self.client("G2").delete(f"{url}/{row['id']}").status_code, 403)
        self.assertEqual(admin.delete(f"{url}/{row['id']}").status_code, 200)
        self.assertNotIn("KH MỚI", {r["ten"] for r in admin.get(url).json()})

    def test_admin_manages_topics(self) -> None:
        url = "/api/customer/chu-de"
        admin, guest = self.client("AD"), self.client()
        rows = {r["ten"]: r for r in admin.get(url).json()}
        self.assertEqual(list(rows), ["5S", "Kỹ thuật", "Chất lượng", "Chuyền treo"])

        def in_form(ten):
            return f'name="chu_de" value="{ten}"' in guest.get("/customer").text

        # Thêm: hiện ngay trên phiếu, gửi được, cấu hình người nhận được
        new = admin.post(url, json={"ten": " An  toàn ", "ten_en": "Safety"}).json()
        self.assertEqual(new["ten"], "An toàn")
        self.assertEqual(admin.post(url, json={"ten": "AN TOÀN"}).status_code, 409)
        self.assertEqual(admin.post(url, json={"ten": " "}).status_code, 422)
        self.assertEqual(admin.post(url, json={"ten": "x" * 31}).status_code, 422)
        self.assertTrue(in_form("An toàn"))
        self.assertIn("Safety", guest.get("/customer").text)
        nhan = {"chu_de": "An toàn", "don_vi": "XNM2", "ma_nv": "KD", "nhan": True}
        self.assertEqual(admin.put("/api/customer/nguoi-nhan", json=nhan).status_code, 200)

        # Ẩn: mất khỏi phiếu, form mở sẵn cũng không gửi được; sửa tiếng Anh không làm hiện lại
        self.assertTrue(self.submit(chu_de="An toàn").json()["ma_phieu"].startswith("An toàn - "))
        self.assertFalse(admin.patch(f"{url}/{new['id']}", json={"active": False}).json()["active"])
        self.assertEqual(
            admin.patch(f"{url}/{new['id']}", json={"ten_en": "Work safety"}).json(),
            {"id": new["id"], "ten": "An toàn", "ten_en": "Work safety", "active": False},
        )
        self.assertFalse(in_form("An toàn"))
        self.assertIn("no longer available", self.submit(chu_de="An toàn").json()["detail"])
        self.assertIn("Work safety", guest.get("/customer/theo-doi").text)

        # Xoá: chỉ khi chưa có phiếu, kèm cấu hình người nhận của nó
        self.assertEqual(admin.delete(f"{url}/{new['id']}").status_code, 409)
        admin.delete(f"/api/customer/phieu/{admin.get('/api/customer/phieu').json()[0]['id']}")
        self.assertEqual(admin.delete(f"{url}/{new['id']}").status_code, 200)
        admin.post(url, json={"ten": "An toàn"})
        people = admin.get("/api/customer/nguoi-nhan", params={"chu_de": "An toàn", "don_vi": "XNM2"}).json()
        self.assertFalse(next(p for p in people if p["ma_nv"] == "KD")["nhan"])

        # Luôn còn ít nhất một chủ đề trên phiếu
        *others, last = admin.get(url).json()
        for row in others:
            self.assertEqual(admin.patch(f"{url}/{row['id']}", json={"active": False}).status_code, 200)
        self.assertEqual(admin.patch(f"{url}/{last['id']}", json={"active": False}).status_code, 409)
        self.assertEqual(admin.delete(f"{url}/{last['id']}").status_code, 409)

    def test_admin_manages_areas(self) -> None:
        from app.customer.catalog import DON_VI

        url = "/api/customer/khu-vuc"
        admin, guest = self.client("AD"), self.client()

        def areas(don_vi):
            return {r["ten"]: r for r in admin.get(url, params={"don_vi": don_vi}).json()}

        for dv in DON_VI:
            self.assertEqual(tuple(areas(dv.ma)), dv.khu_vuc)

        # Thêm: chỉ thuộc đơn vị đã chọn
        new = admin.post(url, json={"don_vi": "XNM2", "ten": " Phòng  Lab ", "ten_en": "Lab room"}).json()
        self.assertEqual(new["ten"], "Phòng Lab")
        self.assertEqual(admin.post(url, json={"don_vi": "XNM2", "ten": "PHÒNG LAB"}).status_code, 409)
        for bad in ({"don_vi": "X", "ten": "A"}, {"don_vi": "XNM2", "ten": " "}, {"don_vi": "XNM2", "ten": "x" * 61}):
            self.assertEqual(admin.post(url, json=bad).status_code, 422, bad)
        self.assertNotIn("Phòng Lab", areas("XNM3"))
        self.assertIn("Lab room", guest.get("/customer").text)
        self.assertEqual(self.submit(don_vi="XNM3", khu_vuc="Phòng Lab").status_code, 422)
        self.assertIn(" - XNM2 - Phòng Lab - #1", self.submit(khu_vuc="Phòng Lab").json()["ma_phieu"])

        # Cùng tên ở đơn vị khác dùng chung bản dịch; xoá trống thì hết dịch, kể cả tên có sẵn trong catalog
        self.assertEqual(admin.post(url, json={"don_vi": "XNM3", "ten": "Phòng Lab"}).json()["ten_en"], "Lab room")
        admin.patch(f"{url}/{new['id']}", json={"ten_en": "Laboratory"})
        self.assertEqual(areas("XNM3")["Phòng Lab"]["ten_en"], "Laboratory")
        self.assertIn("Laboratory", guest.get("/customer/theo-doi").text)
        admin.patch(f"{url}/{areas('XNM2')['Tổ Cắt']['id']}", json={"ten_en": ""})
        self.assertNotIn("Cutting workshop", guest.get("/customer").text)

        # Ẩn / xoá theo từng đơn vị
        self.assertFalse(admin.patch(f"{url}/{new['id']}", json={"active": False}).json()["active"])
        self.assertEqual(self.submit(khu_vuc="Phòng Lab").status_code, 422)
        self.assertEqual(self.submit(don_vi="XNM3", khu_vuc="Phòng Lab").status_code, 201)
        self.assertEqual(admin.delete(f"{url}/{new['id']}").status_code, 409)       # đã có phiếu
        self.assertEqual(admin.delete(f"{url}/{areas('XNM2')['Tổ May 1/2']['id']}").status_code, 200)
        self.assertNotIn("Tổ May 1/2", areas("XNM2"))

        *others, last = areas("XNV2").values()
        for row in others:
            self.assertEqual(admin.patch(f"{url}/{row['id']}", json={"active": False}).status_code, 200)
        self.assertEqual(admin.patch(f"{url}/{last['id']}", json={"active": False}).status_code, 409)
        self.assertEqual(admin.delete(f"{url}/{last['id']}").status_code, 409)

    def test_extra_recipients(self) -> None:
        url, scope = "/api/customer/email-khac", {"chu_de": "5S", "don_vi": "XNM2"}
        gan = {"chu_de": ["5S"], "don_vi": ["XNM2"]}
        admin = self.client("AD")

        def ticked(**changes):
            rows = admin.get("/api/customer/nguoi-nhan", params={**scope, **changes}).json()
            return {p["email"]: p for p in rows if p["nhan"]}

        self.assertEqual(admin.post(url, json={**gan, "ten": "Khách A", "email": " a@khach.test ", "chuc_vu": "QA"}).status_code, 201)
        self.assertEqual(admin.post(url, json={**gan, "ten": "B", "email": "A@khach.test"}).status_code, 409)
        self.assertEqual(admin.post(url, json={**gan, "ten": "B", "email": "G2@example.test"}).status_code, 409)
        for bad in ("abc", "a@b", "a@b.cc,c@d.ee", "a@b.cc\r\nBcc: c@d.ee", "Tên <a@b.cc>", "ê@b.cc"):
            self.assertEqual(admin.post(url, json={**gan, "ten": "B", "email": bad}).status_code, 422, bad)
        self.assertEqual(admin.post(url, json={**gan, "ten": " ", "email": "b@b.cc"}).status_code, 422)

        # Chỉ tick cho phạm vi đang chọn; phạm vi khác tick riêng
        row = ticked()["a@khach.test"]
        self.assertEqual((row["chuc_vu"], row["dang_nhan"]), ("QA", "XNM2 (5S)"))
        self.assertNotIn("a@khach.test", ticked(don_vi="XNM3"))
        self.assertNotIn("a@khach.test", ticked(chu_de="Kỹ thuật"))
        nhan = {"chu_de": "Kỹ thuật", "don_vi": "XNM3", "ma_nv": row["ma_nv"], "nhan": True}
        self.assertEqual(admin.put("/api/customer/nguoi-nhan", json=nhan).status_code, 200)
        self.assertIn("a@khach.test", ticked(chu_de="Kỹ thuật", don_vi="XNM3"))
        self.assertEqual(admin.put("/api/customer/nguoi-nhan", json={**nhan, "ma_nv": "EMAIL:0"}).status_code, 404)

        sent = []
        admin.put("/api/customer/cai-dat", json={"gui_email": True})
        with patch("app.audit_reminders.smtp_is_configured", return_value=True), \
                patch("app.audit_reminders._send_message", side_effect=sent.append):
            self.submit()
            self.submit(don_vi="XNM3", khu_vuc="Tổ Cắt")
        self.assertIn("a@khach.test", sent[0]["To"])
        self.assertNotIn("a@khach.test", sent[1]["To"])

        self.assertEqual(admin.delete(f"{url}/{row['email_khac_id']}").status_code, 200)
        self.assertNotIn("a@khach.test", ticked())
        self.assertNotIn("a@khach.test", ticked(chu_de="Kỹ thuật", don_vi="XNM3"))

        # Gán nhiều đơn vị, nhiều chủ đề ngay lúc thêm
        for bad in ({"don_vi": []}, {"chu_de": []}, {"don_vi": ["XNM2", "X"]}, {"chu_de": ["5S", "X"]}):
            self.assertEqual(admin.post(url, json={**gan, "ten": "B", "email": "b@b.cc", **bad}).status_code, 422, bad)
        moi = [r["ten"] for r in admin.get("/api/customer/chu-de").json()]
        self.assertEqual(admin.post(url, json={"ten": "B", "email": "b@b.cc", "don_vi": ["XNM2", "XNMDT"], "chu_de": moi}).status_code, 201)
        self.assertEqual(ticked(chu_de="Chuyền treo", don_vi="XNMDT")["b@b.cc"]["dang_nhan"], "XNM2 (mọi chủ đề) · XNM Duy Trung (mọi chủ đề)")
        self.assertNotIn("b@b.cc", ticked(don_vi="XNM3"))

    def test_concurrent_submits_get_distinct_codes(self) -> None:
        with ThreadPoolExecutor(8) as pool:
            codes = [r.json()["ma_phieu"] for r in pool.map(lambda _: self.submit(), range(8))]
        self.assertEqual(len(set(codes)), 8)

    def test_rate_limit(self) -> None:
        from app.customer import service

        with patch.object(service, "_RATE_LIMIT", 2):
            self.assertEqual([self.submit().status_code for _ in range(3)], [201, 201, 429])

    def test_corrective_action_flow(self) -> None:
        self.submit()
        unit, admin = self.client("G2"), self.client("AD")
        phieu_id = unit.get("/api/customer/phieu").json()[0]["id"]
        url = f"/api/customer/phieu/{phieu_id}"

        def status(client, value):
            return client.patch(f"{url}/trang-thai", json={"trang_thai": value}).status_code

        self.assertEqual(status(unit, "DANG_THUC_HIEN"), 422)       # chưa có người thực hiện
        data = {"trang_thai": "DANG_THUC_HIEN", "don_vi_thuc_hien": "P. Tổng hợp", "nguoi_thuc_hien": "B", "thoi_han": "2026-12-20"}
        self.assertEqual(unit.post(f"{url}/xu-ly", data={**data, "don_vi_thuc_hien": "X"}).status_code, 422)
        self.assertEqual(unit.post(f"{url}/xu-ly", data=data).status_code, 200)
        self.assertEqual(status(unit, "HOAN_THANH"), 422)           # chưa có hành động
        data["hanh_dong_phong_ngua"] = "Kẻ lại vạch lối đi"
        saved = unit.post(f"{url}/xu-ly", data=data, files=[("images", ("a.png", PNG, "image/png"))])
        self.assertEqual(saved.status_code, 200, saved.text)
        image = saved.json()["hinh_anh_khac_phuc"][0]
        self.assertEqual(unit.get(image).status_code, 200)

        self.assertEqual(status(unit, "HOAN_THANH"), 200)
        self.assertEqual(status(unit, "DANG_THUC_HIEN"), 409)       # đã khoá
        self.assertEqual(unit.post(f"{url}/xu-ly", data=data).status_code, 409)
        self.assertEqual(status(admin, "DANG_THUC_HIEN"), 200)      # admin mở lại được

        self.assertEqual(unit.post(f"{url}/xu-ly", data=data).json()["hinh_anh_khac_phuc"], [])
        self.assertEqual(unit.get(image).status_code, 404)
        self.assertEqual(unit.delete(url).status_code, 403)
        self.assertEqual(admin.delete(url).status_code, 200)

    def test_email_goes_to_unit_and_ksht(self) -> None:
        sent = []
        admin, url = self.client("AD"), "/api/customer/cai-dat"
        self.assertEqual(self.client("G2").put(url, json={"gui_email": True}).status_code, 403)
        with patch("app.audit_reminders.smtp_is_configured", return_value=True), \
                patch("app.audit_reminders._send_message", side_effect=sent.append):
            self.submit()
        self.assertEqual(sent, [])                                  # mặc định tắt
        self.assertEqual(admin.get("/api/customer/phieu").json()[0]["email_trang_thai"], "TAT")
        self.assertEqual(admin.put(url, json={"gui_email": True}).status_code, 200)
        self.assertEqual(admin.get(url).json(), {"gui_email": True})
        with patch("app.audit_reminders.smtp_is_configured", return_value=True), \
                patch("app.audit_reminders._send_message", side_effect=sent.append):
            self.submit(khach_hang="A\r\nBcc: x@y.z")
        self.assertEqual(sent[0]["To"], "th@example.test, g2@example.test")
        self.assertIsNone(sent[0]["Bcc"])
        self.assertIn("&lt;b&gt;", sent[0].get_body(("html",)).get_content())
        self.assertEqual(self.client("AD").get("/api/customer/phieu").json()[0]["email_trang_thai"], "DA_GUI")
        with patch("app.audit_reminders.smtp_is_configured", return_value=True), \
                patch("app.audit_reminders._send_message", side_effect=OSError("down")):
            self.assertEqual(self.submit().status_code, 201)
        self.assertEqual(self.client("AD").get("/api/customer/phieu").json()[0]["email_trang_thai"], "LOI")


if __name__ == "__main__":
    unittest.main()
