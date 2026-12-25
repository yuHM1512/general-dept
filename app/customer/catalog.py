"""Danh mục cố định lấy từ sheet "PHIẾU CẬP NHẬT GEMBA (KHÁCH HÀNG)" (tab 3 và 5)."""
from __future__ import annotations

from dataclasses import dataclass


@dataclass(frozen=True)
class DonVi:
    ma: str
    ten: str
    aliases: frozenset[str]        # cách ghi đơn vị này trong general_employees.don_vi
    khu_vuc: tuple[str, ...]        # chỉ để khởi tạo customer_khu_vuc, sau đó admin quản lý ở /customer/cai-dat


def _to_may(names: str) -> tuple[str, ...]:
    return tuple(f"Tổ May {name}" for name in names.split())


_CHO_CAP = "Khu vực chứa phụ liệu và BTP chờ cấp"

DON_VI: tuple[DonVi, ...] = (
    DonVi(
        "XNM1-V1", "XNM1-V1", frozenset({"XNM1-V1", "XN1-V1"}),
        ("Tổ Cắt", *_to_may("1/1 2/1 3/1 4/1 5/1 6/1 7/1"), "Phòng hút ẩm/ dò kim", _CHO_CAP, "Khu vực Bảo trì"),
    ),
    DonVi(
        "XNM2", "XNM2", frozenset({"XNM2", "XN2"}),
        ("Tổ Cắt", *_to_may("1/2 2/2 3/2 4/2 5/2 6/2 7/2 8/2"), "Khu vực hút ẩm/ đóng thùng", _CHO_CAP, "Khu vực Bảo trì"),
    ),
    DonVi(
        "XNM3", "XNM3", frozenset({"XNM3", "XN3"}),
        ("Tổ Cắt", *_to_may("1/3 2/3 3/3 4/3 5/3 6/3 7/3 8/3"), "Tổ hút ẩm/ đóng thùng", _CHO_CAP, "Khu vực Bảo trì"),
    ),
    DonVi(
        "XNV2", "XNV2", frozenset({"XNV2"}),
        ("Tổ Cắt", *_to_may("1 2 4"), "Tổ May mẫu", "Tổ Hoàn thành", "Khu vực Bảo trì"),
    ),
    DonVi(
        "XNMDT", "XNM Duy Trung", frozenset({"XNMDT", "XNDT", "XN Duy Trung", "Duy Trung"}),
        ("Tổ Cắt", *_to_may(" ".join(str(i) for i in range(1, 18))),
         "Kho nguyên phụ liệu", "Kho thành phẩm", "Khu vực Bảo trì"),
    ),
)
DON_VI_BY_MA = {dv.ma: dv for dv in DON_VI}


# Tên chủ đề (cũng là phần đầu của mã phiếu) -> tên tiếng Anh.
# Chỉ dùng khi bảng customer_chu_de còn trống; sau đó admin quản lý ở /customer/cai-dat.
CHU_DE_MAC_DINH = {"5S": "", "Kỹ thuật": "Technical", "Chất lượng": "Quality", "Chuyền treo": "Hanging line"}

# Đơn vị thực hiện hành động khắc phục: toàn công ty, không chỉ xí nghiệp phát sinh vấn đề.
DON_VI_THUC_HIEN = (
    *(dv.ten for dv in DON_VI),
    "P. Tổng hợp", "P. KDXNK", "P. Kế toán", "P. QLCL", "P. KTCN", "P. KTCĐ", "P. QTĐS",
    "Ban cải tiến", "Ban Tổng Bảo", "Lab", "Trạm Y tế",
)

# Chỉ dùng khi bảng customer_khach_hang còn trống; sau đó admin quản lý ở /customer/cai-dat.
KHACH_HANG_MAC_DINH = ("DECATHLON", "HANES")

TRANG_THAI = {
    "CHUA_THUC_HIEN": "Chưa thực hiện",
    "DANG_THUC_HIEN": "Đang thực hiện",
    "HOAN_THANH": "Hoàn thành",
}


# Tên tiếng Anh chỉ để hiển thị cho khách nước ngoài. DB và mã phiếu luôn lưu tên tiếng Việt.
_TIENG_ANH = {
    "Tổ Cắt": "Cutting workshop",
    "Tổ May mẫu": "Sample sewing team",
    "Tổ Hoàn thành": "Finishing team",
    "Phòng hút ẩm/ dò kim": "Dehumidifying & metal detector room",
    "Khu vực hút ẩm/ đóng thùng": "Dehumidifying & packing area",
    "Tổ hút ẩm/ đóng thùng": "Dehumidifying & packing team",
    _CHO_CAP: "Accessories & WIP staging area",
    "Khu vực Bảo trì": "Maintenance area",
    "Kho nguyên phụ liệu": "Fabric & accessories warehouse",
    "Kho thành phẩm": "Finished goods warehouse",
    "Chưa thực hiện": "Not started",
    "Đang thực hiện": "In progress",
    "Hoàn thành": "Completed",
    "P. Tổng hợp": "General Affairs Dept.",
    "P. KDXNK": "Sales & Import-Export Dept.",
    "P. Kế toán": "Accounting Dept.",
    "P. QLCL": "Quality Management Dept.",
    "P. KTCN": "Production Engineering Dept.",
    "P. KTCĐ": "Mechanical & Electrical Dept.",
    "P. QTĐS": "Administration & Welfare Dept.",
    "Ban cải tiến": "Improvement Team",
    "Trạm Y tế": "Medical Station",
}
TIENG_ANH = _TIENG_ANH | {
    ten: ten.replace("Tổ May", "Sewing line")
    for dv in DON_VI for ten in dv.khu_vuc if ten not in _TIENG_ANH
}


def don_vi_of(raw: str | None) -> str | None:
    """Đổi general_employees.don_vi sang mã đơn vị của module; None nếu không phải xí nghiệp."""
    value = (raw or "").strip()
    return next((dv.ma for dv in DON_VI if value in dv.aliases), None)
