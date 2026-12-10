"""Routes HTML cho module HĐKP đánh giá (hành động khắc phục cho đánh giá khách hàng)."""
from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

from fastapi import APIRouter, HTTPException, Request
from fastapi.responses import HTMLResponse
from fastapi.templating import Jinja2Templates

BASE_DIR = Path(__file__).resolve().parents[2]
templates = Jinja2Templates(directory=str(BASE_DIR / "templates"))
STATIC_3D = BASE_DIR / "static" / "3d"

router = APIRouter(prefix="/hdkp")


@dataclass(frozen=True)
class FactoryModel:
    slug: str
    name: str
    description: str
    viewer_js: str  # file trong static/3d (bundle three.js build từ factory-3d/)
    video: str
    poster: str
    plan: str  # mặt bằng 2D (SVG sinh từ cùng layout với 3D)
    # Phiên bản Blender (render Cycles từ cùng mô hình): video + ảnh tĩnh chất lượng cao
    blender_video: str = ""
    blender_poster: str = ""
    blender_stills: tuple[tuple[str, str], ...] = ()  # (file trong static/3d, chú thích)


# Danh sách mô hình 3D nhà xưởng — thêm xí nghiệp mới ở đây.
FACTORY_MODELS: list[FactoryModel] = [
    FactoryModel(
        slug="xn2",
        name="Xí nghiệp 2",
        description="Mặt bằng XN2: 6 chuyền treo, 3 khu may bệt, khu hoàn thành – đóng thùng, kho – phối hàng, văn phòng.",
        viewer_js="xn2-viewer.js",
        video="xn2-flythrough.mp4",
        poster="xn2-poster.jpg",
        plan="xn2-plan.svg",
        blender_video="xn2-blender-flythrough.mp4",
        blender_poster="xn2-blender-poster.jpg",
        blender_stills=(
            ("blender/xn2-overview.jpg", "Mặt bằng tổng thể"),
            ("blender/xn2-entrance.jpg", "Lối đi chính"),
            ("blender/xn2-hanger.jpg", "Chuyền treo T4+7"),
            ("blender/xn2-corridor.jpg", "Khu để máy luân chuyển"),
            ("blender/xn2-layout.jpg", "Bố trí sản xuất"),
            ("blender/xn2-exterior.jpg", "Bên ngoài nhà xưởng"),
        ),
    ),
]


def _static_version(filename: str) -> str:
    # Cache-busting theo thời điểm sửa file
    try:
        return str(int((STATIC_3D / filename).stat().st_mtime))
    except FileNotFoundError:
        return "0"


def _user(request: Request) -> dict | None:
    return request.session.get("user")  # type: ignore[attr-defined]


@router.get("", response_class=HTMLResponse)
def hdkp_home(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(
        "hdkp_home.html",
        {"request": request, "user": _user(request), "model_count": len(FACTORY_MODELS)},
    )


@router.get("/3d-model", response_class=HTMLResponse)
def hdkp_3d_models(request: Request) -> HTMLResponse:
    return templates.TemplateResponse(
        "hdkp_3d_models.html",
        {"request": request, "user": _user(request), "models": FACTORY_MODELS},
    )


def _exists(filename: str) -> bool:
    return bool(filename) and (STATIC_3D / filename).is_file()


@router.get("/3d-model/{slug}", response_class=HTMLResponse)
def hdkp_3d_viewer(request: Request, slug: str) -> HTMLResponse:
    model = next((m for m in FACTORY_MODELS if m.slug == slug), None)
    if model is None:
        raise HTTPException(status_code=404, detail="Không tìm thấy mô hình 3D")
    # Bản Blender chỉ hiện khi đã render xong (file có trong static/3d)
    stills = [(f, cap, _static_version(f)) for f, cap in model.blender_stills if _exists(f)]
    has_blender = _exists(model.blender_video) or bool(stills)
    return templates.TemplateResponse(
        "hdkp_3d_viewer.html",
        {
            "request": request,
            "user": _user(request),
            "model": model,
            "js_ver": _static_version(model.viewer_js),
            "video_ver": _static_version(model.video),
            "plan_ver": _static_version(model.plan),
            "has_blender": has_blender,
            "blender_video_ok": _exists(model.blender_video),
            "blender_ver": _static_version(model.blender_video),
            "blender_poster_ok": _exists(model.blender_poster),
            "blender_stills": stills,
        },
    )
