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


@router.get("/3d-model/{slug}", response_class=HTMLResponse)
def hdkp_3d_viewer(request: Request, slug: str) -> HTMLResponse:
    model = next((m for m in FACTORY_MODELS if m.slug == slug), None)
    if model is None:
        raise HTTPException(status_code=404, detail="Không tìm thấy mô hình 3D")
    return templates.TemplateResponse(
        "hdkp_3d_viewer.html",
        {
            "request": request,
            "user": _user(request),
            "model": model,
            "js_ver": _static_version(model.viewer_js),
            "video_ver": _static_version(model.video),
            "plan_ver": _static_version(model.plan),
        },
    )
