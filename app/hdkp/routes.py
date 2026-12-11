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
    # V1 — bản đầu: 3D tương tác + video flythrough + mặt bằng 2D (file trong static/3d)
    viewer_js: str
    video: str
    poster: str
    plan: str  # mặt bằng 2D (SVG sinh từ cùng layout với 3D)
    # V2 — sa bàn chi tiết: toà 3 tầng + mô phỏng dòng chảy sản xuất (file trong static/3d)
    v2_viewer_js: str = ""
    v2_plan: str = ""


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
        v2_viewer_js="v2/xn2-viewer.js",
        v2_plan="v2/xn2-plan.svg",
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


def _model(slug: str) -> FactoryModel:
    model = next((m for m in FACTORY_MODELS if m.slug == slug), None)
    if model is None:
        raise HTTPException(status_code=404, detail="Không tìm thấy mô hình 3D")
    return model


@router.get("/3d-model/{slug}", response_class=HTMLResponse)
def hdkp_3d_viewer(request: Request, slug: str) -> HTMLResponse:
    """V1: 3D tương tác + video + mặt bằng 2D."""
    model = _model(slug)
    return templates.TemplateResponse(
        "hdkp_3d_viewer.html",
        {
            "request": request,
            "user": _user(request),
            "model": model,
            "js_ver": _static_version(model.viewer_js),
            "video_ver": _static_version(model.video),
            "plan_ver": _static_version(model.plan),
            "has_v2": _exists(model.v2_viewer_js),
        },
    )


@router.get("/3d-model/{slug}/v2", response_class=HTMLResponse)
def hdkp_3d_viewer_v2(request: Request, slug: str) -> HTMLResponse:
    """V2: sa bàn chi tiết (toà 3 tầng) + mô phỏng dòng chảy sản xuất."""
    model = _model(slug)
    if not _exists(model.v2_viewer_js):
        raise HTTPException(status_code=404, detail="Chưa có bản V2 cho mô hình này")
    return templates.TemplateResponse(
        "hdkp_3d_viewer_v2.html",
        {
            "request": request,
            "user": _user(request),
            "model": model,
            "js_ver": _static_version(model.v2_viewer_js),
            "plan_ver": _static_version(model.v2_plan),
        },
    )
