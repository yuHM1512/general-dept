# XN2 — Mô hình 3D nhà xưởng + video drone

Three.js (React Three Fiber) dựng mô hình xưởng XN2 theo mặt bằng `XN2 - Mặt bằng.png` và ảnh thực tế;
Remotion ghi lại bằng camera drone thành video MP4. Dùng cho hồ sơ CAP đánh giá khách hàng.

## Chạy

```bash
cd factory-3d
npm install
npm run dev            # Remotion Studio trên trình duyệt: xem, tua timeline từng frame
npm run render         # xuất out/xn2-flythrough.mp4 (1920×1080, 60fps, 60s)
npm run render:draft   # bản nháp 960×540
npm run build:web      # bundle viewer 3D cho portal → ../static/3d/xn2-viewer.js
npm run build:plan     # mặt bằng 2D (SVG) từ layout.ts → ../static/3d/xn2-plan.svg
npm run build:video-web  # nén video cho portal → ../static/3d/xn2-flythrough.mp4
npm run build:assets   # dựng lại mô hình máy may bằng Sculta → src/scene/assets/sewMachine.gen.ts
npx remotion still XN2Flythrough out/f.png --frame=900   # chụp 1 frame
npx remotion still XN2Closeup out/c.png --props='{"view":0}'  # cận cảnh 1 trạm may (view 0 | 1) để soi vật liệu
```

## Sửa gì ở đâu

| Cần làm | File |
|---|---|
| Vị trí/kích thước khu, chuyền, cửa, lối đi (nhập bằng px của bản vẽ) | `src/scene/layout.ts` |
| Đường bay drone, mốc mở mái, phụ đề | `src/scene/timeline.ts` (`DRONE_KEYS`, `CAPTIONS`) |
| Chuyền treo / bệt / máy luân chuyển / hoàn thành – đóng thùng | `src/scene/kit/lines.ts` |
| Kho, phối hàng, văn phòng | `src/scene/kit/areas.ts` |
| Tường, cột, mái, trần, cảnh quan ngoài | `src/scene/kit/building.ts` |
| Màu sắc, vật liệu, màn hình TV | `src/scene/materials.ts` |
| Máy may công nghiệp (mô hình Sculta: thân đúc vát cạnh, bánh đà, giá chỉ…) | `scripts/sculta/sew-machine.mjs` → `npm run build:assets` |
| Bo cạnh khối hộp (bán kính cố định ~1,2 cm theo mét thật) | `src/scene/bevel.ts` |
| Bản đồ phản chiếu "nhà xưởng" (đèn tuýp, cửa sổ, sàn gạch) | `src/scene/environment.ts` |

Kích thước là mô phỏng (1 px bản vẽ ≈ 6 cm → xưởng ≈ 88 × 41 m, trần 4,6 m).
Mọi chi tiết lặp (trạm may, công nhân, đèn…) được gom thành InstancedMesh nên cảnh vẫn nhẹ.
Máy may được dựng bằng [Sculta](https://github.com/wrong-nebula/sculta) (engine 3D viết bằng Rust, chạy WASM)
**chỉ lúc build**: `build:assets` chạy script Sculta-Pipe → GLB → nhúng thành dữ liệu base64 trong
`sewMachine.gen.ts` (có commit). Runtime không cần Sculta; `sculta-3d` (GPL-3.0) chỉ là devDependency.
Camera và móc treo chạy theo số frame (không dùng đồng hồ) → render luôn ổn định, không giật.

## Bản Blender (phiên bản 2 — render Cycles)

Bản web (viewer + video Remotion) giữ nguyên. Bản Blender dựng **cùng mô hình** (xuất từ `world.ts`) rồi render
bằng Blender Cycles: ánh sáng dội thật, vật liệu gạch/kim loại/vải, công nhân là người 3D thật (MakeHuman/MPFB, CC0).
Trên app: tab **Bản Blender** trong `/hdkp/3d-model/xn2` (chỉ hiện khi đã có file trong `static/3d/`).

Yêu cầu: Blender ≥ 4.2 tại `F:/Tools/Blender/blender.exe` (bản portable), extension **MPFB** + gói
`makehuman_system_assets_cc0` giải nén vào thư mục dữ liệu MPFB (`…/extensions/.user/user_default/mpfb/data`).
GPU NVIDIA (OptiX) — RTX 4070 Ti ≈ 3–4 giây/khung, 1.800 khung ≈ 1,5–2 giờ.

```bash
npm run export:blender         # scene.glb + scene.json (camera, ray treo, vị trí công nhân) → out/blender
npm run build:blender-people   # 6 biến thể người (ngồi may / đứng) → out/blender/people.blend
npm run build:blender-scene    # vật liệu, ánh sáng, camera, chuyền chạy, công nhân → out/blender/xn2.blend
npm run render:blender         # PNG → out/blender/frames (chạy lại được, bỏ qua khung đã có)
npm run build:blender-video    # ghép nhãn khu vực + phụ đề (composition XN2Blender) → static/3d/xn2-blender-flythrough.mp4 + ảnh tĩnh
```

File: `blender/make_people.py` (người), `blender/build_scene.py` (cảnh), `blender/render.py` (render GPU),
`src/BlenderVideo.tsx` (overlay), `scripts/blender-stills.mjs` (ảnh tĩnh/poster cho app).

## Bản 3D tương tác — nâng cấp theo three.js (v3)

- **Người thật**: 6 mẫu MakeHuman (CC0) giảm còn ~4.600 tam giác/người, vẽ bằng InstancedMesh, tô màu áo/quần theo từng công nhân,
  thêm mũ trùm tóc + khẩu trang. Sinh lại: `npm run build:blender-people` rồi
  `F:/Tools/Blender/blender.exe -b out/blender/people.blend --python blender/export_people_web.py -- src/scene/assets/people.gen.ts`.
- **GTAO** (three.js `GTAOPass`) trong bộ hậu kỳ: bóng tiếp xúc gầm bàn, chân ghế, góc tường (`src/scene/gtao.ts`);
  web dùng nửa độ phân giải, tắt khi tắt "Chất lượng cao".
- **Bóng đổ bám theo camera** (ý tưởng CSM): vùng bóng của mặt trời co lại khi nhìn gần → bóng sắc nét (`useShadowFit` trong `Scene.tsx`).

## Sa bàn + dòng chảy sản xuất (v4 — tab "3D tương tác")

Trình bày kiểu **sa bàn** (diorama): khu đất cắt thành khối có mặt cắt đất, nền studio tối, nhà xưởng cắt mặt
(tắt mái → tường còn lại phần thấp 1,25 m, thấy bên trong như nhà búp bê). Chỉ bật ở viewer web (`<FactoryWorld diorama>`);
video Remotion và bản Blender vẫn dùng ngoại cảnh cũ.

- **Khu đất** (`src/scene/kit/site.ts`, hằng số `SITE`, `FENCE`, `NORTH_ROAD`… trong `layout.ts`): đường nội bộ phía bắc cho
  xe nhập/xuất, hàng rào, cổng + nhà bảo vệ + cột cờ, nhà xe máy công nhân, bãi ô tô, cây xanh, vạch bến xe trước 2 cửa.
- **Mô phỏng dòng chảy** (`src/scene/sim.ts`, vẽ bởi `FleetView.tsx`): mọi chuyển động là hàm thuần của thời gian `t`
  (dùng được cho cả video sau này). Chu kỳ logistics 170 s:
  xe tải giao BTP → xe nâng đưa vào kho → xe đẩy BTP từ Phối hàng ra đầu chuyền → chuyền treo →
  xe đẩy thành phẩm từ Hoàn thành sang Đóng thùng → băng tải + máy dò kim → xe nâng ra Cửa số 2 → container.
  Thêm người đi lại trên lối đi, ô tô chạy trên đường. Xe chạy ra mép sa bàn bị cắt bằng clipping plane.
  Thêm/sửa tác nhân: viết một "assembly" (dựng bằng `Builder` quanh gốc toạ độ, hướng +x) + hàm `pose(t)` trong `agents()`.
- **Camera điện ảnh** (`web/viewer.tsx`, mảng `SHOTS`): 6 cảnh CAM 01–06 (toàn cảnh, nhập BTP, bám xe BTP, chuyền treo,
  đóng thùng, xuất hàng). "Tự tham quan" tự chuyển cảnh; kéo/cuộn chuột → chế độ tự do, 12 s không thao tác → tour tiếp tục.
  Ở trên cao có hiệu ứng tilt-shift (mô hình thu nhỏ).
- **HUD** nằm trong `templates/hdkp_3d_viewer.html`: logo, đồng hồ ca (1 s thật = 30 s xưởng), tên camera, menu Góc nhìn,
  nút mái/nhãn/chất lượng/tạm dừng/toàn màn hình. Bundle gọi `onShot`, `onTick`, `onChange`.
