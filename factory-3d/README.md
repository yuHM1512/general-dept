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
