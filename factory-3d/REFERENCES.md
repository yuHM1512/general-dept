# Tham khảo hình ảnh và tạo mô hình 3D (.glb)

Dùng để tạo các mô hình "hero" (camera bay sát) bằng công cụ image/text-to-3D (Meshy, Tripo, Hunyuan3D).
Cách làm: mở link → lưu 1–2 ảnh sản phẩm rõ nét (nền trắng, góc 3/4) → đưa vào công cụ cùng prompt bên dưới.
Lưu ý: chỉ dùng làm tham khảo hình dáng; **xoá/không tạo logo thương hiệu** trên mô hình.

## Link tham khảo

**Máy 1 kim (lockstitch)**
- JUKI DDL-9000C — https://juki.com/ddl-9000c-series · catalog: https://www.juki.co.jp/industrial_e/download_e/catalog_e/ddl9000c.pdf
- JUKI dòng 1 kim — https://www.juki.co.jp/industrial_e/products_e/apparel_e/1needle_lock_e/
- Brother NEXIO S-7300A — https://industrialsewingmachine.global.brother/lock/s7300a/index.aspx
- JACK A4F / A5E (catalog) — https://pdf.directindustry.com/pdf/jack/power-saving-direct-drive/4600353-1072297.html
- Catalog tổng hợp JUKI 2024 — https://www.juki.co.jp/industrial_e/products_e/pdf/2024_general_apparel_e.pdf

**Máy vắt sổ (overlock)**
- JUKI MO-6800S — https://www.directindustry.com/prod/juki-industrial-sewing-machine/product-173840-1748128.html
- JUKI overlock / safety stitch — https://www.juki.co.jp/industrial_e/products_e/apparel_e/overlock_e

**Hệ thống chuyền treo (hanger system)**
- Eton Systems (UPS / Opta) — https://apparelresources.com/technology-news/manufacturing-tech/story-eton-systems
- INA Intelligent hanger system — https://apparelresources.com/technology-news/manufacturing-tech/customized-hanger-systems-from-ina/
- INA (bài giới thiệu mới) — https://www.apparelviews.com/latest-intelligent-hanger-system-by-ina
- Ảnh thực tế tốt nhất vẫn là ảnh xưởng XN2 (hệ thống đang dùng in chữ "MUSTA" trên khung):
  `D:\Data Analyst\Tools\hanging_line_factory_XN2\templates\3d-image\factory_image_1.jpg`, `_2.jpg`, `_3.jpg`

## Prompt (dán thêm khối Technical vào cuối mỗi prompt)

```
Technical: single object, no ground plane, no background, real-world scale in meters,
Y-up, origin at the floor center of the object, PBR textures 1024px, no brand logos, export GLB.
```

1. **Máy 1 kim + bàn** (≤ 2.000 tam giác) — tham khảo JUKI DDL-9000C / Brother S-7300A / JACK A4F
```
Industrial single-needle direct-drive lockstitch sewing machine mounted on a garment-factory work table.
White/cream machine head with curved arm, small color control panel on the arm, hand wheel on the right,
needle bar and presser foot, LED lamp under the arm, thread stand with 2 spools at the rear right.
White laminate tabletop 1.2 m x 0.6 m at 0.75 m height, grey steel legs, black control box under the table,
foot pedal. Clean, realistic. Low-poly game-ready asset, max 2,000 triangles.
```
2. **Máy vắt sổ** (≤ 1.500) — tham khảo JUKI MO-6800S
```
Industrial overlock serger sewing machine on a white work table, compact cream-colored machine body,
4 thread cones on a vertical thread stand, chip catcher box, black motor under table.
Low-poly game-ready asset, max 1,500 triangles.
```
3. **Công nhân ngồi may** (≤ 3.000) — ảnh: `factory_image_1.jpg`, `factory_image_2.jpg`
```
Vietnamese female garment factory worker seated on a low white wooden stool, sewing posture:
torso leaning slightly forward, both forearms reaching forward onto a table at 0.75 m height, looking down.
White short-sleeve polo shirt, dark jeans, blue cloth cap covering hair, white face mask.
Stylized-realistic, stool included, no table. Static pose, no rig. Low-poly, max 3,000 triangles.
```
4. **Công nhân đứng** (≤ 3.000)
```
Vietnamese female garment factory worker standing, hands forward as if folding a garment on a table.
White polo shirt, dark trousers, light-yellow cloth cap, white face mask. Static pose, no rig.
Low-poly, max 3,000 triangles.
```
5. **Móc treo + bán thành phẩm** (≤ 600) — ảnh: móc hồng trong `factory_image_1.jpg`
```
Garment hanging-system carrier: pink plastic clamp hanger about 35 cm wide with a metal hook on top,
holding a bundle of cut fabric pieces of a dark navy jacket (front panel and sleeves) hanging below,
total height about 0.8 m. Realistic fabric folds. Low-poly, max 600 triangles.
```
6. **Trạm chuyền treo** (≤ 4.000) — tham khảo Eton / INA + ảnh XN2
```
One workstation module of an automated overhead hanger system in a garment factory:
silver anodized aluminum frame 2.6 m tall, two parallel overhead rails at 2.2 m with a branch rail
curving down to the station, small white station number board with red top stripe, small control
terminal with keypad and RFID reader on a vertical post. No table, no people. Low-poly, max 4,000 triangles.
```
7. **Xe BTP** (≤ 1.500) — ảnh: `factory_image_5.jpg`
```
Garment factory work-in-progress trolley: stainless steel frame 1.25 x 0.65 x 1.1 m, three shelves,
one white side panel with a small dark-blue label plate, 4 black caster wheels,
stacks of folded dark and khaki fabric pieces. Low-poly, max 1,500 triangles.
```
8. **Đầu chuyền: tủ + TV** (≤ 1.500) — ảnh: `factory_image_1.jpg`
```
Production line head station: white 2-door metal cabinet 0.9 m tall with a monitor on top,
next to a steel pole holding a 55-inch TV at 2.5 m height (screen dark blue),
plus a small steel cart with blue plastic baskets. Low-poly, max 1,500 triangles.
```

Ưu tiên nếu chỉ làm được ít: **1, 3, 5, 6**.

## Khi có file

Chép vào `factory-3d/public/models/` với tên: `1-sewing-machine.glb`, `2-overlock.glb`, `3-worker-seated.glb`,
`4-worker-standing.glb`, `5-hanger.glb`, `6-hanger-station.glb`, `7-btp-trolley.glb`, `8-line-head.glb`.
Claude sẽ chuẩn hoá tỉ lệ, gắn vào cảnh dưới dạng InstancedMesh và thay khối dựng sẵn tương ứng.
