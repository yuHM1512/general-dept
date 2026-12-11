// Sa bàn: toà nhà 3 tầng (XN2 ở tầng 2) và đường nội bộ quanh toà — theo sơ đồ mặt bằng công ty.
// Phía trước (nam): vỉa hè + lối đi bộ có vạch, lòng đường nội bộ nơi container đỗ chờ xuất từ kho thành phẩm tầng 1.
// Không dựng hàng rào/cổng/nhà xe: các khối đó nằm ở chỗ khác trong khuôn viên công ty.
import type { Builder } from "../builder";
import { ANNEX, BUILDING, edges, FRONT, GROUND_Y, LIFT_GOODS, LIFT_MAIN, SITE, WALK_W } from "../layout";

export function buildDiorama(b: Builder) {
  const cx = (SITE.x0 + SITE.x1) / 2;
  const cz = (SITE.z0 + SITE.z1) / 2;
  const W = SITE.x1 - SITE.x0;
  const D = SITE.z1 - SITE.z0;
  // island: asphalt (internal road all around the block) + soil block (cut faces)
  b.box("asphalt", cx, GROUND_Y - 0.05, cz, W, 0.1, D);
  b.box("soil", cx, GROUND_Y - 0.1 - 3.45, cz, W, 6.9, D);

  const e = edges(BUILDING);
  const xa = edges(ANNEX).x1;
  // sidewalk ring around the building (raised kerb)
  const walk = (x0: number, x1: number, z0: number, z1: number) => {
    b.on("concrete", (x0 + x1) / 2, -0.07, (z0 + z1) / 2, x1 - x0, 0.15, z1 - z0);
    b.box("paint", (x0 + x1) / 2, 0.081, (z0 + z1) / 2, x1 - x0 + 0.02, 0.005, z1 - z0 + 0.02, "#c9c6bf");
  };
  const x0 = e.x0 - WALK_W;
  const x1 = xa + WALK_W;
  walk(x0, x1, e.z0 - WALK_W, e.z0); // north
  walk(x0, x0 + WALK_W, e.z0, e.z1); // west
  walk(x1 - WALK_W, x1, e.z0, e.z1); // east
  walk(x0, x1, e.z1, FRONT.walk1); // front: wide pedestrian walk (đường đi bộ)
  walk(LIFT_GOODS.x - LIFT_GOODS.w / 2 - WALK_W, LIFT_GOODS.x + LIFT_GOODS.w / 2 + WALK_W, LIFT_GOODS.z0 - WALK_W, e.z0 - WALK_W);
  // kerb stones
  b.box("wallCap", (x0 + x1) / 2, 0.02, FRONT.walk1, x1 - x0, 0.12, 0.18);

  // pedestrian lane on the front walk: green lane with white edges + walking arrows
  const lz = (FRONT.walk0 + FRONT.walk1) / 2;
  b.box("tint", (x0 + x1) / 2, 0.085, lz, x1 - x0 - 1, 0.004, 1.8, "#5f8f6a");
  for (const s of [-1, 1]) b.box("paint", (x0 + x1) / 2, 0.088, lz + s * 0.95, x1 - x0 - 1, 0.004, 0.1);
  for (let x = x0 + 4; x < x1 - 3; x += 8) {
    b.box("paint", x, 0.09, lz, 0.7, 0.004, 0.12);
    b.box("paint", x + 0.3, 0.09, lz - 0.12, 0.3, 0.004, 0.08);
    b.box("paint", x + 0.3, 0.09, lz + 0.12, 0.3, 0.004, 0.08);
  }

  // road markings: centre line around the block + zebra crossing in front of the main entrance
  const rz = (FRONT.walk1 + FRONT.road1) / 2;
  for (let x = SITE.x0 + 2; x < SITE.x1 - 2; x += 6) b.box("yellow", x, -0.015, FRONT.road1 - 3, 2.8, 0.01, 0.15);
  for (let i = -3; i <= 3; i++) b.box("paint", LIFT_MAIN.x + i * 0.9, -0.015, rz + 1.5, 0.5, 0.01, FRONT.road1 - FRONT.walk1 - 3);
  // container loading bay in front of the finished-goods warehouse (ground floor door at x ≈ 10)
  const bx0 = 1.5;
  const bx1 = 18.5;
  for (const z of [FRONT.walk1 + 0.25, FRONT.walk1 + 3.3]) b.box("yellow", (bx0 + bx1) / 2, -0.015, z, bx1 - bx0, 0.01, 0.15);
  for (const x of [bx0, bx1]) b.box("yellow", x, -0.015, FRONT.walk1 + 1.78, 0.15, 0.01, 3.05);
  b.box("paint", (bx0 + bx1) / 2, -0.015, FRONT.walk1 + 1.78, 3.4, 0.01, 0.5, "#e9c46a");
  // bollards along the kerb either side of the bay
  for (let x = x0 + 1; x < x1; x += 3.5) if (x < bx0 - 0.5 || x > bx1 + 0.5) b.cyl("steel", x, 0.08, FRONT.walk1 - 0.3, 0.06, 0.8);
}
