// Toà nhà 3 tầng quanh XN2 (sa bàn): tầng 1 (khối đặc, cửa kính, cửa cuốn kho), tầng 3 + mái (mờ dần khi
// tắt mái để lộ XN2), hai sảnh thang hàng: cửa chính (nam, BTP vào) và Cửa số 2 (bắc, thành phẩm xuống kho).
// Hall-local coordinates: XN2 floor = y 0, ground = −FLOOR2_Y.
import type { Builder } from "../builder";
import type { MatKey } from "../materials";
import { ANNEX, BUILDING, edges, FLOOR2_Y, FLOOR3, LIFT_GOODS, LIFT_MAIN, WALL_H, type Rect } from "../layout";

type Box = { x0: number; x1: number; z0: number; z1: number };
const box = (r: Rect): Box => edges(r);

/** Window strips on the 4 faces of a block between y0..y1 (both in hall-local y). */
function bandWindows(b: Builder, e: Box, y0: number, y1: number, glass: MatKey, frame: MatKey, skip: (axis: "x" | "z", u: number, side: number) => boolean = () => false) {
  const h = y1 - y0;
  const yc = (y0 + y1) / 2;
  for (const side of [-1, 1]) {
    const z = side < 0 ? e.z0 : e.z1;
    for (let u = e.x0 + 2.5; u < e.x1 - 2; u += 3.2) {
      if (skip("x", u, side)) continue;
      b.box(glass, u, yc, z + side * 0.03, 2.4, h, 0.06);
      b.box(frame, u, y0 - 0.06, z + side * 0.08, 2.6, 0.08, 0.16);
    }
    const x = side < 0 ? e.x0 : e.x1;
    for (let u = e.z0 + 2.5; u < e.z1 - 2; u += 3.2) {
      if (skip("z", u, side)) continue;
      b.box(glass, x + side * 0.03, yc, u, 0.06, h, 2.4);
      b.box(frame, x + side * 0.08, y0 - 0.06, u, 0.16, 0.08, 2.6);
    }
  }
}

function lobby(b: Builder, L: { x: number; z0: number; z1: number; w: number }, outerSide: 1 | -1, entrance: boolean) {
  const zc = (L.z0 + L.z1) / 2;
  const d = L.z1 - L.z0;
  const x0 = L.x - L.w / 2;
  const x1 = L.x + L.w / 2;
  const zOut = outerSide > 0 ? L.z1 : L.z0; // the face away from the hall
  const T = 0.25;
  // ground floor: solid, glass entrance on the outer face
  b.on("facade", L.x, -FLOOR2_Y, zc, L.w, FLOOR2_Y - 0.03, d);
  if (entrance) {
    b.box("facadeGlass", L.x, -FLOOR2_Y + 1.4, zOut + outerSide * 0.03, 3.2, 2.8, 0.06);
    b.box("steel", L.x, -FLOOR2_Y + 3.05, zOut + outerSide * 0.9, 4.6, 0.12, 1.8);
  }
  b.box("facadeGlass", L.x + 1.9, -FLOOR2_Y + 3.6, zOut + outerSide * 0.03, 0.9, 1.6, 0.06);
  // floor 2 lobby: floor, walls (fade with the hall walls) + low cut walls, two lift doors on the outer wall
  b.on("concrete", L.x, -0.03, zc, L.w, 0.03, d);
  const walls: [number, number, number, number][] = [
    [L.x, zOut - outerSide * (T / 2), L.w, T], // outer
    [x0 + T / 2, zc, T, d], // sides
    [x1 - T / 2, zc, T, d],
  ];
  for (const [x, z, w, dd] of walls) {
    b.on("wallExt", x, 0, z, w, WALL_H, dd);
    b.on("wallCut", x, 0, z, w * (w > 1 ? 1 : 0.92), 1.25, dd * (dd > 1 ? 1 : 0.92));
    b.on("wallCap", x, 1.25, z, w * (w > 1 ? 1 : 0.84), 0.05, dd * (dd > 1 ? 1 : 0.84));
  }
  const zi = zOut - outerSide * (T + 0.03);
  for (const dx of [-1.45, 1.45]) {
    b.on("machineDark", L.x + dx, 0, zi, 1.4, 2.4, 0.05);
    b.on("steel", L.x + dx, 0, zi - outerSide * 0.03, 1.2, 2.2, 0.04);
    b.box("led", L.x + dx, 2.55, zi - outerSide * 0.04, 0.3, 0.08, 0.01);
    b.box("monitor", L.x + dx + 0.85, 1.2, zi - outerSide * 0.04, 0.08, 0.14, 0.02);
  }
  b.shadow(L.x, zc, L.w - 0.4, d - 0.4);
  b.on("roof", L.x, WALL_H, zc, L.w, 0.35, d); // lobby ceiling (fades with the roof)
  // floor 3 + lift overrun (fade)
  b.on("upper", L.x, FLOOR3.y0, zc, L.w, FLOOR3.y1 - FLOOR3.y0 + 1.6, d);
  b.box("upperGlass", L.x, (FLOOR3.y0 + FLOOR3.y1) / 2, zOut + outerSide * 0.03, 1.2, 3.4, 0.06);
}

export function buildStack(b: Builder) {
  for (const r of [BUILDING, ANNEX]) {
    const e = box(r);
    // ground floor block + slab band at the XN2 floor
    b.on("facade", r.x, -FLOOR2_Y, r.z, r.w, FLOOR2_Y - 0.03, r.d);
    b.box("plinth", r.x, -0.25, r.z, r.w + 0.3, 0.32, r.d + 0.3);
    // floor 3 + roof + parapet
    b.on("upper", r.x, FLOOR3.y0, r.z, r.w, FLOOR3.y1 - FLOOR3.y0, r.d);
    b.on("roof", r.x, FLOOR3.y1, r.z, r.w + 0.2, 0.3, r.d + 0.2);
    for (const s of [-1, 1]) {
      b.on("upper", r.x, FLOOR3.y1 + 0.3, s < 0 ? e.z0 : e.z1, r.w + 0.2, 0.9, 0.22);
      b.on("upper", s < 0 ? e.x0 : e.x1, FLOOR3.y1 + 0.3, r.z, 0.22, 0.9, r.d + 0.2);
    }
    const sign = (axis: "x" | "z", u: number, side: number) => r === BUILDING && axis === "x" && side > 0 && Math.abs(u - 4) < 8.5;
    const lift = (axis: "x" | "z", u: number, side: number) =>
      axis === "x" && ((side > 0 && Math.abs(u - LIFT_MAIN.x) < LIFT_MAIN.w / 2 + 1.3) || (side < 0 && Math.abs(u - LIFT_GOODS.x) < LIFT_GOODS.w / 2 + 1.3));
    const annexSide = (axis: "x" | "z", _u: number, side: number) => r === BUILDING && axis === "z" && side > 0 && _u > ANNEX.z - ANNEX.d / 2 - 1 && _u < ANNEX.z + ANNEX.d / 2 + 1;
    bandWindows(b, e, -FLOOR2_Y + 1.1, -FLOOR2_Y + 3.7, "facadeGlass", "plinth", (a, u, s) => lift(a, u, s) || annexSide(a, u, s) || (a === "x" && s > 0 && u > 3 && u < 16));
    bandWindows(b, e, FLOOR3.y0 + 1.1, FLOOR3.y0 + 3.2, "upperGlass", "upper", (a, u, s) => sign(a, u, s) || lift(a, u, s) || annexSide(a, u, s));
  }
  // rooftop plant
  const e = box(BUILDING);
  for (let i = 0; i < 7; i++) b.on("roofUnit", e.x0 + 8 + i * 11.5, FLOOR3.y1 + 0.3, BUILDING.z - 6 + (i % 2) * 7, 2.2, 1.1, 1.6);
  b.on("roofUnit", BUILDING.x + 20, FLOOR3.y1 + 0.3, BUILDING.z + 10, 6, 1.6, 3.2);
  // ground floor loading door of the finished-goods warehouse (container parks in front)
  const z1 = e.z1;
  b.box("steel", 10.2, -FLOOR2_Y + 1.9, z1 + 0.04, 4.4, 3.8, 0.06);
  for (let k = 0; k < 18; k++) b.box("machineDark", 10.2, -FLOOR2_Y + 0.2 + k * 0.2, z1 + 0.08, 4.4, 0.015, 0.02);
  b.box("steel", 10.2, -FLOOR2_Y + 4.1, z1 + 1.1, 6, 0.12, 2.2);
  lobby(b, LIFT_MAIN, 1, true);
  lobby(b, LIFT_GOODS, -1, false);
}
