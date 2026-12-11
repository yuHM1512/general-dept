// Sa bàn: khu đất XN2 trình bày như một khối đất cắt (diorama) — cỏ, mặt cắt đất, đường nội bộ,
// hàng rào, cổng + nhà bảo vệ, cột cờ, nhà xe máy công nhân, bãi ô tô, cây xanh, vạch bến xe.
import type { Builder } from "../builder";
import {
  BUILDING,
  DOORS_SOUTH,
  DOCK_IN_X,
  DOCK_OUT_X,
  edges,
  FENCE,
  GATE_X,
  GROUND_Y,
  NORTH_ROAD,
  SITE,
  SOUTH_ROAD,
  WEST_ROAD,
  X,
} from "../layout";

type Rnd = () => number;

const BIKE_COLORS = ["#b3262b", "#1d1f23", "#e9e9e6", "#2c4f8f", "#7b8188", "#3a3d42", "#8d1f2a", "#c9c3b6"];
const CAR_COLORS = ["#e8e8e5", "#1f2226", "#8e959c", "#5d0f17", "#24406d", "#c7c9cb"];

export function buildDiorama(b: Builder, rnd: Rnd) {
  const cx = (SITE.x0 + SITE.x1) / 2;
  const cz = (SITE.z0 + SITE.z1) / 2;
  const W = SITE.x1 - SITE.x0;
  const D = SITE.z1 - SITE.z0;
  // island: grass top + soil block (cut faces)
  b.box("grass", cx, GROUND_Y - 0.05, cz, W, 0.1, D);
  b.box("soil", cx, GROUND_Y - 0.1 - 3.45, cz, W, 6.9, D);
  // concrete yard inside the fence
  b.box("concrete", (FENCE.x0 + FENCE.x1) / 2, -0.06, (FENCE.z0 + FENCE.z1) / 2, FENCE.x1 - FENCE.x0, 0.04, FENCE.z1 - FENCE.z0);

  // roads (clipped to the island) + markings
  const road = (x: number, z: number, w: number, d: number) => b.box("asphalt", x, -0.05, z, w, 0.05, d);
  road(WEST_ROAD.x, cz, WEST_ROAD.w, D);
  road(cx, SOUTH_ROAD.z, W, SOUTH_ROAD.w);
  const nr0 = WEST_ROAD.x;
  road((nr0 + SITE.x1) / 2, NORTH_ROAD.z, SITE.x1 - nr0, NORTH_ROAD.w);
  for (let x = SITE.x0 + 2; x < SITE.x1 - 2; x += 6) b.box("yellow", x, -0.022, SOUTH_ROAD.z, 2.8, 0.01, 0.15);
  for (let z = SITE.z0 + 2; z < SITE.z1 - 2; z += 6) {
    if (Math.abs(z - NORTH_ROAD.z) < 6 || Math.abs(z - SOUTH_ROAD.z) < 6) continue;
    b.box("yellow", WEST_ROAD.x, -0.022, z, 0.15, 0.01, 2.8);
  }
  for (let x = nr0 + 8; x < SITE.x1 - 2; x += 5) b.box("paint", x, -0.022, NORTH_ROAD.z, 2.4, 0.01, 0.14);
  for (const s of [-1, 1]) {
    b.box("paint", cx, -0.022, SOUTH_ROAD.z + s * (SOUTH_ROAD.w / 2 - 0.4), W, 0.01, 0.12);
    b.box("paint", (nr0 + WEST_ROAD.w / 2 + SITE.x1) / 2, -0.022, NORTH_ROAD.z + s * (NORTH_ROAD.w / 2 - 0.35), SITE.x1 - nr0 - WEST_ROAD.w / 2, 0.01, 0.12);
  }
  // pedestrian crossing at the main gate
  for (let i = -3; i <= 3; i++) b.box("paint", GATE_X + i * 0.9, -0.022, SOUTH_ROAD.z, 0.5, 0.01, SOUTH_ROAD.w - 1.6);

  // loading bays on the north apron: yellow bay lines + stop line in front of the two dock doors
  const z0 = edges(BUILDING).z0;
  const zr = NORTH_ROAD.z + NORTH_ROAD.w / 2;
  for (const dx of [DOCK_IN_X, DOCK_OUT_X]) {
    for (const s of [-1, 1]) b.box("yellow", dx + s * 2.2, -0.02, (z0 + zr) / 2, 0.14, 0.01, z0 - zr);
    b.box("yellow", dx, -0.02, zr - 0.35, 4.54, 0.01, 0.14);
    for (let k = -1; k <= 1; k++) b.box("yellow", dx + k * 1.2, -0.02, (z0 + zr) / 2 - 0.2, 0.5, 0.01, 0.12);
  }

  fence(b);
  gate(b);
  bikeShed(b, rnd);
  carPark(b, rnd);
  trees(b, rnd);
}

function fence(b: Builder) {
  const H = 1.9;
  const run = (axis: "x" | "z", fixed: number, from: number, to: number, gaps: [number, number][]) => {
    const seg = (a: number, c: number) => {
      if (c - a < 0.5) return;
      const n = Math.max(1, Math.round((c - a) / 2.5));
      for (let i = 0; i <= n; i++) {
        const u = a + ((c - a) * i) / n;
        if (axis === "x") b.on("steel", u, -0.04, fixed, 0.07, H, 0.07);
        else b.on("steel", fixed, -0.04, u, 0.07, H, 0.07);
      }
      for (const y of [0.25, 1.0, 1.75]) {
        if (axis === "x") b.box("steel", (a + c) / 2, y, fixed, c - a, 0.04, 0.03);
        else b.box("steel", fixed, y, (a + c) / 2, 0.03, 0.04, c - a);
      }
      // low concrete base
      if (axis === "x") b.box("plinth", (a + c) / 2, 0.0, fixed, c - a, 0.16, 0.2);
      else b.box("plinth", fixed, 0.0, (a + c) / 2, 0.2, 0.16, c - a);
    };
    let cur = from;
    for (const [ga, gb] of [...gaps].sort((p, q) => p[0] - q[0])) {
      seg(cur, ga);
      cur = gb;
    }
    seg(cur, to);
  };
  const roadGap: [number, number] = [NORTH_ROAD.z - NORTH_ROAD.w / 2 - 0.3, NORTH_ROAD.z + NORTH_ROAD.w / 2 + 0.3];
  run("x", FENCE.z1, FENCE.x0, FENCE.x1, [[GATE_X - 5, GATE_X + 5]]);
  run("x", FENCE.z0, FENCE.x0, FENCE.x1, []);
  run("z", FENCE.x0, FENCE.z0, FENCE.z1, [roadGap]);
  run("z", FENCE.x1, FENCE.z0, FENCE.z1, [roadGap]);
  // short driveway from the south road to the gate
  b.box("concrete", GATE_X, -0.055, (FENCE.z1 + SOUTH_ROAD.z - SOUTH_ROAD.w / 2) / 2, 10, 0.04, SOUTH_ROAD.z - SOUTH_ROAD.w / 2 - FENCE.z1 + 0.2);
}

function gate(b: Builder) {
  const z = FENCE.z1;
  // pillars + sliding gate (half open)
  for (const s of [-1, 1]) {
    b.on("column", GATE_X + s * 5.2, -0.04, z, 0.6, 2.4, 0.6);
    b.on("wallCap", GATE_X + s * 5.2, 2.36, z, 0.72, 0.12, 0.72);
  }
  b.on("steel", GATE_X - 7.5, 0.05, z - 0.35, 5.0, 0.06, 0.05);
  b.on("steel", GATE_X - 7.5, 1.6, z - 0.35, 5.0, 0.06, 0.05);
  for (let i = 0; i < 18; i++) b.on("steel", GATE_X - 9.9 + i * 0.28, 0.05, z - 0.35, 0.035, 1.6, 0.035);
  // guard house
  const gx = GATE_X + 8.5;
  const gz = z - 2.6;
  b.shadow(gx, gz, 4, 3.6);
  b.on("wallCut", gx, -0.04, gz, 3.2, 2.7, 2.8);
  b.on("roof", gx, 2.66, gz, 3.9, 0.18, 3.5);
  b.box("glass", gx - 1.62, 1.6, gz, 0.05, 1.0, 2.0);
  b.box("glass", gx, 1.6, gz + 1.42, 2.2, 1.0, 0.05);
  b.box("trim", gx + 0.9, 1.05, gz + 1.42, 0.9, 2.1, 0.06);
  // barrier arm
  b.on("machineDark", GATE_X + 4.4, -0.04, z + 0.8, 0.35, 1.0, 0.35);
  b.box("boardRed", GATE_X + 1.6, 0.92, z + 0.8, 5.4, 0.08, 0.08);
  // flag poles
  for (let i = 0; i < 3; i++) {
    const fx = GATE_X - 14 + i * 2.2;
    const fz = z - 3;
    b.cyl("steel", fx, -0.04, fz, 0.05, 8);
    b.box("tint", fx + 0.75, 7.35, fz, 1.5, 1.0, 0.02, i === 1 ? "#d22b2b" : i === 0 ? "#c8202a" : "#1f4f9c");
    if (i < 2) b.box("tint", fx + 0.75, 7.35, fz + 0.012, 0.36, 0.36, 0.01, "#f2d230");
  }
  b.box("plinth", GATE_X - 11.8, -0.02, z - 3, 7.4, 0.12, 1.6);
}

/** Nhà xe máy công nhân (south-west yard): canopy + two rows of motorbikes. */
function bikeShed(b: Builder, rnd: Rnd) {
  const x0 = FENCE.x0 + 2.5;
  const x1 = GATE_X - 16.5;
  const zc = (edges(BUILDING).z1 + FENCE.z1) / 2 + 0.8;
  const depth = 9;
  const len = x1 - x0;
  const xm = (x0 + x1) / 2;
  b.shadow(xm, zc, len + 1, depth + 1);
  for (let x = x0; x <= x1 + 0.01; x += len / Math.round(len / 4)) {
    for (const s of [-1, 1]) b.on("steel", x, -0.04, zc + s * (depth / 2 - 0.3), 0.1, 2.55 + (s > 0 ? 0 : 0.35), 0.1);
  }
  b.box("canopy", xm, 2.75, zc, len + 0.8, 0.08, depth + 0.6, undefined, 0);
  b.box("steel", xm, 2.66, zc - depth / 2 + 0.3, len, 0.12, 0.08);
  b.box("steel", xm, 2.66, zc + depth / 2 - 0.3, len, 0.12, 0.08);
  for (const rz of [zc - 2.1, zc + 2.1]) {
    const facing = rz < zc ? -1 : 1;
    for (let x = x0 + 0.6; x < x1 - 0.4; x += 0.78) {
      if (rnd() < 0.12) continue;
      bike(b, x + (rnd() - 0.5) * 0.1, rz, facing, BIKE_COLORS[Math.floor(rnd() * BIKE_COLORS.length)], rnd);
    }
  }
}

function bike(b: Builder, x: number, z: number, f: number, color: string, rnd: Rnd) {
  const ry = (rnd() - 0.5) * 0.12;
  b.cylX("tire", x, 0.27, z + f * 0.62, 0.27, 0.09);
  b.cylX("tire", x, 0.27, z - f * 0.62, 0.27, 0.09);
  b.box("tint", x, 0.52, z, 0.32, 0.34, 1.05, color, ry); // body / leg shield
  b.box("tint", x, 0.78, z - f * 0.12, 0.26, 0.12, 0.62, "#1c1d20", ry); // seat
  b.box("tint", x, 0.6, z + f * 0.6, 0.22, 0.5, 0.18, color, ry); // front fork cover
  b.box("steel", x, 1.0, z + f * 0.55, 0.62, 0.04, 0.05); // handlebar
  b.box("tint", x, 0.94, z + f * 0.66, 0.16, 0.1, 0.08, "#e9e5d8"); // headlight
}

/** Bãi ô tô (south-east yard). */
function carPark(b: Builder, rnd: Rnd) {
  const x0 = GATE_X + 14;
  const x1 = FENCE.x1 - 3;
  const zc = (edges(BUILDING).z1 + FENCE.z1) / 2 + 0.6;
  for (let x = x0; x <= x1 + 0.01; x += 2.8) b.box("paint", x, -0.02, zc, 0.12, 0.01, 5.2);
  b.box("paint", (x0 + x1) / 2, -0.02, zc - 2.6, x1 - x0, 0.01, 0.12);
  for (let x = x0 + 1.4; x < x1; x += 2.8) {
    if (rnd() < 0.35) continue;
    car(b, x, zc + 0.1, CAR_COLORS[Math.floor(rnd() * CAR_COLORS.length)]);
  }
}

export function car(b: Builder, x: number, z: number, color: string) {
  b.shadow(x, z, 2.3, 5.0);
  for (const s of [-1, 1]) for (const e of [-1.35, 1.35]) b.cylX("tire", x + s * 0.78, 0.32, z + e, 0.32, 0.22);
  b.box("vehicle", x, 0.62, z, 1.78, 0.62, 4.4, color);
  b.box("vehicle", x, 1.12, z + 0.25, 1.6, 0.44, 2.3, color);
  b.box("carGlass", x, 1.12, z + 0.25, 1.62, 0.34, 2.1);
  for (const s of [-1, 1]) b.box("led", x + s * 0.6, 0.72, z - 2.21, 0.3, 0.1, 0.02);
}

function trees(b: Builder, rnd: Rnd) {
  const tree = (x: number, z: number) => {
    const s = 0.8 + rnd() * 0.55;
    b.cyl("trunk", x, -0.05, z, 0.16 * s, 2.4 * s);
    const leaf = rnd() < 0.5 ? "leaf" : "leaf2";
    b.sph(leaf, x, 3.1 * s, z, 1.6 * s, undefined, 0.85);
    b.sph(leaf, x + 0.8 * s, 2.6 * s, z + 0.3 * s, 1.1 * s, undefined, 0.85);
    b.sph(rnd() < 0.5 ? "leaf" : "leaf2", x - 0.6 * s, 2.7 * s, z - 0.5 * s, 1.15 * s, undefined, 0.85);
    b.shadow(x, z, 3.4 * s, 3.4 * s);
  };
  const shrub = (x: number, z: number) => b.sph(rnd() < 0.5 ? "leaf" : "leaf2", x, 0.25, z, 0.55 + rnd() * 0.3, undefined, 0.75);
  // south verge beyond the public road
  for (let x = SITE.x0 + 4; x < SITE.x1 - 3; x += 7 + rnd() * 4) tree(x, SOUTH_ROAD.z + 8 + rnd() * 8);
  // west strip beyond the public road
  for (let z = SITE.z0 + 4; z < SITE.z1 - 3; z += 7 + rnd() * 4) {
    if (Math.abs(z - SOUTH_ROAD.z) < 7) continue;
    tree(WEST_ROAD.x - 9 - rnd() * 10, z);
  }
  // between the west road and the fence
  for (let z = FENCE.z0 + 2; z < FENCE.z1 - 2; z += 6 + rnd() * 3) {
    if (Math.abs(z - NORTH_ROAD.z) < 6) continue;
    tree((WEST_ROAD.x + WEST_ROAD.w / 2 + FENCE.x0) / 2, z);
  }
  // north strip behind the fence
  for (let x = FENCE.x0 + 3; x < SITE.x1 - 3; x += 6 + rnd() * 4) tree(x, FENCE.z0 - 3.5 - rnd() * 6);
  // east strip
  for (let z = FENCE.z0 + 2; z < SITE.z1 - 3; z += 6 + rnd() * 4) {
    if (Math.abs(z - NORTH_ROAD.z) < 6 || Math.abs(z - SOUTH_ROAD.z) < 7) continue;
    tree(FENCE.x1 + 4 + rnd() * 16, z);
  }
  // hedge along the inside of the south fence + by the gate
  for (let x = FENCE.x0 + 1.5; x < FENCE.x1 - 1; x += 1.1) {
    if (Math.abs(x - GATE_X) < 12) continue;
    shrub(x, FENCE.z1 - 0.9);
  }
  // planters along the south facade
  const zf = edges(BUILDING).z1 + 1.6;
  for (let x = edges(BUILDING).x0 + 3; x < edges(BUILDING).x1 - 2; x += 9) {
    if (DOORS_SOUTH.some((d) => Math.abs(x - (X(d.px[0]) + X(d.px[1])) / 2) < 4.5)) continue;
    tree(x, zf + 0.6);
  }
}
