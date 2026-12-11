import type { Builder } from "../builder";
import type { MatKey } from "../materials";
import {
  ANNEX,
  BUILDING,
  BEAM_XS,
  COLUMN_XS,
  COLUMN_ZS,
  CORES,
  DOORS_NORTH,
  DOORS_SOUTH,
  PARAPET_H,
  WALL_H,
  X,
  Z,
  edges,
} from "../layout";
import { fireExtinguisher } from "./props";
import { buildDiorama } from "./site";

type Rnd = () => number;
type Opening = { a: number; b: number; h: number };

/** Axis-aligned wall from `from` to `to` along `axis`, at `fixed` on the other axis, with openings. */
function wall(
  b: Builder,
  mat: MatKey,
  axis: "x" | "z",
  fixed: number,
  from: number,
  to: number,
  h: number,
  t: number,
  openings: Opening[] = [],
) {
  const seg = (a: number, c: number, y0: number, y1: number) => {
    if (c - a < 0.01 || y1 - y0 < 0.01) return;
    if (axis === "x") b.box(mat, (a + c) / 2, (y0 + y1) / 2, fixed, c - a, y1 - y0, t);
    else b.box(mat, fixed, (y0 + y1) / 2, (a + c) / 2, t, y1 - y0, c - a);
  };
  let cur = from;
  for (const o of [...openings].sort((p, q) => p.a - q.a)) {
    seg(cur, o.a, 0, h);
    seg(o.a, o.b, o.h, h);
    cur = o.b;
  }
  seg(cur, to, 0, h);
}

const doorOpenings = (doors: { px: [number, number] }[]): Opening[] =>
  doors.map((d) => ({ a: X(d.px[0]), b: X(d.px[1]), h: 3.2 }));

/** Window strips on an exterior wall (both faces), skipping openings. */
function windows(b: Builder, axis: "x" | "z", fixed: number, from: number, to: number, t: number, skip: Opening[]) {
  for (let u = from + 4; u < to - 3; u += 6) {
    if (skip.some((o) => u + 1.4 > o.a - 1 && u - 1.4 < o.b + 1)) continue;
    for (const s of [-1, 1]) {
      const off = fixed + s * (t / 2 + 0.03);
      if (axis === "x") {
        b.box("glass", u, 2.55, off, 2.6, 1.5, 0.05);
        b.box("trim", u, 1.77, off + s * 0.05, 2.8, 0.06, 0.12);
      } else {
        b.box("glass", off, 2.55, u, 0.05, 1.5, 2.6);
        b.box("trim", off + s * 0.05, 1.77, u, 0.12, 0.06, 2.8);
      }
    }
  }
}

export function buildShell(b: Builder, rnd: Rnd) {
  const { x0, x1, z0, z1 } = edges(BUILDING);
  const A = edges(ANNEX);
  const T = 0.3;
  const north = doorOpenings(DOORS_NORTH);
  const south = doorOpenings(DOORS_SOUTH);

  // Floor plinth band outside the building (concrete base).
  b.on("plinth", BUILDING.x, -0.065, BUILDING.z, BUILDING.w + 0.7, 0.06, BUILDING.d + 0.7);
  b.on("plinth", ANNEX.x + 0.2, -0.065, ANNEX.z, ANNEX.w + 0.7, 0.06, ANNEX.d + 0.7);

  // Exterior walls
  wall(b, "wallExt", "x", z0, x0, x1, PARAPET_H, T, north);
  wall(b, "wallExt", "x", z1, x0, x1, PARAPET_H, T, south);
  wall(b, "wallExt", "z", x0, z0, z1, PARAPET_H, T);
  // East wall: doors into each annex room
  const annexDoors: Opening[] = [296, 382, 477, 570, 671].map((py) => ({ a: Z(py) - 0.6, b: Z(py) + 0.6, h: 2.4 }));
  wall(b, "wallExt", "z", x1, z0, z1, PARAPET_H, T, annexDoors);
  wall(b, "wallExt", "x", A.z0, x1, A.x1, PARAPET_H, T);
  wall(b, "wallExt", "x", A.z1, x1, A.x1, PARAPET_H, T);
  wall(b, "wallExt", "z", A.x1, A.z0, A.z1, PARAPET_H, T);
  // Annex partitions between rooms
  for (const py of [339, 425, 529, 610]) {
    wall(b, "wall", "x", Z(py), x1, A.x1, WALL_H, 0.15);
    wall(b, "wallCut", "x", Z(py), x1, A.x1, 1.25, 0.13);
    wall(b, "wallCap", "x", Z(py), x1, A.x1, 1.3, 0.11);
  }

  // Low section walls (inside the full walls): stay when the roof + walls fade → dollhouse cut.
  const CUT = 1.25;
  for (const [mat, h, t] of [["wallCut", CUT, T - 0.02], ["wallCap", CUT + 0.05, T - 0.06]] as const) {
    wall(b, mat, "x", z0, x0, x1, h, t, north);
    wall(b, mat, "x", z1, x0, x1, h, t, south);
    wall(b, mat, "z", x0, z0, z1, h, t);
    wall(b, mat, "z", x1, z0, z1, h, t, annexDoors);
    wall(b, mat, "x", A.z0, x1, A.x1, h, t);
    wall(b, mat, "x", A.z1, x1, A.x1, h, t);
    wall(b, mat, "z", A.x1, A.z0, A.z1, h, t);
  }

  // Interior wainscot: glazed white tiles on the inside face of the outer walls
  const TH = 1.9;
  const inset = T / 2 + 0.012;
  wall(b, "wallTile", "x", z0 + inset, x0 + T / 2, x1 - T / 2, TH, 0.02, north);
  wall(b, "wallTile", "x", z1 - inset, x0 + T / 2, x1 - T / 2, TH, 0.02, south);
  wall(b, "wallTile", "z", x0 + inset, z0 + T / 2, z1 - T / 2, TH, 0.02);
  wall(b, "wallTile", "z", x1 - inset, z0 + T / 2, z1 - T / 2, TH, 0.02, annexDoors);

  // contact darkening where walls meet the floor
  b.shadow(BUILDING.x, z0 + T / 2 + 0.1, BUILDING.w, 0.6);
  b.shadow(BUILDING.x, z1 - T / 2 - 0.1, BUILDING.w, 0.6);
  b.shadow(x0 + T / 2 + 0.1, BUILDING.z, 0.6, BUILDING.d);
  b.shadow(x1 - T / 2 - 0.1, BUILDING.z, 0.6, BUILDING.d);

  windows(b, "x", z0, x0, x1, T, north);
  windows(b, "x", z1, x0, x1, T, south);
  windows(b, "z", x0, z0, z1, T, []);
  windows(b, "z", A.x1, A.z0, A.z1, T, []);

  // Exterior door frames + roller shutter boxes
  for (const [o, z, s] of [
    ...north.map((o) => [o, z0, -1] as const),
    ...south.map((o) => [o, z1, 1] as const),
  ]) {
    const zf = z + s * (T / 2 + 0.08);
    b.box("shutter", (o.a + o.b) / 2, o.h + 0.25, zf, o.b - o.a + 0.4, 0.5, 0.2);
    for (const e of [o.a, o.b]) b.on("trim", e, 0, zf, 0.12, o.h, 0.12);
    // small canopy
    b.box("trim", (o.a + o.b) / 2, o.h + 0.6, z + s * 0.9, o.b - o.a + 1.4, 0.08, 1.6);
  }

  // Cores (stairs / WC) — solid blocks
  for (const c of CORES) b.on("core", c.x, 0, c.z, c.w, WALL_H, c.d);

  // Dải kho bên trái và phòng Hút chỉ: không còn vách ngăn (rà soát thực địa) — khu để mở.

  // Columns
  for (const px of COLUMN_XS)
    for (const pz of COLUMN_ZS) {
      b.on("column", X(px), 0, Z(pz), 0.6, WALL_H, 0.6);
      b.shadow(X(px), Z(pz), 1.3, 1.3);
      if (rnd() < 0.5) fireExtinguisher(b, X(px) + 0.4, Z(pz) + 0.2);
    }
}

export function buildRoof(b: Builder, rnd: Rnd) {
  const th = 0.35;
  b.box("roof", BUILDING.x, WALL_H + th / 2, BUILDING.z, BUILDING.w - 0.3, th, BUILDING.d - 0.3);
  b.box("roof", ANNEX.x, WALL_H + th / 2, ANNEX.z, ANNEX.w - 0.3, th, ANNEX.d - 0.3);
  // rooftop: skylight ridges + AC units
  for (let i = 0; i < 6; i++) {
    const x = BUILDING.x - 33 + i * 13.2;
    b.box("roofUnit", x, WALL_H + th + 0.25, BUILDING.z - 2, 1.6, 0.5, BUILDING.d - 12);
  }
  for (let i = 0; i < 8; i++) {
    b.on("roofUnit", BUILDING.x - 38 + rnd() * 76, WALL_H + th, BUILDING.z + 14 + rnd() * 3, 1.4, 0.9, 1.0);
  }

  // Ceiling (bright soffit, visible from inside) + services
  b.box("ceiling", BUILDING.x, WALL_H - 0.02, BUILDING.z, BUILDING.w - 0.32, 0.03, BUILDING.d - 0.32);
  b.box("ceiling", ANNEX.x, WALL_H - 0.02, ANNEX.z, ANNEX.w - 0.32, 0.03, ANNEX.d - 0.32);
  const { x0, x1, z0, z1 } = edges(BUILDING);
  const top = WALL_H - 0.035;
  // Concrete beam grid (photos: deep downstand beams between columns + secondary beams)
  for (const px of BEAM_XS) b.box("ceiling", X(px), top - 0.3, BUILDING.z, 0.4, 0.6, BUILDING.d - 0.4);
  for (const pz of [...COLUMN_ZS, 245, 764]) b.box("ceiling", BUILDING.x, top - 0.3, Z(pz), BUILDING.w - 0.4, 0.6, 0.4);
  for (let x = x0 + 3.6; x < x1 - 1; x += 3.6) b.box("ceiling", x, top - 0.16, BUILDING.z, 0.24, 0.32, BUILDING.d - 0.4);

  // Twin-tube fluorescent battens on drop rods, in long rows (as in the photos)
  for (let z = z0 + 1.6; z < z1 - 1; z += 2.6)
    for (let x = x0 + 3; x < x1 - 2; x += 2.4) {
      b.box("ceilDuct", x, 3.47, z, 1.24, 0.045, 0.14); // reflector housing
      b.box("ceilLight", x, 3.43, z - 0.035, 1.2, 0.03, 0.03);
      b.box("ceilLight", x, 3.43, z + 0.035, 1.2, 0.03, 0.03);
      for (const s of [-0.5, 0.5]) b.box("ceilDuct", x + s, (3.5 + top) / 2, z, 0.012, top - 3.5, 0.012);
    }

  // Fire sprinkler network: red mains, branches every ~3.2 m with drop heads
  for (const z of [-12.4, 1.3, 13.6]) b.cylX("ceilPipe", BUILDING.x, 4.05, z, 0.075, BUILDING.w - 0.6);
  for (let x = x0 + 2; x < x1 - 1; x += 3.2) {
    b.cylZ("ceilPipe", x, 3.98, BUILDING.z, 0.03, BUILDING.d - 1.2);
    for (let z = z0 + 2.4; z < z1 - 1.5; z += 3.4) {
      b.box("ceilPipe", x, 3.9, z, 0.025, 0.16, 0.025);
      b.box("ceilDuct", x, 3.81, z, 0.06, 0.02, 0.06);
    }
  }
  // Silver spiral ducts (photos) + cable trays
  for (const z of [-6.6, 7.8]) b.cylX("ceilDuct", BUILDING.x, 3.92, z, 0.2, BUILDING.w - 0.6);
  for (const z of [-9.5, 4.5, 16.5]) b.box("ceilDuct", BUILDING.x, 3.75, z, BUILDING.w - 0.6, 0.08, 0.32);
}

export function buildExterior(b: Builder, rnd: Rnd, diorama = false) {
  if (diorama) return buildDiorama(b, rnd);
  b.box("grass", 0, -0.12, 0, 900, 0.1, 900);
  b.box("concrete", 3, -0.06, 3, 118, 0.04, 70);
  // roads
  b.box("asphalt", 0, -0.055, 42, 500, 0.05, 9);
  b.box("asphalt", -62, -0.055, 0, 9, 0.05, 500);
  for (let x = -240; x < 240; x += 6) b.box("yellow", x, -0.025, 42, 2.8, 0.01, 0.15);

  const tree = (x: number, z: number) => {
    const s = 0.8 + rnd() * 0.5;
    b.cyl("trunk", x, 0, z, 0.22 * s, 2.2 * s);
    b.cone(rnd() < 0.5 ? "leaf" : "leaf2", x, 1.6 * s, z, 2.2 * s, 4.8 * s);
    b.cone("leaf", x, 3.6 * s, z, 1.6 * s, 3.6 * s);
  };
  for (let x = -100; x <= 100; x += 7 + rnd() * 3) {
    if (x > -28 && x < 8) continue; // keep the camera approach clear
    tree(x, 49 + rnd() * 3);
  }
  for (let x = -90; x <= 90; x += 8 + rnd() * 3) tree(x, -34 - rnd() * 3);
  for (let z = -30; z <= 30; z += 7 + rnd() * 3) {
    tree(-70 - rnd() * 2, z);
    tree(62 + rnd() * 3, z);
  }

  // neighbouring buildings for context
  const block = (x: number, z: number, w: number, h: number, d: number) => {
    b.on("neighbor", x, 0, z, w, h, d);
    b.on("neighborRoof", x, h, z, w + 0.4, 0.4, d + 0.4);
  };
  block(-128, -32, 48, 11, 36);
  block(126, -22, 44, 9, 42);
  block(8, -96, 120, 13, 34);
  block(-150, 70, 40, 8, 30);
  block(140, 75, 52, 10, 28);
}
