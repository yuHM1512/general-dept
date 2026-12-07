import type { Builder } from "../builder";
import { edges, type Lane, type Rect } from "../layout";
import { basketCart, btpTrolley, cartonStack, seated, sewTable, standing, type Axis } from "./props";

type Rnd = () => number;

export const RAIL_Y = 2.25;
export const RAIL_GAP = 0.35; // half distance between the two rail legs

/** Geometry of a lane's rail loop, shared with the animated hangers. */
export function laneRail(l: Lane) {
  const { z0, z1 } = edges(l.r);
  return { cx: l.r.x, zs: z0 + 2.3, ze: z1 - 0.8, z0, z1 };
}

/** Chuyền treo: overhead rail loop, frame, stations on both sides, TV + carts at the head. */
export function hangerLane(b: Builder, lane: Lane, rnd: Rnd) {
  const { cx, zs, ze, z0 } = laneRail(lane);
  const len = ze - zs;
  const mid = (zs + ze) / 2;

  // rails + loop ends
  for (const s of [-1, 1]) b.box("alu", cx + s * RAIL_GAP, RAIL_Y, mid, 0.06, 0.09, len);
  for (const z of [zs, ze]) b.box("alu", cx, RAIL_Y, z, RAIL_GAP * 2 + 0.06, 0.09, 0.06);
  // frame: portal posts + top beams
  for (let z = zs; z <= ze + 0.01; z += len / Math.round(len / 3)) {
    for (const s of [-1, 1]) b.on("alu", cx + s * 0.62, 0, z, 0.07, 2.62, 0.07);
    b.box("alu", cx, 2.62, z, 1.32, 0.08, 0.08);
    for (const s of [-1, 1]) b.box("alu", cx + s * 0.3, 2.42, z, 0.04, 0.36, 0.04);
  }
  for (const s of [-1, 1]) b.box("alu", cx + s * 0.62, 2.62, mid, 0.07, 0.07, len);

  // head station ("storage station") — boxy aluminium frame with control cabinet
  const hz = z0 + 1.1;
  for (const sx of [-1, 1]) for (const sz of [-1, 1]) b.on("alu", cx + sx * 0.95, 0, hz + sz * 0.75, 0.08, 2.75, 0.08);
  for (const sz of [-1, 1]) b.box("alu", cx, 2.75, hz + sz * 0.75, 1.98, 0.08, 0.08);
  for (const sx of [-1, 1]) b.box("alu", cx + sx * 0.95, 2.75, hz, 0.08, 0.08, 1.58);
  b.on("cabinet", cx - 0.95, 1.3, hz, 0.22, 1.1, 0.9);
  b.box("monitor", cx - 1.07, 1.95, hz - 0.15, 0.02, 0.22, 0.34);
  b.box("monitor", cx - 1.07, 1.6, hz - 0.15, 0.02, 0.22, 0.34);
  b.on("boardRed", cx - 0.95, 2.0, hz + 0.75, 0.16, 0.16, 0.16);
  // pink hanger stock racks in the head station
  for (let i = 0; i < 9; i++) b.box("hanger", cx - 0.5 + i * 0.12, 1.7, hz, 0.03, 0.3, 0.9);

  // TV dashboard at the line head (offset so the centre corridor stays clear)
  const tvx = cx + 1.95;
  const tvz = z0 + 0.55;
  b.on("steel", tvx, 0, tvz, 0.08, 2.3, 0.08);
  b.box("tvFrame", tvx, 2.72, tvz, 1.5, 0.88, 0.07);
  b.box("tvScreen", tvx, 2.72, tvz - 0.04, 1.4, 0.79, 0.02);
  b.on("cabinet", cx + 2.0, 0, z0 + 1.6, 0.55, 1.15, 0.85);
  b.box("monitor", cx + 2.0, 1.45, z0 + 1.6, 0.06, 0.45, 0.65);
  basketCart(b, cx - 2.1, z0 + 0.9, "z");

  // stations both sides
  for (let z = zs + 0.6; z < ze - 0.3; z += 1.45) {
    for (const s of [-1, 1]) {
      const tx = cx + s * 1.75;
      sewTable(b, tx, z, "z", 1.15, -s, 0);
      b.on("alu", cx + s * 0.95, 0, z - 0.45, 0.05, 2.25, 0.05);
      b.box("board", cx + s * 0.95, 2.1, z - 0.45, 0.03, 0.2, 0.28);
      b.box("boardRed", cx + s * 0.95, 2.22, z - 0.45, 0.035, 0.05, 0.28);
      // branch rail from main loop to the station
      b.box("alu", cx + s * 0.66, 2.05, z - 0.2, 0.6, 0.04, 0.04);
      if (rnd() < 0.9) seated(b, cx + s * 2.42, z, rnd, -s, 0);
      if (rnd() < 0.25) b.cyl("basketRed", cx + s * 2.6, 0, z + 0.62, 0.18, 0.38);
    }
  }
}

/**
 * May bệt (flat line): rows of a central work table with sewing stations on both sides.
 * `axis` is the direction rows run along.
 */
export function flatLine(b: Builder, r: Rect, axis: Axis, rows: number, rnd: Rnd) {
  const along = axis === "x" ? r.w : r.d;
  const across = axis === "x" ? r.d : r.w;
  const cu = axis === "x" ? r.x : r.z;
  const cv = axis === "x" ? r.z : r.x;
  const P = (u: number, v: number): [number, number] => (axis === "x" ? [u, v] : [v, u]);
  const box = (mat: "tableTop" | "tint", u: number, v: number, y0: number, la: number, h: number, lc: number, c?: string) => {
    const [x, z] = P(u, v);
    const [w, d] = axis === "x" ? [la, lc] : [lc, la];
    b.on(mat, x, y0, z, w, h, d, c);
  };
  for (let i = 0; i < rows; i++) {
    const v = cv - across / 2 + (across / rows) * (i + 0.5);
    box("tableTop", cu, v, 0.72, along - 1.4, 0.04, 0.7);
    for (let u = cu - along / 2 + 1.2; u < cu + along / 2 - 0.9; u += 1.3) {
      // a few piles of cut pieces on the centre table
      if (rnd() < 0.35) box("tint", u, v, 0.76, 0.5, 0.08 + rnd() * 0.12, 0.4, rnd() < 0.6 ? "#2b2c31" : "#7d6a4f");
      for (const s of [-1, 1]) {
        const [x, z] = P(u, v + s * 0.68);
        const [fx, fz] = axis === "x" ? [0, -s] : [-s, 0];
        sewTable(b, x, z, axis, 1.1, fx, fz);
        const [wx, wz] = P(u, v + s * 1.36);
        if (rnd() < 0.88) seated(b, wx, wz, rnd, fx, fz);
      }
    }
  }
}

/** Rải chuyền: long spreading/distribution tables along the north wall. */
export function spreading(b: Builder, r: Rect, rnd: Rnd) {
  const { x0, x1 } = edges(r);
  b.on("tableTop", r.x, 0.82, r.z, r.w - 1, 0.05, 1.5);
  for (let x = x0 + 1; x < x1 - 0.5; x += 2.4) b.on("steel", x, 0, r.z, 0.05, 0.82, 1.3);
  const colors = ["#2a2d36", "#4b5b74", "#8a7a5c", "#5a3d3d", "#2f4f4f", "#b9b2a5"];
  for (let x = x0 + 1.2; x < x1 - 4; x += 5.5 + rnd() * 2) {
    const len = 3.5 + rnd() * 1.5;
    const c = colors[Math.floor(rnd() * colors.length)];
    b.on("tint", x + len / 2, 0.87, r.z, len, 0.04 + rnd() * 0.12, 1.35, c);
    // fabric roll waiting at the end of a lay
    b.cylZ("tint", x + len + 0.4, 1.0, r.z, 0.14, 1.5, colors[Math.floor(rnd() * colors.length)]);
    if (rnd() < 0.7) standing(b, x + len / 2, r.z + 1.15, rnd, 0, -1);
  }
}

/** Bỏ bao, xếp gói: packing tables, carton pallets, trolleys. */
export function packing(b: Builder, r: Rect, rnd: Rnd) {
  const { x0, x1 } = edges(r);
  for (let x = x0 + 2; x < x1 - 2; x += 3.4) {
    b.on("tableTop", x, 0.82, r.z - 0.6, 2.4, 0.05, 1.1);
    for (const s of [-1, 1]) b.on("steel", x + s * 1.1, 0, r.z - 0.6, 0.05, 0.82, 1.0);
    b.on("tint", x - 0.5, 0.87, r.z - 0.6, 0.7, 0.18, 0.5, "#2b2c31");
    b.on("cardboard", x + 0.6, 0.87, r.z - 0.6, 0.55, 0.32, 0.45);
    if (rnd() < 0.85) standing(b, x, r.z - 1.55, rnd, 0, 1);
    if (rnd() < 0.6) cartonStack(b, x + 0.2, r.z + 1.2, rnd, 2 + Math.floor(rnd() * 2));
    else btpTrolley(b, x + 0.2, r.z + 1.2, rnd);
  }
}
