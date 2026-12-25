import type { Builder } from "../builder";
import { edges, LANES, laneRail, laneStations, RAIL_GAP, STATION_OFFSET, type Lane, type Rect } from "../layout";
import { basketCart, btpTrolley, cartonStack, seated, sewTable, standing, type Axis } from "./props";

type Rnd = () => number;

export const RAIL_Y = 2.25;
export { laneRail, RAIL_GAP };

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
  for (const [stationIndex, z] of laneStations(lane).entries()) {
    for (const s of [-1, 1]) {
      const tx = cx + s * STATION_OFFSET;
      sewTable(b, tx, z, "z", 1.15, -s, 0);
      b.on("alu", cx + s * 0.95, 0, z - 0.45, 0.05, 2.25, 0.05);
      b.box("board", cx + s * 0.95, 2.1, z - 0.45, 0.03, 0.2, 0.28);
      b.box("boardRed", cx + s * 0.95, 2.22, z - 0.45, 0.035, 0.05, 0.28);
      // branch rail from the main loop out over the machine to the operator, call pendant at its end
      b.box("alu", cx + s * 1.13, 2.05, z, 1.54, 0.04, 0.04);
      b.box("alu", cx + s * 1.88, 2.05, z, 0.04, 0.04, 0.3);
      b.box("steel", cx + s * 1.9, 1.86, z - s * 0.12, 0.008, 0.38, 0.008);
      b.box("monitor", cx + s * 1.9, 1.63, z - s * 0.12, 0.05, 0.1, 0.07);
      b.box("led", cx + s * 1.9, 1.65, z - s * 0.12 + 0.036, 0.03, 0.02, 0.002);
      const anim = isCallStation(lane, stationIndex, s);
      if (rnd() < 0.9 || anim) {
        b.skipBody = anim && b.animated; // the animated operator (simulation) takes this seat
        seated(b, cx + s * 2.42, z, rnd, -s, 0);
        b.skipBody = false;
      }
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

/** Khu để máy luân chuyển: spare sewing machines parked in a row along the north wall (no operators). */
export function machineStore(b: Builder, r: Rect, rnd: Rnd) {
  const { x0, x1 } = edges(r);
  for (let x = x0 + 1; x < x1 - 0.8; x += 1.3) {
    if (rnd() < 0.08) continue; // a few gaps where machines are out on the lines
    if (rnd() < 0.22) {
      // machine under a dust cover
      b.on("tint", x, 0, r.z, 1.1, 1.05 + rnd() * 0.15, 0.6, rnd() < 0.5 ? "#2f5fa8" : "#5e7d56");
      b.shadow(x, r.z, 1.5, 1.0);
    } else sewTable(b, x, r.z, "x", 1.15, 0, 1);
  }
  // tag board at each end of the store
  for (const x of [x0 + 0.3, x1 - 0.3]) {
    b.on("steel", x, 0, r.z + 0.6, 0.05, 1.6, 0.05);
    b.box("board", x, 1.75, r.z + 0.6, 0.04, 0.45, 0.7);
  }
}

/** Stations whose operator is animated (call hanger → take pieces → sew → hang back → send). */
export function isCallStation(lane: Lane, stationIndex: number, side: number) {
  const li = LANES.indexOf(lane);
  return (stationIndex + li * 2 + (side > 0 ? 1 : 0)) % 3 === 0;
}
export type CallStation = { lane: number; cx: number; z: number; s: number; k: number };
export function callStations(): CallStation[] {
  const out: CallStation[] = [];
  for (const [li, lane] of LANES.entries()) {
    const { cx } = laneRail(lane);
    for (const [i, z] of laneStations(lane).entries())
      for (const s of [-1, 1]) if (isCallStation(lane, i, s)) out.push({ lane: li, cx, z, s, k: out.length });
  }
  return out;
}

/** Packing tables in Đóng thùng (same placement as finishing(…, "pack")): table centre (x, z). */
export function packSlots(r: Rect) {
  const along = r.d;
  const end = r.z + along / 2 - 1.2;
  const out: { x: number; z: number }[] = [];
  for (let u = r.z - along / 2 + 1.3; u < end; u += 2.3) if (!(u + 2.3 >= end && along > 5)) out.push({ x: r.x, z: u });
  return out;
}
/** Pallets of packed cartons waiting for the carton trolley (west side of Đóng thùng). */
export function packPallets(r: Rect) {
  const { z0 } = edges(r);
  return [{ x: r.x - 1.25, z: z0 + 0.85 }, { x: r.x - 1.25, z: z0 + 2.35 }];
}

const GARMENT = ["#2b2c31", "#3b4a63", "#7d6a4f", "#b9b2a5", "#5a3d3d", "#e5e1d8"];

/**
 * Hoàn thành (QC, ủi, gấp) or Đóng thùng: a row (or two) of work tables along the long side of `r`,
 * standing operators, finished-goods trolleys / carton stacks at the far end.
 */
export function finishing(b: Builder, r: Rect, rnd: Rnd, mode: "qc" | "pack" = "qc") {
  if (mode === "pack") {
    const [p0, p1] = packPallets(r);
    cartonStack(b, p0.x, p0.z, rnd, 3);
    cartonStack(b, p1.x, p1.z, rnd, 1);
  }
  const axis: Axis = r.w >= r.d ? "x" : "z";
  const along = axis === "x" ? r.w : r.d;
  const across = axis === "x" ? r.d : r.w;
  const cu = axis === "x" ? r.x : r.z;
  const cv = axis === "x" ? r.z : r.x;
  const P = (u: number, v: number): [number, number] => (axis === "x" ? [u, v] : [v, u]);
  const on = (mat: Parameters<Builder["on"]>[0], u: number, v: number, y: number, la: number, h: number, lc: number, c?: string) => {
    const [x, z] = P(u, v);
    const [w, d] = axis === "x" ? [la, lc] : [lc, la];
    b.on(mat, x, y, z, w, h, d, c);
  };
  const rows = across >= 5.5 ? [cv - across / 4, cv + across / 4] : [cv];
  const end = cu + along / 2 - 1.2;
  for (const [ri, v] of rows.entries()) {
    const side = rows.length === 1 || ri === 1 ? 1 : -1; // operators stand on this side of the table
    let slot = 0;
    for (let u = cu - along / 2 + 1.3; u < end; u += 2.3, slot++) {
      const last = u + 2.3 >= end;
      if (last && along > 5) {
        // finished goods leave from the end of the area
        const [x, z] = P(u + 0.2, v);
        if (mode === "pack") cartonStack(b, x, z, rnd, 3);
        else btpTrolley(b, x, z, rnd, axis);
        continue;
      }
      const iron = mode === "qc" && slot % 3 === 1;
      const [tx, tz] = P(u, v);
      b.shadow(tx, tz, axis === "x" ? 2.2 : 1.2, axis === "x" ? 1.2 : 2.2);
      if (iron) {
        // ironing table with vacuum top + steam iron, boiler underneath
        on("board", u, v, 0.86, 1.5, 0.06, 0.55);
        for (const e of [-0.6, 0.6]) on("steel", u + e, v, 0, 0.05, 0.86, 0.45);
        on("cabinet", u - 0.25, v, 0.12, 0.6, 0.5, 0.45);
        on("machineDark", u + 0.3, v + side * 0.08, 0.92, 0.26, 0.12, 0.14);
        on("steel", u + 0.62, v - side * 0.2, 0.92, 0.03, 1.2, 0.03);
        on("tint", u - 0.2, v, 0.92, 0.6, 0.03, 0.45, GARMENT[Math.floor(rnd() * GARMENT.length)]);
      } else {
        on("tableTop", u, v, 0.82, 1.9, 0.05, 1.0);
        for (const e of [-0.85, 0.85]) on("steel", u + e, v, 0, 0.05, 0.82, 0.9);
        if (mode === "pack") {
          on("cardboard", u - 0.4, v, 0.87, 0.6, 0.4, 0.45);
          on("cardboard", u + 0.45, v - side * 0.15, 0.87, 0.55, 0.06, 0.45); // flat-packed carton
          on("tint", u + 0.45, v + side * 0.2, 0.87, 0.5, 0.1 + rnd() * 0.1, 0.35, GARMENT[Math.floor(rnd() * GARMENT.length)]);
        } else {
          // folded garments in neat piles + a basket of rejects
          for (const e of [-0.55, 0, 0.55]) {
            if (rnd() < 0.8)
              on("tint", u + e, v - side * 0.12, 0.87, 0.42, 0.05 + rnd() * 0.16, 0.34, GARMENT[Math.floor(rnd() * GARMENT.length)]);
          }
          if (rnd() < 0.5) {
            const [bx, bz] = P(u + 0.75, v + side * 0.85);
            b.cyl("basketRed", bx, 0, bz, 0.18, 0.38);
          }
        }
      }
      if (rnd() < 0.9) {
        const [wx, wz] = P(u, v + side * 0.95);
        const [fx, fz] = axis === "x" ? [0, -side] : [-side, 0];
        standing(b, wx, wz, rnd, fx, fz);
      }
    }
  }
}
