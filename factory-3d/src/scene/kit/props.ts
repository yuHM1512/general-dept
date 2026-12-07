import type { Builder } from "../builder";

type Rnd = () => number;
export type Axis = "x" | "z";

export { seated, standing, sewTable } from "./people";

/** Cart for semi-finished goods (BTP) — white side panels, shelves, garment piles. */
export function btpTrolley(b: Builder, x: number, z: number, rnd: Rnd, along: Axis = "x") {
  const [w, d] = along === "x" ? [1.25, 0.65] : [0.65, 1.25];
  b.shadow(x, z, w + 0.5, d + 0.5);
  for (const sx of [-1, 1]) for (const sz of [-1, 1]) b.on("steel", x + (sx * w) / 2, 0.12, z + (sz * d) / 2, 0.04, 1.0, 0.04);
  for (const y of [0.25, 0.65, 1.08]) b.on("steel", x, y, z, w, 0.03, d);
  if (along === "x") b.on("cabinet", x - w / 2, 0.15, z, 0.03, 0.95, d);
  else b.on("cabinet", x, 0.15, z - d / 2, w, 0.95, 0.03);
  for (const y of [0.28, 0.68, 1.11]) {
    if (rnd() < 0.8) b.on("tint", x, y, z, w * 0.85, 0.12 + rnd() * 0.18, d * 0.8, rnd() < 0.5 ? "#2b2c31" : "#8c7350");
  }
  for (const sx of [-1, 1]) for (const sz of [-1, 1]) b.cyl("machineDark", x + (sx * w) / 2.3, 0, z + (sz * d) / 2.3, 0.06, 0.12);
}

/** Cart with blue baskets (photo: line-head cart). */
export function basketCart(b: Builder, x: number, z: number, along: Axis = "x") {
  const [w, d] = along === "x" ? [1.1, 0.55] : [0.55, 1.1];
  b.shadow(x, z, w + 0.5, d + 0.5);
  for (const sx of [-1, 1]) for (const sz of [-1, 1]) b.on("steel", x + (sx * w) / 2, 0.1, z + (sz * d) / 2, 0.035, 0.78, 0.035);
  b.on("cabinet", x, 0.86, z, w + 0.04, 0.04, d + 0.04);
  for (const y of [0.15, 0.48]) {
    b.on("steel", x, y, z, w, 0.02, d);
    b.on("basket", x, y + 0.02, z, w * 0.9, 0.18, d * 0.85);
  }
}

/** White shelving with cartons. */
export function shelfUnit(b: Builder, x: number, z: number, along: Axis, len: number, rnd: Rnd, h = 2.0) {
  const depth = 0.55;
  const [w, d] = along === "x" ? [len, depth] : [depth, len];
  b.shadow(x, z, w + 0.4, d + 0.45);
  const n = Math.max(2, Math.round(len / 1.1) + 1);
  for (let i = 0; i < n; i++) {
    const t = -len / 2 + (len * i) / (n - 1);
    for (const s of [-1, 1]) {
      const px = along === "x" ? x + t : x + (s * depth) / 2;
      const pz = along === "x" ? z + (s * depth) / 2 : z + t;
      b.on("shelf", px, 0, pz, 0.05, h, 0.05);
    }
  }
  const levels = [0.08, 0.62, 1.16, 1.7];
  for (const y of levels) {
    b.on("shelf", x, y, z, w, 0.03, d);
    let u = -len / 2 + 0.05;
    while (u < len / 2 - 0.35) {
      const bw = 0.3 + rnd() * 0.3;
      if (rnd() < 0.78) {
        const bh = 0.22 + rnd() * 0.24;
        const cx = along === "x" ? x + u + bw / 2 : x;
        const cz = along === "x" ? z : z + u + bw / 2;
        b.on("cardboard", cx, y + 0.03, cz, along === "x" ? bw - 0.03 : depth * 0.85, bh, along === "x" ? depth * 0.85 : bw - 0.03);
      }
      u += bw;
    }
  }
}

export function pallet(b: Builder, x: number, z: number, along: Axis = "x") {
  b.on("pallet", x, 0, z, along === "x" ? 1.2 : 1.0, 0.14, along === "x" ? 1.0 : 1.2);
  b.shadow(x, z, 1.6, 1.6);
}

export function cartonStack(b: Builder, x: number, z: number, rnd: Rnd, layers = 3) {
  pallet(b, x, z);
  for (let l = 0; l < layers; l++)
    for (const sx of [-0.28, 0.28]) for (const sz of [-0.24, 0.24]) {
      if (l === layers - 1 && rnd() < 0.3) continue;
      b.on("tint", x + sx, 0.14 + l * 0.42, z + sz, 0.54, 0.4, 0.46, rnd() < 0.5 ? "#b48a5a" : "#a67f52");
    }
}

export function fireExtinguisher(b: Builder, x: number, z: number) {
  b.cyl("fireRed", x, 0.05, z, 0.08, 0.5);
  b.sph("machineDark", x, 0.58, z, 0.05);
}
