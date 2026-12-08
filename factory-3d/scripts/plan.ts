// Sinh mặt bằng 2D (SVG) từ cùng dữ liệu layout.ts của mô hình 3D → 2D và 3D luôn khớp nhau.
// Chạy: npm run build:plan  → ../static/3d/xn2-plan.svg
import { writeFileSync } from "node:fs";
import { resolve } from "node:path";
import {
  AISLES,
  ANNEX,
  BUILDING,
  COLUMN_XS,
  COLUMN_ZS,
  CORES,
  DOORS_NORTH,
  DOORS_SOUTH,
  FLAT_LINES,
  KIND_COLORS,
  KIND_NAMES,
  LANES,
  RAIL_GAP,
  STATION_OFFSET,
  X,
  Z,
  ZONES,
  edges,
  laneRail,
  laneStations,
  type Rect,
  type ZoneKind,
} from "../src/scene/layout";

const SC = 12; // px per metre
const B = edges(BUILDING);
const A = edges(ANNEX);
const ML = 50;
const MT = 132;
const W = Math.round((A.x1 - B.x0) * SC + ML * 2);
const H = Math.round((B.z1 - B.z0) * SC + MT + 150);
const px = (x: number) => +((x - B.x0) * SC + ML).toFixed(1);
const pz = (z: number) => +((z - B.z0) * SC + MT).toFixed(1);
const FONT = "'Segoe UI', Inter, Arial, sans-serif";
const INK = "#1f2a36";
const WALL = "#2b3340";

const out: string[] = [];
const rectEl = (r: Rect, attrs: string) => {
  const e = edges(r);
  out.push(`<rect x="${px(e.x0)}" y="${pz(e.z0)}" width="${(r.w * SC).toFixed(1)}" height="${(r.d * SC).toFixed(1)}" ${attrs}/>`);
};
const box = (x: number, z: number, w: number, d: number, attrs: string) =>
  rectEl({ x, z, w, d }, attrs);
const esc = (s: string) => s.replace(/&/g, "&amp;").replace(/</g, "&lt;");

/** Centered (multi-line) label that wraps to fit `maxW` pixels. */
function label(text: string, x: number, y: number, size: number, maxW: number, color = INK, weight = 700) {
  const words = text.split(" ");
  const lines: string[] = [];
  let cur = "";
  for (const w of words) {
    const t = cur ? `${cur} ${w}` : w;
    if (t.length * size * 0.58 > maxW && cur) {
      lines.push(cur);
      cur = w;
    } else cur = t;
  }
  lines.push(cur);
  const y0 = y - ((lines.length - 1) * size * 1.15) / 2;
  const tspans = lines.map((l, i) => `<tspan x="${x}" y="${(y0 + i * size * 1.15).toFixed(1)}">${esc(l)}</tspan>`).join("");
  out.push(
    `<text font-family="${FONT}" font-size="${size}" font-weight="${weight}" fill="${color}" text-anchor="middle" dominant-baseline="middle" ` +
      `stroke="#ffffff" stroke-width="3" stroke-linejoin="round" paint-order="stroke">${tspans}</text>`,
  );
}

// --- background, title ------------------------------------------------------
out.push(`<rect width="${W}" height="${H}" fill="#F9F9FA"/>`);
out.push(`<text x="${ML}" y="48" font-family="${FONT}" font-size="26" font-weight="800" fill="#002c50">XN2 — Mặt bằng bố trí sản xuất</text>`);
out.push(
  `<text x="${ML}" y="74" font-family="${FONT}" font-size="14" fill="#42474f">Đồng bộ với mô hình 3D · 6 chuyền treo · 3 khu may bệt · kích thước mô phỏng (≈ ${Math.round(BUILDING.w)} × ${Math.round(BUILDING.d)} m)</text>`,
);

// --- floor, aisles ----------------------------------------------------------
rectEl(BUILDING, `fill="#efe9df"`);
rectEl(ANNEX, `fill="#ece8e1"`);
for (const a of AISLES) rectEl(a, `fill="#dcdedf"`);

// --- zones ------------------------------------------------------------------
for (const z of ZONES) {
  const c = KIND_COLORS[z.kind];
  rectEl(z.r, `fill="${c}" fill-opacity="0.13" stroke="${c}" stroke-width="1.6"`);
}
for (const l of LANES) {
  rectEl(l.r, `fill="${KIND_COLORS.treo}" fill-opacity="0.12" stroke="${KIND_COLORS.treo}" stroke-width="1.6" stroke-dasharray="7 4"`);
}

// --- hanger lanes: rail loop + stations --------------------------------------
for (const l of LANES) {
  const r = laneRail(l);
  out.push(
    `<rect x="${px(r.cx - RAIL_GAP)}" y="${pz(r.zs)}" width="${(RAIL_GAP * 2 * SC).toFixed(1)}" height="${((r.ze - r.zs) * SC).toFixed(1)}" ` +
      `rx="${(RAIL_GAP * SC).toFixed(1)}" fill="none" stroke="#ec4899" stroke-width="2"/>`,
  );
  box(r.cx, r.z0 + 1.1, 2, 1.6, `fill="#cfd4d9" stroke="#8d949b"`); // head station
  for (const z of laneStations(l))
    for (const s of [-1, 1]) {
      box(r.cx + s * STATION_OFFSET, z, 0.6, 1.15, `fill="#ffffff" stroke="#9aa3ab" stroke-width="0.8"`);
      out.push(`<circle cx="${px(r.cx + s * 2.42)}" cy="${pz(z)}" r="${(0.2 * SC).toFixed(1)}" fill="#2f6fd6" fill-opacity="0.75"/>`);
    }
}

// --- flat (bệt) lines: centre table + stations both sides --------------------
for (const f of FLAT_LINES) {
  const r = ZONES.find((z) => z.id === f.zone)!.r;
  const along = f.axis === "x" ? r.w : r.d;
  const across = f.axis === "x" ? r.d : r.w;
  const cu = f.axis === "x" ? r.x : r.z;
  const cv = f.axis === "x" ? r.z : r.x;
  const put = (u: number, v: number, la: number, lc: number, attrs: string) =>
    f.axis === "x" ? box(u, v, la, lc, attrs) : box(v, u, lc, la, attrs);
  const dot = (u: number, v: number) => {
    const [x, z] = f.axis === "x" ? [u, v] : [v, u];
    out.push(`<circle cx="${px(x)}" cy="${pz(z)}" r="${(0.2 * SC).toFixed(1)}" fill="#16a34a" fill-opacity="0.75"/>`);
  };
  for (let i = 0; i < f.rows; i++) {
    const v = cv - across / 2 + (across / f.rows) * (i + 0.5);
    put(cu, v, along - 1.4, 0.7, `fill="#f6f1e6" stroke="#b9ae9a" stroke-width="0.8"`);
    for (let u = cu - along / 2 + 1.2; u < cu + along / 2 - 0.9; u += 1.3)
      for (const s of [-1, 1]) {
        put(u, v + s * 0.68, 1.1, 0.6, `fill="#ffffff" stroke="#9aa3ab" stroke-width="0.8"`);
        dot(u, v + s * 1.36);
      }
  }
}

// --- machine store, finishing / packing tables ----------------------------------
for (const id of ["luan1", "luan2"]) {
  const r = ZONES.find((z) => z.id === id)!.r;
  const e = edges(r);
  for (let x = e.x0 + 1; x < e.x1 - 0.8; x += 1.3) box(x, r.z, 1.15, 0.6, `fill="#ffffff" stroke="#9333ea" stroke-width="0.8"`);
}
for (const zn of ZONES.filter((z) => z.kind === "done")) {
  const r = zn.r;
  const ax = r.w >= r.d;
  const along = ax ? r.w : r.d;
  const across = ax ? r.d : r.w;
  const cu = ax ? r.x : r.z;
  const cv = ax ? r.z : r.x;
  const rows = across >= 5.5 ? [cv - across / 4, cv + across / 4] : [cv];
  for (const v of rows)
    for (let u = cu - along / 2 + 1.3; u < cu + along / 2 - 1.2; u += 2.3)
      ax ? box(u, v, 1.9, 1.0, `fill="#ffffff" stroke="#b98a3e" stroke-width="0.8"`) : box(v, u, 1.0, 1.9, `fill="#ffffff" stroke="#b98a3e" stroke-width="0.8"`);
}
{
  const r = ZONES.find((z) => z.id === "chamcong")!.r;
  box(B.x1 - 0.15, r.z + 0.6, 0.18, 2.5, `fill="#0e7490"`);
}

// --- cores, columns -----------------------------------------------------------
for (const c of CORES) rectEl(c, `fill="#4a5058"`);
for (const cx of COLUMN_XS) for (const cz of COLUMN_ZS) box(X(cx), Z(cz), 0.6, 0.6, `fill="#8d949b"`);

// --- walls with door openings -------------------------------------------------
type Gap = [number, number];
const wallH = (z: number, x0: number, x1: number, gaps: Gap[]) => {
  let cur = x0;
  for (const [a, b] of [...gaps].sort((p, q) => p[0] - q[0])) {
    out.push(`<line x1="${px(cur)}" y1="${pz(z)}" x2="${px(a)}" y2="${pz(z)}" stroke="${WALL}" stroke-width="4" stroke-linecap="square"/>`);
    cur = b;
  }
  out.push(`<line x1="${px(cur)}" y1="${pz(z)}" x2="${px(x1)}" y2="${pz(z)}" stroke="${WALL}" stroke-width="4" stroke-linecap="square"/>`);
};
const wallV = (x: number, z0: number, z1: number, w = 4) =>
  out.push(`<line x1="${px(x)}" y1="${pz(z0)}" x2="${px(x)}" y2="${pz(z1)}" stroke="${WALL}" stroke-width="${w}" stroke-linecap="square"/>`);

const north: Gap[] = DOORS_NORTH.map((d) => [X(d.px[0]), X(d.px[1])]);
const south: Gap[] = DOORS_SOUTH.map((d) => [X(d.px[0]), X(d.px[1])]);
wallH(B.z0, B.x0, B.x1, north);
wallH(B.z1, B.x0, B.x1, south);
wallV(B.x0, B.z0, B.z1);
wallV(B.x1, B.z0, B.z1);
wallH(A.z0, A.x0, A.x1, []);
wallH(A.z1, A.x0, A.x1, []);
wallV(A.x1, A.z0, A.z1);
for (const p of [339, 425, 529, 610]) wallH(Z(p), A.x0, A.x1, []);

// double-door swing arcs (outward) + door labels
const doors = (list: typeof DOORS_NORTH, z: number, dir: -1 | 1) => {
  for (const d of list) {
    const a = px(X(d.px[0]));
    const b = px(X(d.px[1]));
    const y = pz(z);
    const r = (b - a) / 2;
    const sweep = dir === -1 ? 1 : 0;
    out.push(
      `<path d="M ${a} ${y} L ${a} ${y + dir * r} A ${r} ${r} 0 0 ${sweep} ${a + r} ${y}" fill="none" stroke="${WALL}" stroke-width="1.2"/>`,
      `<path d="M ${b} ${y} L ${b} ${y + dir * r} A ${r} ${r} 0 0 ${1 - sweep} ${b - r} ${y}" fill="none" stroke="${WALL}" stroke-width="1.2"/>`,
    );
    if (d.label)
      out.push(
        `<text x="${(a + b) / 2}" y="${y + dir * (r + 16)}" font-family="${FONT}" font-size="13" font-weight="800" fill="${INK}" text-anchor="middle" dominant-baseline="middle">${d.label.toUpperCase()}</text>`,
      );
  }
};
doors(DOORS_NORTH, B.z0, -1);
doors(DOORS_SOUTH, B.z1, 1);

// --- labels -------------------------------------------------------------------
for (const z of ZONES) {
  const e = edges(z.r);
  const ly = z.kind === "bet" && z.r.d > 20 ? pz(e.z0 + 2.2) : pz(z.r.z);
  // dải chấm công sát tường quá hẹp → đặt nhãn lùi vào trong xưởng
  if (z.id === "chamcong") label(z.label, px(z.r.x - 4.6), ly, 11, 8 * SC);
  else label(z.label, px(z.r.x), ly, z.kind === "office" ? 11 : 13, z.r.w * SC - 6);
}
for (const l of LANES) {
  const e = edges(l.r);
  if (l.halves) {
    // làn dùng chung 2 tổ: tên tổ trên từng dãy trạm + vạch chia giữa ray
    l.halves.forEach((name, i) => label(name, px(l.r.x + (i ? 1 : -1) * (l.r.w / 4)), pz(e.z0 + 3.6), 13, (l.r.w / 2) * SC));
    out.push(
      `<line x1="${px(l.r.x)}" y1="${pz(e.z0 + 2.3)}" x2="${px(l.r.x)}" y2="${pz(e.z1)}" stroke="${KIND_COLORS.treo}" stroke-width="1.4" stroke-dasharray="4 4"/>`,
    );
  } else label(l.label, px(l.r.x), pz(e.z0 + 3.6), 14, l.r.w * SC);
  label("Treo", px(l.r.x), pz(l.r.z), 12, l.r.w * SC, KIND_COLORS.treo);
}

// --- legend + scale bar ---------------------------------------------------------
let lx = ML;
const ly = pz(B.z1) + 70;
for (const k of Object.keys(KIND_COLORS) as ZoneKind[]) {
  const c = KIND_COLORS[k];
  out.push(`<rect x="${lx}" y="${ly - 8}" width="16" height="16" rx="3" fill="${c}" fill-opacity="0.25" stroke="${c}" stroke-width="1.5"/>`);
  out.push(`<text x="${lx + 22}" y="${ly}" font-family="${FONT}" font-size="13" fill="${INK}" dominant-baseline="middle">${esc(KIND_NAMES[k])}</text>`);
  lx += 34 + KIND_NAMES[k].length * 7.4;
}
const l2 = ly + 32;
out.push(
  `<rect x="${ML}" y="${l2 - 7}" width="26" height="14" rx="7" fill="none" stroke="#ec4899" stroke-width="2"/>`,
  `<text x="${ML + 34}" y="${l2}" font-family="${FONT}" font-size="13" fill="${INK}" dominant-baseline="middle">Ray treo</text>`,
  `<rect x="${ML + 110}" y="${l2 - 7}" width="8" height="14" fill="#fff" stroke="#9aa3ab"/>`,
  `<circle cx="${ML + 126}" cy="${l2}" r="3" fill="#2f6fd6"/>`,
  `<text x="${ML + 136}" y="${l2}" font-family="${FONT}" font-size="13" fill="${INK}" dominant-baseline="middle">Trạm may + công nhân</text>`,
  `<rect x="${ML + 300}" y="${l2 - 4}" width="8" height="8" fill="#8d949b"/>`,
  `<text x="${ML + 316}" y="${l2}" font-family="${FONT}" font-size="13" fill="${INK}" dominant-baseline="middle">Cột</text>`,
  `<rect x="${ML + 360}" y="${l2 - 7}" width="16" height="14" fill="#4a5058"/>`,
  `<text x="${ML + 384}" y="${l2}" font-family="${FONT}" font-size="13" fill="${INK}" dominant-baseline="middle">Cầu thang / WC</text>`,
);
const sx = W - ML - 10 * SC;
out.push(
  `<line x1="${sx}" y1="${l2}" x2="${sx + 10 * SC}" y2="${l2}" stroke="${INK}" stroke-width="2"/>`,
  `<line x1="${sx}" y1="${l2 - 5}" x2="${sx}" y2="${l2 + 5}" stroke="${INK}" stroke-width="2"/>`,
  `<line x1="${sx + 10 * SC}" y1="${l2 - 5}" x2="${sx + 10 * SC}" y2="${l2 + 5}" stroke="${INK}" stroke-width="2"/>`,
  `<text x="${sx + 5 * SC}" y="${l2 - 12}" font-family="${FONT}" font-size="12" fill="${INK}" text-anchor="middle">10 m</text>`,
);

const svg = `<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 ${W} ${H}" width="${W}" height="${H}">\n${out.join("\n")}\n</svg>\n`;
const file = resolve(process.argv[2] ?? "../static/3d/xn2-plan.svg");
writeFileSync(file, svg, "utf-8");
console.log(`wrote ${file} (${W}x${H})`);
