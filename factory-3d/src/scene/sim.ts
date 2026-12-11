// Mô phỏng dòng chảy sản xuất liên tục (deterministic theo thời gian t — dùng chung cho viewer và video).
// Mọi vận chuyển trong xưởng đều đẩy tay (không có xe lái):
//   thang hàng → cửa chính (Cửa số 3) → xe đẩy BTP (thùng tôn) vào Phối hàng
//   → xe đẩy chia BTP từ Phối hàng ra đầu chuyền → chuyền treo: công nhân bấm nút gọi móc, lấy BTP xuống may,
//     treo lại, bấm nút trả móc → xe đẩy thành phẩm từ Hoàn thành sang Đóng thùng → đóng thùng thủ công
//   → xe đẩy thùng ra Cửa số 2 → thang hàng xuống kho thành phẩm (tầng 1). Xuất container: ngoài phạm vi XN2.
// Every agent is a rigid "assembly" of builder primitives (modelled facing +x at the origin) moved by a pure
// function of t, so renders are frame-exact and the camera can follow any agent. Animated people are
// flip-books: an assembly holds several tagged key poses and the pose function picks which are shown.
import * as THREE from "three";
import { Builder, rng, type Shape } from "./builder";
import type { MatKey } from "./materials";
import { BUILDING, edges, LANES, LIFT_GOODS, LIFT_MAIN, RAIL_GAP, SITE, SOUTH_ROAD, ZONES } from "./layout";
import { callStations, packPallets, packSlots, RAIL_Y } from "./kit/lines";
import { posedHuman, workerLook } from "./kit/people";
import { car } from "./kit/site";
import { laneClothColor } from "./world";

// ------------------------------------------------------------------------------------------------
// Paths

type P2 = [number, number];
export type Pose = {
  x: number;
  z: number;
  yaw: number;
  y?: number;
  load?: boolean;
  hidden?: boolean;
  /** Distance walked on the current leg (walking bob + stride flip-book). */
  walk?: number;
  /** Tags of the key-pose parts to show (untagged parts are always shown). */
  show?: string[];
};

/** Polyline with rounded corners, parametrised by arc length. */
export class Path {
  private pts: THREE.Vector2[] = [];
  private cum: number[] = [];
  readonly length: number;
  constructor(points: P2[], radius = 0) {
    const v = points.map(([x, z]) => new THREE.Vector2(x, z));
    const out: THREE.Vector2[] = [v[0]];
    for (let i = 1; i < v.length - 1; i++) {
      const a = v[i - 1], b = v[i], c = v[i + 1];
      const r = Math.min(radius, a.distanceTo(b) / 2, b.distanceTo(c) / 2);
      if (r < 0.05) {
        out.push(b);
        continue;
      }
      const p0 = b.clone().add(a.clone().sub(b).setLength(r));
      const p2 = b.clone().add(c.clone().sub(b).setLength(r));
      for (let k = 0; k <= 10; k++) {
        const u = k / 10;
        // quadratic Bézier p0 → b → p2
        out.push(p0.clone().multiplyScalar((1 - u) ** 2).add(b.clone().multiplyScalar(2 * u * (1 - u))).add(p2.clone().multiplyScalar(u * u)));
      }
    }
    out.push(v[v.length - 1]);
    let L = 0;
    for (let i = 0; i < out.length; i++) {
      if (i > 0) {
        const d = out[i].distanceTo(out[i - 1]);
        if (d < 1e-4) continue;
        L += d;
      }
      this.pts.push(out[i]);
      this.cum.push(L);
    }
    this.length = L;
  }
  /** Position + heading (three.js yaw: forward = (cos, 0, −sin)) at arc length s. */
  at(s: number, reverse = false): Pose {
    s = THREE.MathUtils.clamp(s, 0, this.length);
    let i = 1;
    while (i < this.cum.length - 1 && this.cum[i] < s) i++;
    const a = this.pts[i - 1], b = this.pts[i];
    const k = (s - this.cum[i - 1]) / Math.max(1e-6, this.cum[i] - this.cum[i - 1]);
    const dx = (b.x - a.x) * (reverse ? -1 : 1);
    const dz = (b.y - a.y) * (reverse ? -1 : 1);
    return { x: a.x + (b.x - a.x) * k, z: a.y + (b.y - a.y) * k, yaw: Math.atan2(-dz, dx) };
  }
}

const mod = (a: number, n: number) => ((a % n) + n) % n;
const smooth = (u: number) => u * u * (3 - 2 * u);
const lerpAngle = (a: number, b: number, k: number) => a + Math.atan2(Math.sin(b - a), Math.cos(b - a)) * k;

/** Distance covered after time τ on a leg of length L (trapezoidal speed profile). */
function trap(L: number, v: number, acc: number, tau: number) {
  let ta = v / acc;
  let vm = v;
  if (acc * ta * ta > L) {
    ta = Math.sqrt(L / acc);
    vm = acc * ta;
  }
  const T = 2 * ta + (L - acc * ta * ta) / vm;
  if (tau <= 0) return 0;
  if (tau >= T) return L;
  if (tau < ta) return 0.5 * acc * tau * tau;
  if (tau > T - ta) return L - 0.5 * acc * (T - tau) ** 2;
  return 0.5 * acc * ta * ta + vm * (tau - ta);
}
function legTime(L: number, v: number, acc: number) {
  let ta = v / acc;
  let vm = v;
  if (acc * ta * ta > L) {
    ta = Math.sqrt(L / acc);
    vm = acc * ta;
  }
  return 2 * ta + (L - acc * ta * ta) / vm;
}

type ShuttleOpts = {
  speed: number;
  acc?: number;
  waitA?: number;
  waitB?: number;
  phase?: number;
  loadOut?: boolean;
  loadBack?: boolean;
  /** Keep-right offset (m) while travelling, faded in/out over `keepRamp` m at both ends. */
  keep?: number;
  keepRamp?: number;
};
/**
 * Back-and-forth along a path: wait at A, go to B, wait at B, return. `loadOut`: carrying a load A→B.
 * Turns around (smoothly) during the waits.
 */
function shuttle(path: Path, o: ShuttleOpts) {
  const acc = o.acc ?? 0.8;
  const wa = o.waitA ?? 3;
  const wb = o.waitB ?? 3;
  const leg = legTime(path.length, o.speed, acc);
  const period = 2 * leg + wa + wb;
  const keep = o.keep ?? 0;
  const ramp = o.keepRamp ?? 2.5;
  const side = (p: Pose, s: number): Pose => {
    if (!keep) return p;
    const k = keep * smooth(THREE.MathUtils.clamp(Math.min(s, path.length - s) / ramp, 0, 1));
    return { ...p, x: p.x + Math.sin(p.yaw) * k, z: p.z + Math.cos(p.yaw) * k };
  };
  const fn = (t: number): Pose => {
    let u = mod(t + (o.phase ?? 0), period);
    const turn = (from: number, to: number, w: number, tt: number) => lerpAngle(from, to, smooth(THREE.MathUtils.clamp(tt / Math.min(1.6, w), 0, 1)));
    if (u < wa) {
      const p = path.at(0);
      return { ...p, yaw: turn(path.at(0, true).yaw, p.yaw, wa, u), load: o.loadBack };
    }
    u -= wa;
    if (u < leg) {
      const s = trap(path.length, o.speed, acc, u);
      return { ...side(path.at(s), s), load: o.loadOut, walk: s };
    }
    u -= leg;
    if (u < wb) {
      const p = path.at(path.length, true);
      return { ...p, yaw: turn(path.at(path.length).yaw, p.yaw, wb, u), load: o.loadOut };
    }
    u -= wb;
    const s = trap(path.length, o.speed, acc, u);
    return { ...side(path.at(path.length - s, true), s), load: o.loadBack, walk: s };
  };
  return { fn, period };
}


// ------------------------------------------------------------------------------------------------
// Assemblies

export type AsmItem = { shape: Shape; mat: MatKey; m: THREE.Matrix4; c?: string; load: boolean; tag?: string };
export type Assembly = { items: AsmItem[]; clip: boolean };

function collect(b: Builder, load: boolean, out: AsmItem[]) {
  const q = new THREE.Quaternion();
  const e = new THREE.Euler();
  for (const g of b.groups.values())
    for (const it of g.items) {
      q.setFromEuler(e.set(...(it.r ?? [0, 0, 0])));
      out.push({ shape: g.shape, mat: g.mat, m: new THREE.Matrix4().compose(new THREE.Vector3(...it.p), q, new THREE.Vector3(...it.s)), c: it.c, load, tag: it.tag });
    }
}
function assemble(base: (b: Builder) => void, load?: (b: Builder) => void, clip = false, baseYaw = 0): Assembly {
  const items: AsmItem[] = [];
  for (const [fn, isLoad] of [[base, false], [load, true]] as const) {
    if (!fn) continue;
    const b = new Builder();
    b.realPeople = true;
    fn(b);
    collect(b, isLoad, items);
  }
  if (baseYaw) {
    const r = new THREE.Matrix4().makeRotationY(baseYaw);
    for (const it of items) it.m.premultiply(r);
  }
  return { items, clip };
}

const wheel = (b: Builder, x: number, z: number, r: number, w: number) => b.cylZ("tire", x, r, z, r, w);

/** Xe container 40' (≈ 16.5 m) đỗ trước toà nhà — xuất hàng từ kho thành phẩm (ngoài phạm vi XN2). */
function containerTruck(b: Builder) {
  b.shadow(1.6, 0, 17.4, 3.0);
  b.box("machineDark", 1.0, 1.0, 0, 15.6, 0.25, 1.4);
  for (const x of [-5.9, -4.8, -3.7]) for (const s of [-1, 1]) wheel(b, x, s * 0.95, 0.5, 0.46);
  for (const x of [6.3, 7.6]) for (const s of [-1, 1]) wheel(b, x, s * 1.0, 0.5, 0.4);
  const C = "#a8322d";
  b.box("vehicle", -1.1, 2.65, 0, 12.2, 2.6, 2.44, C);
  for (let x = -7.0; x <= 4.8; x += 0.42) for (const s of [-1, 1]) b.box("tint", x, 2.65, s * 1.23, 0.12, 2.35, 0.04, "#8e2a26");
  b.box("tint", -7.21, 2.65, 0, 0.04, 2.5, 2.3, "#8e2a26");
  b.box("vehicle", 6.9, 2.15, 0, 2.3, 2.3, 2.45, "#e9eaec");
  b.box("vehicle", 7.85, 1.4, 0, 0.6, 0.9, 2.45, "#e9eaec");
  b.box("carGlass", 8.07, 2.55, 0, 0.04, 0.95, 2.2);
  for (const s of [-1, 1]) b.box("carGlass", 7.2, 2.6, s * 1.23, 1.2, 0.8, 0.03);
  for (const s of [-1, 1]) b.cyl("steel", 5.85, 1.2, s * 1.0, 0.09, 2.6);
  b.box("tint", 6.9, 3.36, 0, 2.0, 0.12, 2.3, "#1f4f9c");
  for (const s of [-1, 1]) b.box("led", 8.16, 1.2, s * 0.9, 0.02, 0.18, 0.3);
}

const SHIRTS = ["#ffffff", "#e3ecf7", "#ffffff", "#5a6272", "#dfe9e1", "#f2e8dc"];

/** Worker pushing or walking: stride key poses tagged a / b, standing pose tagged st. */
function pusher(b: Builder, rnd: () => number, variant: number, push: boolean) {
  const lk = workerLook(rnd);
  lk.shirt = SHIRTS[variant % SHIRTS.length];
  const sc = 0.97 + (variant % 3) * 0.03;
  posedHuman(b, push ? "anim_push_a" : "anim_walk_a", 0, 0, 0, 0, lk, "a", sc);
  posedHuman(b, push ? "anim_push_b" : "anim_walk_b", 0, 0, 0, 0, lk, "b", sc);
  posedHuman(b, variant % 2 ? "standing_b" : "standing_a", 0, 0, 0, 0, lk, "st", sc);
}
const STRIDE = 0.62;
/** Stride flip-book: which key pose to show for a pose returned by `shuttle`. */
const strideShow = (p: Pose): Pose => ({ ...p, show: [p.walk === undefined ? "st" : Math.floor(p.walk / STRIDE) % 2 ? "b" : "a"] });

/** Xe đẩy BTP: thùng tôn mạ kẽm hở nắp, tay đẩy cao, 4 bánh cao su (ảnh thực tế). Pusher at origin. */
const TUB = { x: 1.02, w: 1.05, d: 0.62, h: 0.55, y: 0.3 };
function tubTrolley(b: Builder, rnd: () => number, variant: number) {
  const { x, w, d, h, y } = TUB;
  b.shadow(x, 0, w + 0.35, d + 0.3);
  // tub: floor + 4 walls (open top), rolled rim
  b.box("steel", x, y, 0, w, 0.03, d);
  for (const s of [-1, 1]) {
    b.box("steel", x, y + h / 2, (s * d) / 2, w, h, 0.025);
    b.box("steel", x + (s * w) / 2, y + h / 2, 0, 0.025, h, d);
    b.box("alu", x, y + h, (s * d) / 2, w + 0.04, 0.03, 0.04);
    b.box("alu", x + (s * w) / 2, y + h, 0, 0.04, 0.03, d + 0.04);
  }
  b.box("machineDark", x, y - 0.05, 0, w - 0.1, 0.05, d - 0.1); // chassis
  // tall push handle at the back
  for (const s of [-1, 1]) b.box("alu", x - w / 2 - 0.06, y + 0.42, s * (d / 2 - 0.05), 0.03, 0.9, 0.03);
  b.box("alu", x - w / 2 - 0.08, y + 0.87, 0, 0.035, 0.035, d - 0.04);
  // 4 rubber wheels
  for (const sx of [-1, 1]) for (const sz of [-1, 1]) wheel(b, x + sx * (w / 2 - 0.12), sz * (d / 2 - 0.06), 0.11, 0.06);
  pusher(b, rnd, variant, true);
}
const BUNDLE = ["#2b2c31", "#1f2d47", "#7d6a4f", "#3e4a3a", "#6f5f45", "#5a3d3d", "#8a9bb0", "#c9c2b3"];
/** BTP: bó vải đã cắt (thân, tay, cổ…) xếp lớp trong thùng. */
function tubLoad(b: Builder, variant: number) {
  const { x, w, d, y, h } = TUB;
  for (let i = 0; i < 4; i++) {
    const c = BUNDLE[(variant * 3 + i) % BUNDLE.length];
    const bx = x + (i % 2 ? 0.24 : -0.22);
    const bz = i < 2 ? -0.13 : 0.14;
    b.on("tint", bx, y + 0.03, bz, w / 2 - 0.08, h - 0.08 - (i % 3) * 0.04, d / 2 - 0.06, c);
  }
  b.box("tint", x - 0.3, y + h - 0.05, 0.1, 0.18, 0.005, 0.12, "#f4f1e8"); // phiếu bó
}

/** Xe đẩy hàng sàn phẳng (chở thành phẩm / thùng carton). */
const FLAT = { x: 1.0, w: 1.1, d: 0.66, y: 0.2 };
function flatTrolley(b: Builder, rnd: () => number, variant: number) {
  const { x, w, d, y } = FLAT;
  b.shadow(x, 0, w + 0.35, d + 0.3);
  b.box("cabinet", x, y, 0, w, 0.04, d, "#3d6fb3");
  b.box("machineDark", x, y - 0.035, 0, w - 0.08, 0.03, d - 0.08);
  for (const s of [-1, 1]) b.box("alu", x - w / 2 + 0.02, y + 0.45, s * (d / 2 - 0.04), 0.03, 0.9, 0.03);
  b.box("alu", x - w / 2 + 0.02, y + 0.9, 0, 0.035, 0.035, d - 0.04);
  for (const sx of [-1, 1]) for (const sz of [-1, 1]) wheel(b, x + sx * (w / 2 - 0.1), sz * (d / 2 - 0.08), 0.075, 0.05);
  pusher(b, rnd, variant, true);
}
function flatGarments(b: Builder, variant: number) {
  const { x, y } = FLAT;
  for (let i = 0; i < 6; i++) {
    const c = BUNDLE[(variant + i) % BUNDLE.length];
    b.on("tint", x - 0.33 + (i % 3) * 0.33, y + 0.02 + Math.floor(i / 3) * 0.17, 0, 0.3, 0.15, 0.5, c);
  }
}
function flatCartons(b: Builder) {
  const { x, y } = FLAT;
  for (let l = 0; l < 2; l++)
    for (const sx of [-0.27, 0.27])
      for (const sz of [-0.165, 0.165]) {
        b.on("cardboard", x + sx, y + 0.02 + l * 0.36, sz, 0.5, 0.35, 0.32);
        b.box("tint", x + sx, y + 0.375 + l * 0.36, sz, 0.51, 0.004, 0.06, "#c9b48a");
      }
}

// ------------------------------------------------------------------------------------------------
// Scenario

export type Agent = { id: string; asm: Assembly; pose: (t: number) => Pose; ground?: boolean };

const zone = (id: string) => ZONES.find((z) => z.id === id)!.r;
const laneX = (id: string) => LANES.find((l) => l.id === id)!.r.x;

/** Common period (s) of the BTP distribution trolleys (equal periods → they never catch up on each other). */
export const CYCLE = 170;
const UPPER_AISLE = -16.83;
const KHO_AISLE = -31.86;
const EAST_AISLE = 39.9;

/**
 * Trolley shuttle with a fixed period: the waits absorb the difference in path length, so trolleys sharing an
 * aisle in the same direction keep their spacing forever.
 */
function fixedShuttle(path: Path, period: number, o: Omit<ShuttleOpts, "waitA" | "waitB"> & { split?: number }) {
  const travel = 2 * legTime(path.length, o.speed, o.acc ?? 0.8);
  const idle = Math.max(4, period - travel);
  const split = o.split ?? 0.5;
  return shuttle(path, { ...o, waitA: idle * split, waitB: idle * (1 - split) });
}

/**
 * Xe chia BTP (3 xe, chu kỳ chung CYCLE). Phases + wait splits are tuned offline (out/tune.ts) so no trolley
 * passes another one parked at a line head or at Phối hàng.
 */
export const DIST_TUNE = { phase: [0, 80, 0], split: [0.25, 0.5, 0.25] };
const DIST_LANES = ["c1a", "c1c", "c2a"] as const;
export function distribution(tune: { phase: number[]; split: number[] }) {
  return DIST_LANES.map((lane, i) => {
    const z0 = edges(zone("phoihang")).z0 - 1.0 - i * 2.2;
    const hx = laneX(lane) - 1.5;
    // park at the lane head on the lane side of the aisle
    const path = new Path([[KHO_AISLE, z0], [KHO_AISLE, UPPER_AISLE], [hx - 2.8, UPPER_AISLE], [hx - 1.0, UPPER_AISLE + 1.28], [hx, UPPER_AISLE + 1.28]], 1.0);
    return fixedShuttle(path, CYCLE, { speed: 1.05, acc: 0.5, loadOut: true, keep: 0.62, keepRamp: 2.5, phase: tune.phase[i], split: tune.split[i] }).fn;
  });
}

let cached: Agent[] | null = null;
export function agents(): Agent[] {
  if (cached) return cached;
  const rnd = rng(77);
  const list: Agent[] = [];
  const trolley = (id: string, path: Path, o: ShuttleOpts | { period: number; o: Parameters<typeof fixedShuttle>[2] }, base: (b: Builder) => void, load: (b: Builder) => void) => {
    const s = "period" in o ? fixedShuttle(path, o.period, o.o) : shuttle(path, o);
    list.push({ id, asm: assemble(base, load), pose: (t) => strideShow(s.fn(t)) });
  };

  // --- 1. BTP vào xưởng: thang hàng → cửa chính → Phối hàng (2 xe thùng tôn, mỗi xe một làn riêng) ----
  {
    const zl = edges(BUILDING).z1;
    const start = LIFT_MAIN.z1 - 2.0; // in front of the lift doors
    const phx = edges(zone("phoihang")).x1 + 2.7;
    const routes: [number, number][] = [
      [LIFT_MAIN.x - 1.45, zl - 1.15], // left lift → lane by the wall
      [LIFT_MAIN.x + 1.45, zl - 3.25], // right lift → inner lane
    ];
    for (const [i, [x, z]] of routes.entries()) {
      const path = new Path([[x, start], [x, z], [phx, z]], 1.2);
      trolley(`btp_in${i}`, path, { speed: 0.95, acc: 0.5, waitA: 14, waitB: 16, loadOut: true, phase: i * 47 }, (b) => tubTrolley(b, rnd, i), (b) => tubLoad(b, i));
    }
  }

  // --- 2. Chia BTP: Phối hàng → đầu chuyền (lối kho rồi lối đi trên), giữ làn phải, chu kỳ chung ---------
  for (const [i, fn] of distribution(DIST_TUNE).entries())
    list.push({ id: `btp${i}`, asm: assemble((b) => tubTrolley(b, rnd, 2 + i), (b) => tubLoad(b, 2 + i)), pose: (t) => strideShow(fn(t)) });

  // --- 3. Thành phẩm: Hoàn thành → Đóng thùng (xe sàn phẳng, mỗi xe một làn ở lối đi dưới) -------------
  {
    const routes: [string, number, number, number][] = [
      ["ht_c1c", edges(BUILDING).z1 - 1.1, 38.7, 0.3], // lane by the wall, ends north of Hút chỉ
      ["ht_t28", edges(BUILDING).z1 - 3.0, 36.4, 2.0],
    ];
    for (const [i, [from, zl, xe, gap]] of routes.entries()) {
      const r = zone(from);
      const path = new Path([[r.x, edges(r).z1 + 0.7], [r.x, zl], [xe, zl], [xe, edges(zone("dongthung")).z1 + gap]], 1.2);
      trolley(`fg${i}`, path, { speed: 1.0, acc: 0.5, waitA: 12, waitB: 9, loadOut: true, phase: 23 + i * 41 }, (b) => flatTrolley(b, rnd, 4 + i), (b) => flatGarments(b, i));
    }
  }

  // --- 4. Thùng thành phẩm: pallet Đóng thùng → Cửa số 2 → thang hàng xuống kho thành phẩm ---------------
  {
    const p = packPallets(zone("dongthung"))[0];
    const path = new Path([[EAST_AISLE, p.z + 0.7], [EAST_AISLE, -17.2], [LIFT_GOODS.x, -19.6], [LIFT_GOODS.x, LIFT_GOODS.z0 + 2.0]], 1.6);
    trolley("carton_out", path, { speed: 1.0, acc: 0.5, waitA: 14, waitB: 10, loadOut: true, keep: 0.45, keepRamp: 2.5, phase: 9 }, (b) => flatTrolley(b, rnd, 1), flatCartons);
  }

  // --- 5. Tổ trưởng / QC / kỹ thuật đi dọc các lối đi giữa chuyền -------------------------------------
  const walks: [P2[], number, number][] = [
    [[[-23.0, -13.6], [-23.0, 13.6]], 1.0, 5],
    [[[3.6, 13.4], [3.6, -13.4]], 0.95, 31],
    [[[12.66, -13.5], [12.66, 13.5]], 0.9, 44],
  ];
  for (const [i, [pts, v, ph]] of walks.entries()) {
    const s = shuttle(new Path(pts), { speed: v, acc: 1.2, waitA: 5 + i * 2, waitB: 6, phase: ph });
    list.push({ id: `walk${i}`, asm: assemble((b) => pusher(b, rnd, i + 2, false)), pose: (t) => strideShow(s.fn(t)) });
  }

  // --- 6. Chuyền treo: bấm nút gọi móc → móc vào trạm → lấy BTP xuống may → treo lại → bấm nút trả móc ----
  for (const st of callStations()) {
    const per = 44;
    const ph = st.k * 9.7;
    const u = (t: number) => mod(t + ph, per);
    const yaw = st.s > 0 ? Math.PI : 0; // operator faces the rail
    const ox = st.cx + st.s * 2.42;
    const reach = (v: number) => (v >= 0 && v < 2.5) || (v >= 6.5 && v < 8.5) || (v >= 30 && v < 34);
    const lk = workerLook(rnd);
    list.push({
      id: `op${st.k}`,
      asm: assemble((b) => {
        posedHuman(b, "seated_a", 0, 0, 0, 0, lk, "sit", 0.98);
        posedHuman(b, "anim_reach", 0, 0, 0, 0, lk, "reach", 0.98);
      }),
      pose: (t) => ({ x: ox, z: st.z, yaw, show: [reach(u(t)) ? "reach" : "sit"] }),
    });
    // pendant light: amber = calling, green = sending
    const lx = st.cx + st.s * 1.9;
    const lz = st.z - st.s * 0.12 + 0.04;
    list.push({
      id: `lamp${st.k}`,
      asm: assemble((b) => {
        b.sph("led", 0, 0, 0, 0.025, "#ffb020", 1, "call");
        b.sph("led", 0, 0, 0, 0.025, "#39e46b", 1, "send");
      }),
      pose: (t) => {
        const v = u(t);
        const show = v < 6.5 ? ["call"] : v >= 32.5 && v < 38 ? ["send"] : [];
        return { x: lx, z: lz, y: 1.68, yaw: 0, show, hidden: !show.length };
      },
    });
    // hanger leaving the loop along the branch rail
    const xr = st.cx + st.s * RAIL_GAP;
    const xb = st.cx + st.s * 1.88;
    const color = laneClothColor(st.lane);
    list.push({
      id: `hook${st.k}`,
      asm: assemble(
        (b) => {
          b.box("steel", 0, -0.02, 0, 0.012, 0.14, 0.012);
          b.box("tint", 0, -0.12, 0, 0.05, 0.08, 0.26, "#e85aa0");
        },
        (b) => b.box("tint", 0, -0.58, 0, 0.03, 0.42, 0.34, color),
      ),
      pose: (t) => {
        const v = u(t);
        if (v < 2.5 || v >= 38) return { x: xr, z: st.z, yaw: 0, hidden: true };
        const k = v < 6.5 ? smooth((v - 2.5) / 4) : v < 34 ? 1 : 1 - smooth((v - 34) / 4);
        const y = RAIL_Y - 0.12 + (2.05 - 0.12 - (RAIL_Y - 0.12)) * k;
        return { x: xr + (xb - xr) * k, y: y, z: st.z, yaw: 0, load: v < 7 || v >= 32 };
      },
    });
    // the cut pieces: hanger → table (sewn) → back on the hanger
    const tx = st.cx + st.s * 2.02;
    list.push({
      id: `piece${st.k}`,
      asm: assemble((b) => b.box("tint", 0, 0, 0, 0.32, 0.03, 0.36, color)),
      pose: (t) => {
        const v = u(t);
        if (v < 6.5 || v >= 32) return { x: tx, z: st.z, yaw: 0, hidden: true };
        const up = { x: xb, y: 1.45 };
        const dn = { x: tx, y: 0.8 };
        const k = v < 8.5 ? smooth((v - 6.5) / 2) : v < 30 ? 1 : 1 - smooth((v - 30) / 2);
        const sew = v >= 8.5 && v < 30 ? Math.sin(((v - 8.5) / 21.5) * Math.PI) * st.s * -0.14 : 0;
        return { x: up.x + (dn.x - up.x) * k + sew, y: up.y + (dn.y - up.y) * k + Math.sin(k * Math.PI) * 0.15, z: st.z - st.s * 0.05, yaw: 0 };
      },
    });
  }

  // --- 7. Đóng thùng thủ công: công nhân lấy sản phẩm gấp sẵn bỏ vào thùng carton ----------------------
  for (const [i, sl] of packSlots(zone("dongthung")).entries()) {
    const from = { x: sl.x + 0.2, z: sl.z + 0.45, y: 0.98 };
    const to = { x: sl.x, z: sl.z - 0.4, y: 1.02 };
    list.push({
      id: `pack${i}`,
      asm: assemble((b) => b.box("tint", 0, 0, 0, 0.3, 0.04, 0.24, BUNDLE[(i + 2) % BUNDLE.length])),
      pose: (t) => {
        const v = mod(t + i * 2.1, 6);
        if (v > 2.4) return { x: from.x, z: from.z, y: from.y, yaw: 0 };
        const k = smooth(v / 2.4);
        return { x: from.x + (to.x - from.x) * k, z: from.z + (to.z - from.z) * k, y: from.y + (to.y - from.y) * k + Math.sin(k * Math.PI) * 0.25, yaw: k * 0.6, hidden: v > 2.3 };
      },
    });
  }

  // --- ngoài toà nhà: container chờ xuất (kho thành phẩm tầng 1) + xe trên đường công cộng --------------
  {
    const asm = assemble(containerTruck);
    list.push({ id: "container", asm, ground: true, pose: () => ({ x: 9.5, z: edges(BUILDING).z1 + 4.6, yaw: Math.PI }) });
  }
  {
    const colors = ["#e8e8e5", "#1f2226", "#8e959c", "#24406d", "#5d0f17", "#c7c9cb"];
    const L = SITE.x1 - SITE.x0 + 40;
    for (let k = 0; k < 5; k++) {
      const east = k % 2 === 0;
      const z = SOUTH_ROAD.z + (east ? 2.2 : -2.2);
      const v = 8 + (k % 3) * 1.5;
      const asm = assemble((b) => car(b, 0, 0, colors[k]), undefined, true, Math.PI / 2);
      list.push({
        id: `car${k}`,
        asm,
        ground: true,
        pose: (t) => {
          const u = mod(t * v + k * 47, L);
          const x = east ? SITE.x0 - 20 + u : SITE.x1 + 20 - u;
          return { x, z, yaw: east ? 0 : Math.PI };
        },
      });
    }
  }

  cached = list;
  return list;
}

/** Pose of one agent at time t (camera follow shots). Hall agents are in hall coordinates. */
export function agentPose(id: string, t: number): Pose | null {
  const a = agents().find((q) => q.id === id);
  return a ? a.pose(t) : null;
}

/** Island clipping planes for vehicles driving off the cut edges. */
export const SITE_CLIP = [
  new THREE.Plane(new THREE.Vector3(1, 0, 0), -SITE.x0),
  new THREE.Plane(new THREE.Vector3(-1, 0, 0), SITE.x1),
  new THREE.Plane(new THREE.Vector3(0, 0, 1), -SITE.z0),
  new THREE.Plane(new THREE.Vector3(0, 0, -1), SITE.z1),
];
