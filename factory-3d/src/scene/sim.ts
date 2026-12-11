// Mô phỏng dòng chảy sản xuất liên tục (deterministic theo thời gian t — dùng chung cho viewer và video):
// xe tải giao BTP/phụ liệu → xe nâng đưa vào kho → xe đẩy BTP từ Phối hàng ra đầu chuyền → (chuyền treo)
// → xe đẩy thành phẩm từ Hoàn thành sang Đóng thùng → băng tải + dò kim → xe nâng ra Cửa số 2 → container.
// Every agent is a rigid "assembly" of builder primitives (modelled facing +x at the origin)
// moved by a pure function of t, so renders are frame-exact and the camera can follow any agent.
import * as THREE from "three";
import { Builder, type Shape } from "./builder";
import type { MatKey } from "./materials";
import {
  DOCK_IN_X,
  DOCK_OUT_X,
  edges,
  LANES,
  NORTH_ROAD,
  SITE,
  SOUTH_ROAD,
  WEST_ROAD,
  X,
  Z,
  ZONES,
} from "./layout";
import { packConveyor } from "./kit/lines";
import { driver, walker } from "./kit/people";
import { car } from "./kit/site";
import { rng } from "./builder";

// ------------------------------------------------------------------------------------------------
// Paths

type P2 = [number, number];
export type Pose = { x: number; z: number; yaw: number; y?: number; load?: boolean; hidden?: boolean; walk?: number };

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

type ShuttleOpts = { speed: number; acc?: number; waitA?: number; waitB?: number; phase?: number; loadOut?: boolean; loadBack?: boolean };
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
      return { ...path.at(s), load: o.loadOut, walk: s };
    }
    u -= leg;
    if (u < wb) {
      const p = path.at(path.length, true);
      return { ...p, yaw: turn(path.at(path.length).yaw, p.yaw, wb, u), load: o.loadOut };
    }
    u -= wb;
    const s = trap(path.length, o.speed, acc, u);
    return { ...path.at(path.length - s, true), load: o.loadBack, walk: s };
  };
  return { fn, period };
}

/** Piecewise eased motion through (t, s) keys inside a repeating cycle; hidden outside [first, last]. */
function scheduled(path: Path, keys: [number, number][], period: number) {
  return (t: number): Pose => {
    const u = mod(t, period);
    if (u < keys[0][0] || u > keys[keys.length - 1][0]) return { ...path.at(0), hidden: true };
    let i = 1;
    while (i < keys.length - 1 && keys[i][0] < u) i++;
    const [t0, s0] = keys[i - 1];
    const [t1, s1] = keys[i];
    const k = smooth(THREE.MathUtils.clamp((u - t0) / Math.max(1e-6, t1 - t0), 0, 1));
    return path.at(s0 + (s1 - s0) * k);
  };
}

// ------------------------------------------------------------------------------------------------
// Assemblies

export type AsmItem = { shape: Shape; mat: MatKey; m: THREE.Matrix4; c?: string; load: boolean };
export type Assembly = { items: AsmItem[]; clip: boolean };

function collect(b: Builder, load: boolean, out: AsmItem[]) {
  const q = new THREE.Quaternion();
  const e = new THREE.Euler();
  for (const g of b.groups.values())
    for (const it of g.items) {
      q.setFromEuler(e.set(...(it.r ?? [0, 0, 0])));
      out.push({ shape: g.shape, mat: g.mat, m: new THREE.Matrix4().compose(new THREE.Vector3(...it.p), q, new THREE.Vector3(...it.s)), c: it.c, load });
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

/** Xe tải thùng kín giao BTP / phụ liệu (≈ 7.6 m), origin = centre of the cargo box. */
function boxTruck(b: Builder) {
  b.shadow(0.3, 0, 8.4, 2.9);
  b.box("machineDark", 0.3, 0.75, 0, 7.4, 0.25, 1.6);
  for (const x of [-1.9, -0.9]) for (const s of [-1, 1]) wheel(b, x, s * 0.95, 0.48, 0.42);
  for (const s of [-1, 1]) wheel(b, 3.0, s * 1.0, 0.48, 0.32);
  b.box("vehicle", -0.75, 2.2, 0, 5.3, 2.4, 2.4, "#f4f4f2");
  b.box("tint", -0.75, 1.45, 1.21, 5.3, 0.32, 0.02, "#1f4f9c");
  b.box("tint", -0.75, 1.45, -1.21, 5.3, 0.32, 0.02, "#1f4f9c");
  b.box("tint", -0.75, 1.82, 1.21, 5.3, 0.08, 0.02, "#d22b2b");
  b.box("tint", -0.75, 1.82, -1.21, 5.3, 0.08, 0.02, "#d22b2b");
  b.box("vehicle", 2.95, 1.9, 0, 1.9, 1.9, 2.3, "#2f5fa8");
  b.box("vehicle", 3.65, 1.25, 0, 0.6, 0.7, 2.35, "#2f5fa8");
  b.box("carGlass", 3.92, 2.25, 0, 0.04, 0.8, 2.1);
  for (const s of [-1, 1]) b.box("carGlass", 3.1, 2.3, s * 1.16, 1.0, 0.7, 0.03);
  for (const s of [-1, 1]) b.box("led", 3.97, 1.1, s * 0.85, 0.02, 0.16, 0.3);
  b.box("machineDark", 3.98, 0.75, 0, 0.1, 0.22, 2.3);
}

/** Xe container 40' (≈ 16.5 m), origin = centre of the container. */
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

/** Xe nâng (forklift) with driver; `load` = pallet of cartons on the forks. Origin = body centre. */
function forklift(b: Builder, rnd: () => number) {
  b.shadow(0.3, 0, 2.9, 1.6);
  for (const s of [-1, 1]) {
    wheel(b, 0.55, s * 0.52, 0.27, 0.22);
    wheel(b, -0.75, s * 0.5, 0.22, 0.18);
  }
  b.box("tint", 0, 0.62, 0, 1.75, 0.6, 1.1, "#e8a317");
  b.box("machineDark", -0.85, 0.75, 0, 0.35, 0.75, 1.08); // counterweight
  b.box("tint", -0.15, 0.98, 0, 0.6, 0.12, 0.7, "#1c1d20"); // seat base
  for (const sx of [-0.65, 0.45]) for (const s of [-1, 1]) b.box("steel", sx, 1.55, s * 0.5, 0.06, 1.3, 0.06);
  b.box("steel", -0.1, 2.22, 0, 1.2, 0.05, 1.05);
  for (const s of [-1, 1]) b.box("machineDark", 0.98, 1.2, s * 0.32, 0.1, 2.3, 0.1);
  b.box("machineDark", 0.98, 2.3, 0, 0.1, 0.1, 0.74);
  b.box("machineDark", 1.06, 0.5, 0, 0.08, 0.5, 0.9);
  for (const s of [-1, 1]) b.box("steel", 1.62, 0.12, s * 0.3, 1.15, 0.05, 0.12);
  b.sph("led", -0.62, 2.3, 0.45, 0.06, "#ffb020");
  driver(b, -0.2, 1.04, 0, rnd, 1, 0);
}
function forkLoad(b: Builder) {
  b.box("pallet", 1.62, 0.22, 0, 1.1, 0.14, 1.0);
  for (let l = 0; l < 2; l++)
    for (const sx of [-0.28, 0.28]) for (const sz of [-0.24, 0.24]) b.box("cardboard", 1.62 + sx, 0.5 + l * 0.42, sz, 0.54, 0.4, 0.46);
}

/** Xe đẩy BTP pushed by a worker (worker at origin, trolley ahead). */
function trolleyBase(b: Builder, rnd: () => number, variant: number) {
  const x = 0.95, w = 1.2, d = 0.62;
  b.shadow(x, 0, w + 0.4, d + 0.4);
  for (const sx of [-1, 1]) for (const sz of [-1, 1]) b.on("steel", x + (sx * w) / 2, 0.12, (sz * d) / 2, 0.035, 0.95, 0.035);
  for (const y of [0.25, 0.65, 1.05]) b.on("steel", x, y, 0, w, 0.025, d);
  b.on("cabinet", x + w / 2, 0.15, 0, 0.025, 0.9, d);
  b.box("steel", x - w / 2 - 0.05, 1.0, 0, 0.04, 0.04, d);
  for (const sx of [-1, 1]) for (const sz of [-1, 1]) b.cyl("machineDark", x + (sx * w) / 2.3, 0, (sz * d) / 2.3, 0.055, 0.11);
  walker(b, rnd, variant);
}
const BUNDLE = ["#2b2c31", "#1f2d47", "#7d6a4f", "#3e4a3a", "#6f5f45", "#5a3d3d"];
function trolleyLoad(b: Builder, variant: number, finished: boolean) {
  const x = 0.95;
  for (const [i, y] of [0.28, 0.68, 1.08].entries()) {
    const c = BUNDLE[(variant + i) % BUNDLE.length];
    if (finished) for (const sx of [-0.33, 0, 0.33]) b.on("tint", x + sx, y, 0, 0.3, 0.12 + ((i + variant) % 3) * 0.04, 0.46, c);
    else b.on("tint", x, y, 0, 1.05, 0.16 + ((i * 7 + variant) % 3) * 0.05, 0.52, c);
  }
}

function carton(b: Builder) {
  b.box("cardboard", 0, 0.2, 0, 0.55, 0.4, 0.45);
  b.box("tint", 0, 0.401, 0, 0.56, 0.005, 0.07, "#c9b48a"); // tape
}

// ------------------------------------------------------------------------------------------------
// Scenario

export type Agent = { id: string; asm: Assembly; pose: (t: number) => Pose };

const zone = (id: string) => ZONES.find((z) => z.id === id)!.r;
const laneX = (id: string) => LANES.find((l) => l.id === id)!.r.x;

/** Logistics cycle (s): container at Cửa số 2 for [18, 150], box truck at the BTP door for [40, 150]. */
export const CYCLE = 170;
const NEAR_LANE = NORTH_ROAD.z + 2; // eastbound lane, cargo side facing the hall
const NB_LANE = WEST_ROAD.x + 2.2; // northbound lane of the west road
const UPPER_AISLE = (Z(202) + Z(245)) / 2;
const BOTTOM_AISLE = (Z(764) + Z(846)) / 2;
const KHO_AISLE = (X(318) + X(372)) / 2;

const FAR_LANE = NORTH_ROAD.z - 2; // second eastbound lane, used to pass a docked truck

/** Box truck: west road → near lane → BTP door; leaves on the far lane (passes the docked container). */
function inboundRoute() {
  const head: P2[] = [[NB_LANE, SITE.z1 + 14], [NB_LANE, NEAR_LANE], [DOCK_IN_X + 0.75, NEAR_LANE]];
  const path = new Path([...head, [DOCK_IN_X + 12, NEAR_LANE], [DOCK_IN_X + 22, FAR_LANE], [SITE.x1 + 22, FAR_LANE]], 7);
  return { path, stop: new Path(head, 7).length };
}
/** Container truck: far lane past the BTP door, pulls in to Cửa số 2, leaves east. */
function outboundRoute() {
  const stopX = DOCK_OUT_X - 1.1;
  const head: P2[] = [[NB_LANE, SITE.z1 + 14], [NB_LANE, FAR_LANE], [stopX - 26, FAR_LANE], [stopX - 14, NEAR_LANE], [stopX, NEAR_LANE]];
  const path = new Path([...head, [SITE.x1 + 22, NEAR_LANE]], 7);
  return { path, stop: new Path(head, 7).length };
}

let cached: Agent[] | null = null;
export function agents(): Agent[] {
  if (cached) return cached;
  const rnd = rng(77);
  const list: Agent[] = [];

  // --- trucks ---------------------------------------------------------------------------------
  {
    const { path, stop } = outboundRoute();
    list.push({
      id: "container",
      asm: assemble(containerTruck, undefined, true),
      pose: scheduled(path, [[0, 0], [18, stop], [150, stop], [167, path.length]], CYCLE),
    });
  }
  {
    const { path, stop } = inboundRoute();
    list.push({
      id: "truck",
      asm: assemble(boxTruck, undefined, true),
      pose: scheduled(path, [[20, 0], [40, stop], [150, stop], [169, path.length]], CYCLE),
    });
  }

  // --- forklifts: shuttle only while their truck is docked (whole round trips) -----------------
  const dockedShuttle = (path: Path, o: ShuttleOpts, from: number, to: number) => {
    const s = shuttle(path, o);
    const n = Math.max(1, Math.floor((to - from) / s.period));
    const parked = s.fn(0);
    return (t: number): Pose => {
      const u = mod(t, CYCLE) - from;
      if (u < 0 || u > n * s.period) return parked;
      return s.fn(u);
    };
  };
  {
    // BTP / phụ liệu: truck → door → kho aisle (drop at Máy dự phòng / Phụ liệu)
    const path = new Path([[-31.0, 5.0], [-31.0, -14], [DOCK_IN_X, -19], [DOCK_IN_X, NEAR_LANE + 3.75]], 2.2);
    list.push({
      id: "forkIn",
      asm: assemble((b) => forklift(b, rnd), forkLoad),
      pose: dockedShuttle(path, { speed: 2.4, acc: 1.0, waitA: 3.5, waitB: 4.5, loadBack: true }, 43, 148),
    });
  }
  {
    // thành phẩm: outfeed pallet (Đóng thùng) → Cửa số 2 → container
    const c = packConveyor(zone("dongthung"));
    const path = new Path([[c.x, c.zb - 2.2], [DOCK_OUT_X, -12], [DOCK_OUT_X, -19], [DOCK_OUT_X, NEAR_LANE + 3.75]], 2.5);
    list.push({
      id: "forkOut",
      asm: assemble((b) => forklift(b, rnd), forkLoad),
      pose: dockedShuttle(path, { speed: 2.4, acc: 1.0, waitA: 4.5, waitB: 3.5, loadOut: true }, 21, 148),
    });
  }

  // --- xe đẩy BTP: Phối hàng → đầu chuyền ------------------------------------------------------
  const btpStart: P2 = [KHO_AISLE - 0.85, edges(zone("phoihang")).z0 + 2.2];
  for (const [i, lane] of (["c1a", "c1c", "c2a"] as const).entries()) {
    const path = new Path([btpStart, [KHO_AISLE - 0.85, UPPER_AISLE], [laneX(lane) - 1.4, UPPER_AISLE]], 1.2);
    const s = shuttle(path, { speed: 1.0, acc: 0.6, waitA: 9, waitB: 8, loadOut: true, phase: i * 61 });
    list.push({ id: `btp${i}`, asm: assemble((b) => trolleyBase(b, rnd, i), (b) => trolleyLoad(b, i, false)), pose: s.fn });
  }

  // --- xe đẩy thành phẩm: Hoàn thành → Đóng thùng ---------------------------------------------
  const pack = zone("dongthung");
  for (const [i, from] of (["ht_c1c", "ht_t28"] as const).entries()) {
    const r = zone(from);
    const x = r.x;
    const z1 = edges(r).z1;
    const path = new Path(
      [[x, z1 + 0.9], [x + 1.6, BOTTOM_AISLE + 0.5], [edges(pack).x0 - 1.9, BOTTOM_AISLE + 0.5], [edges(pack).x0 - 1.9, pack.z + 0.4]],
      1.4,
    );
    const s = shuttle(path, { speed: 1.0, acc: 0.6, waitA: 10, waitB: 7, loadOut: true, phase: 23 + i * 47 });
    list.push({ id: `fg${i}`, asm: assemble((b) => trolleyBase(b, rnd, 3 + i), (b) => trolleyLoad(b, 2 + i, true)), pose: s.fn });
  }

  // --- people walking the aisles (tổ trưởng, QC, kỹ thuật) -------------------------------------
  const walks: [P2[], number, number][] = [
    [[[-27, BOTTOM_AISLE - 0.9], [34, BOTTOM_AISLE - 0.9]], 1.05, 0],
    [[[-26, UPPER_AISLE + 0.75], [32, UPPER_AISLE + 0.75]], 1.0, 17],
    [[[(X(880) + X(980)) / 2, -13.5], [(X(880) + X(980)) / 2, 14]], 0.95, 5],
    [[[(X(438) + X(537)) / 2 + 0.4, 13.5], [(X(438) + X(537)) / 2 + 0.4, -13]], 1.0, 31],
    [[[(X(1053) + X(1121)) / 2, -13.5], [(X(1053) + X(1121)) / 2, 13.5]], 0.9, 44],
  ];
  for (const [i, [pts, v, ph]] of walks.entries()) {
    const s = shuttle(new Path(pts), { speed: v, acc: 1.5, waitA: 4 + (i % 3) * 3, waitB: 5, phase: ph });
    list.push({ id: `walk${i}`, asm: assemble((b) => walker(b, rnd, i + 6)), pose: s.fn });
  }

  // --- cartons on the packing conveyor --------------------------------------------------------
  {
    const c = packConveyor(pack);
    const len = c.za - c.zb;
    const v = 0.22;
    const per = len / v;
    const asm = assemble(carton);
    for (let k = 0; k < 6; k++)
      list.push({
        id: `carton${k}`,
        asm,
        pose: (t) => {
          const u = mod(t + (k * per) / 6, per);
          return { x: c.x, z: c.za - u * v, y: c.y, yaw: Math.PI / 2 };
        },
      });
  }

  // --- traffic on the public road (south) -----------------------------------------------------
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

/** Pose of one agent at time t (camera follow shots). */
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
