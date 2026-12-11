import * as THREE from "three";
import { Builder, type Shape, type V3 } from "../builder";
import { HUMANS, type HumanPart, type HumanVariant } from "../assets/people";
import type { MatKey } from "../materials";

type Rnd = () => number;
type Axis = "x" | "z";

const UP = new THREE.Vector3(0, 1, 0);

/**
 * Local frame on the floor: f = forward, y = up, s = right.
 * Lets props be modelled once in local coords and placed facing any direction.
 */
class Frame {
  readonly F: THREE.Vector3;
  readonly R: THREE.Vector3;
  readonly yawQ: THREE.Quaternion;
  /** Floor height of the frame (drivers sit on vehicles). */
  y0 = 0;
  constructor(
    public b: Builder,
    private x: number,
    private z: number,
    readonly yaw: number,
  ) {
    this.F = new THREE.Vector3(Math.cos(yaw), 0, -Math.sin(yaw));
    this.R = new THREE.Vector3(Math.sin(yaw), 0, Math.cos(yaw));
    this.yawQ = new THREE.Quaternion().setFromAxisAngle(UP, yaw);
  }
  static facing(b: Builder, x: number, z: number, fx: number, fz: number) {
    return new Frame(b, x, z, Math.atan2(-fz, fx));
  }
  p(f: number, y: number, s: number): V3 {
    return [this.x + this.F.x * f + this.R.x * s, this.y0 + y, this.z + this.F.z * f + this.R.z * s];
  }
  /** Primitive in local coords; size = [depth(f), height, width(s)]; pitch leans top forward. */
  put(shape: Shape, mat: MatKey, f: number, y: number, s: number, size: V3, pitch = 0, c?: string, tag?: string) {
    const q = this.yawQ.clone().multiply(new THREE.Quaternion().setFromAxisAngle(new THREE.Vector3(0, 0, 1), -pitch));
    this.b.addQ(shape, mat, this.p(f, y, s), size, q, c, tag);
  }
  /** Contact shadow in local coords (depth along f, width along s). */
  shadow(f: number, s: number, df: number, ds: number) {
    const [x, , z] = this.p(f, 0, s);
    this.b.shadow(x, z, df, ds, this.yaw);
  }
  /** Limb: cylinder between two local points, with a ball at the far joint. */
  seg(mat: MatKey, a: V3, c: V3, r: number, joint = true, shape: Shape = "cyl", col?: string) {
    const A = new THREE.Vector3(...this.p(...a));
    const C = new THREE.Vector3(...this.p(...c));
    const dir = C.clone().sub(A);
    const len = dir.length();
    const q = new THREE.Quaternion().setFromUnitVectors(UP, dir.normalize());
    const m = A.clone().add(C).multiplyScalar(0.5);
    this.b.addQ(shape, mat, [m.x, m.y, m.z], [r * 2, len, r * 2], q, col);
    if (joint) this.b.addQ("sph", mat, [C.x, C.y, C.z], [r * 2 * (shape === "taper" ? 0.8 : 1), r * 2 * (shape === "taper" ? 0.8 : 1), r * 2 * (shape === "taper" ? 0.8 : 1)], q, col);
  }
}

const capOf = (rnd: Rnd): MatKey => {
  const v = rnd();
  return v < 0.74 ? "capBlue" : v < 0.9 ? "capPink" : "capYellow";
};
const pick = <T,>(rnd: Rnd, xs: T[]) => xs[Math.floor(rnd() * xs.length) % xs.length];
const SKIN = ["#ffffff", "#f6e6d8", "#ecd4c0", "#fff2e6", "#e2c4ab"];
const SHIRT = ["#ffffff", "#ffffff", "#ffffff", "#ffffff", "#ffffff", "#e3ecf7", "#f3efe6", "#5a6272"];
const PANTS = ["#ffffff", "#c9d3e6", "#8c96a8", "#b9a7a0"]; // tints over dark navy
type Look = { skin: string; shirt: string; pants: string; cap: MatKey; bun: boolean };
const look = (rnd: Rnd): Look => ({ skin: pick(rnd, SKIN), shirt: pick(rnd, SHIRT), pants: pick(rnd, PANTS), cap: capOf(rnd), bun: rnd() < 0.75 });

/** Head at (f, y): skull, hair (+ bun), cloth mask, bouffant cap, ears. */
function head(fr: Frame, f: number, y: number, lk: Look, pitch: number, turn = 0) {
  fr.seg("skin", [f - 0.035, y - 0.2, turn * 0.2], [f - 0.005, y - 0.09, turn * 0.6], 0.048, false, "taper", lk.skin); // neck
  fr.put("sph", "skin", f, y, turn, [0.185, 0.225, 0.16], pitch, lk.skin);
  fr.put("sph", "hair", f - 0.045, y - 0.01, turn, [0.15, 0.2, 0.165], pitch);
  if (lk.bun) fr.put("sph", "hair", f - 0.12, y - 0.02, turn, [0.08, 0.09, 0.09], pitch);
  for (const s of [-1, 1]) fr.put("sph", "skin", f - 0.01, y - 0.01, turn + s * 0.08, [0.035, 0.055, 0.025], pitch, lk.skin);
  fr.put("sph", "mask", f + 0.062, y - 0.045, turn, [0.075, 0.105, 0.15], pitch);
  // bouffant cap: puffy dome slightly larger than the skull
  fr.put("sph", lk.cap, f - 0.015, y + 0.055, turn, [0.235, 0.15, 0.215], pitch);
  fr.put("sph", lk.cap, f - 0.02, y + 0.03, turn, [0.22, 0.06, 0.205], pitch);
}

/** Seated sewing operator facing (fx, fz), working at a 0.74 m table. */
const PART_MAT: Record<HumanPart, MatKey> = { skin: "skin", hair: "hair", shirt: "shirt", pants: "pants", shoes: "pants", eyes: "hair" };
const SEATED = HUMANS.filter((h) => h.kind === "seated");
const STANDING = HUMANS.filter((h) => h.kind === "standing");

/**
 * Realistic worker (MakeHuman mesh) at the frame origin, tinted with the worker's look, plus the
 * bouffant cap and cloth mask garment workers wear (photos).
 */
function human(fr: Frame, kind: "seated" | "standing", sc: number, lk: Look, x: number, z: number) {
  const pool = kind === "seated" ? SEATED : STANDING;
  if (!pool.length) return false;
  humanParts(fr, pool[Math.floor(hash2(x * 1.7, z * 2.3) * 977) % pool.length], sc, lk);
  return true;
}

function humanParts(fr: Frame, h: HumanVariant, sc: number, lk: Look, tag?: string) {
  for (const part of Object.keys(h.parts) as HumanPart[]) {
    const c = part === "skin" ? lk.skin : part === "shirt" ? lk.shirt : part === "pants" ? lk.pants : part === "shoes" ? "#2a2d33" : undefined;
    fr.put(`hum:${h.name}:${part}`, PART_MAT[part], 0, 0, 0, [sc, sc, sc], 0, c, tag);
  }
  // skull axis in the local f/y plane -> cap + mask follow the head tilt
  const [hf, hy] = [h.head[0] * sc, h.head[1] * sc];
  const [uf, uy] = [h.up[0], h.up[1]];
  const skull = Math.hypot(h.crown[0] - h.head[0], h.crown[1] - h.head[1]) * sc; // skull base → crown
  const pitch = Math.atan2(uf, uy);
  const at = (alongUp: number, fwd: number): [number, number] => [hf + uf * alongUp + uy * fwd, hy + uy * alongUp - uf * fwd];
  // bouffant cap: crown sits just inside the cap's top, brim around the hairline
  const capH = 0.175 * sc; // gathered cap covers the hair down to the ears
  const [cf, cy] = at(skull + 0.018 - capH / 2, -0.028);
  fr.put("sph", lk.cap, cf, cy, 0, [0.235 * sc, capH, 0.215 * sc], pitch, undefined, tag);
  const [mf, my] = at(skull * 0.28, 0.085 * sc);
  fr.put("sph", "mask", mf, my, 0, [0.07 * sc, 0.1 * sc, 0.135 * sc], pitch, undefined, tag);
}

/**
 * One key pose of an animated worker (simulation flip-book): MakeHuman variant `name` at (x, y, z)
 * facing `yaw`, parts tagged with `tag` so only the current pose is shown.
 */
export function posedHuman(b: Builder, name: string, x: number, y: number, z: number, yaw: number, lk: Look, tag?: string, sc = 1) {
  const h = HUMANS.find((v) => v.name === name);
  if (!h) return false;
  const fr = new Frame(b, x, z, yaw);
  fr.y0 = y;
  humanParts(fr, h, sc, lk, tag);
  return true;
}
export { look as workerLook, type Look };

export function seated(b: Builder, x: number, z: number, rnd: Rnd, fx = 0, fz = 0) {
  const fr = Frame.facing(b, x, z, fx, fz);
  const lk = look(rnd);
  const lean = 0.18 + rnd() * 0.16;
  const turn = (rnd() - 0.5) * 0.06;
  const sc = 0.94 + rnd() * 0.1; // body size variation
  fr.shadow(0.15, 0, 0.95, 0.75);
  // stool: white wooden bench-stool or blue plastic stool (photos)
  if (rnd() < 0.7) {
    fr.put("rbox", "stool", -0.02, 0.45, 0, [0.32, 0.035, 0.36]);
    for (const sf of [-1, 1]) for (const ss of [-1, 1]) fr.put("box", "stool", -0.02 + sf * 0.12, 0.215, ss * 0.14, [0.035, 0.43, 0.035]);
    for (const sf of [-1, 1]) fr.put("box", "stool", -0.02 + sf * 0.12, 0.12, 0, [0.03, 0.03, 0.28]);
  } else {
    fr.put("rbox", "basket", -0.02, 0.44, 0, [0.3, 0.04, 0.3]);
    fr.put("taper", "basket", -0.02, 0.21, 0, [0.3, 0.42, 0.3]);
  }
  if (b.people) {
    // export mode: record the worker, build the body into a throwaway builder so the random
    // sequence (and therefore the rest of the layout) stays identical to the web version
    b.people.push({ kind: "seated", x, z, yaw: fr.yaw, sc, lean, skin: lk.skin, shirt: lk.shirt, pants: lk.pants, cap: lk.cap });
    fr.b = new Builder();
  } else if (b.skipBody) {
    fr.b = new Builder(); // animated operator (simulation) sits on this stool
  } else if (b.realPeople && human(fr, "seated", sc, lk, x, z)) {
    fr.b = new Builder(); // primitive body below only keeps the random sequence identical
  }
  // pelvis + legs (tapered thigh/shin), shoes
  fr.put("sph", "pants", 0.02, 0.55, 0, [0.29 * sc, 0.19, 0.35 * sc], 0, lk.pants);
  for (const s of [-1, 1]) {
    const kf = 0.4 + rnd() * 0.06;
    const ks = s * (0.11 + rnd() * 0.03);
    const af = kf + 0.02 + (rnd() - 0.4) * 0.12;
    fr.seg("pants", [0.02, 0.55, s * 0.09], [kf, 0.54, ks], 0.078 * sc, true, "taper", lk.pants);
    fr.seg("pants", [kf, 0.54, ks], [af, 0.1, ks + s * 0.01], 0.06 * sc, false, "taper", lk.pants);
    fr.put("sph", "skin", af, 0.085, ks + s * 0.01, [0.06, 0.05, 0.06], 0, lk.skin);
    fr.put("rbox", "pants", af + 0.06, 0.035, ks + s * 0.01, [0.24, 0.07, 0.095], 0, "#2a2d33");
  }
  // torso leaning to the machine (shaped: waist, chest, shoulders)
  fr.put("torso", "shirt", 0.06, 0.86, 0, [0.25 * sc, 0.6 * sc, 0.38 * sc], lean, lk.shirt);
  fr.put("taper", "shirt", 0.06 + Math.sin(lean) * 0.27, 1.12 * sc, 0, [0.15, 0.03, 0.16], lean, lk.shirt); // collar
  const shY = 0.86 + 0.24 * sc * Math.cos(lean);
  const shF = 0.06 + Math.sin(lean) * 0.25;
  head(fr, shF + 0.07, shY + 0.21, lk, lean * 0.9 + 0.08, turn);
  // arms: short sleeve, forearms reaching to the presser foot
  for (const s of [-1, 1]) {
    const elF = shF + 0.12 + rnd() * 0.05;
    const handS = s * (0.08 + rnd() * 0.07);
    fr.seg("shirt", [shF - 0.01, shY - 0.02, s * 0.17 * sc], [shF + 0.05, shY - 0.13, s * 0.2 * sc], 0.062, false, "taper", lk.shirt);
    fr.seg("skin", [shF + 0.05, shY - 0.13, s * 0.2 * sc], [elF, 0.86, s * 0.21], 0.043, true, "taper", lk.skin);
    fr.seg("skin", [elF, 0.86, s * 0.21], [0.5, 0.8, handS], 0.036, false, "taper", lk.skin);
    fr.put("sph", "skin", 0.555, 0.79, handS, [0.1, 0.04, 0.075], 0, lk.skin);
  }
}

/** Standing worker (packing, spreading, supervisors). */
export function standing(b: Builder, x: number, z: number, rnd: Rnd, fx = 0, fz = 0) {
  const fr = Frame.facing(b, x, z, fx || 1, fz);
  const lk = look(rnd);
  const sc = 0.95 + rnd() * 0.1;
  const step = (rnd() - 0.5) * 0.2;
  fr.shadow(0.04, 0, 0.7, 0.6);
  if (b.people) {
    b.people.push({ kind: "standing", x, z, yaw: fr.yaw, sc, lean: 0, skin: lk.skin, shirt: lk.shirt, pants: lk.pants, cap: lk.cap });
    fr.b = new Builder();
  } else if (b.realPeople && human(fr, "standing", sc, lk, x, z)) {
    fr.b = new Builder();
  }
  for (const s of [-1, 1]) {
    const ff = s * step;
    fr.seg("pants", [0, 0.92 * sc, s * 0.09], [0.02 + ff * 0.5, 0.48 * sc, s * 0.1], 0.08, true, "taper", lk.pants);
    fr.seg("pants", [0.02 + ff * 0.5, 0.48 * sc, s * 0.1], [ff, 0.09, s * 0.1], 0.062, false, "taper", lk.pants);
    fr.put("rbox", "pants", ff + 0.06, 0.035, s * 0.1, [0.25, 0.07, 0.1], 0, "#2a2d33");
  }
  fr.put("sph", "pants", 0, 0.94 * sc, 0, [0.26, 0.2, 0.35], 0, lk.pants);
  fr.put("torso", "shirt", 0.01, 1.23 * sc, 0, [0.24, 0.6 * sc, 0.38], 0.05, lk.shirt);
  head(fr, 0.04, 1.64 * sc, lk, 0.08);
  const shY = 1.48 * sc;
  for (const s of [-1, 1]) {
    fr.seg("shirt", [0.01, shY, s * 0.17], [0.04, shY - 0.13, s * 0.21], 0.062, false, "taper", lk.shirt);
    fr.seg("skin", [0.04, shY - 0.13, s * 0.21], [0.1, shY - 0.38, s * 0.22], 0.043, true, "taper", lk.skin);
    fr.seg("skin", [0.1, shY - 0.38, s * 0.22], [0.34, shY - 0.47, s * 0.14], 0.036, false, "taper", lk.skin);
    fr.put("sph", "skin", 0.38, shY - 0.48, s * 0.13, [0.09, 0.045, 0.07], 0, lk.skin);
  }
}

const SPOOLS = ["#f4f4f4", "#1f2a44", "#c23b3b", "#2b2b2b", "#d8c39a"];
const CUT = ["#2b2c31", "#1f2d47", "#34363b", "#6f5f45", "#3e4a3a", "#b9b2a5"];

/** Deterministic 0..1 hash of a floor position (stable per station, independent of the build order). */
function hash2(x: number, z: number) {
  const v = Math.sin(x * 12.9898 + z * 78.233) * 43758.5453;
  return v - Math.floor(v);
}

/**
 * Industrial lockstitch station: table, machine head (needle on the operator's left,
 * hand wheel on the right), thread stand, servo motor, pedal.
 * The operator faces (fx, fz); `along` is the table's long side.
 */
export function sewTable(b: Builder, x: number, z: number, along: Axis, len = 1.15, fx?: number, fz?: number) {
  // default: operator in front of the long side; ±1.5° yaw so rows are not CG-perfect
  const base = Frame.facing(b, x, z, fx ?? (along === "z" ? 1 : 0), fz ?? (along === "x" ? 1 : 0));
  const fr = new Frame(b, x, z, base.yaw + (hash2(z, x) - 0.5) * 0.05);
  const top = 0.74;
  const d = 0.6;
  fr.put("box", "tableTop", 0, top - 0.02, 0, [d, 0.04, len]);
  fr.shadow(0, 0, d + 0.45, len + 0.4);
  for (const s of [-1, 1]) {
    fr.put("box", "steel", 0, (top - 0.04) / 2, s * (len / 2 - 0.06), [d - 0.08, top - 0.04, 0.035]);
    fr.put("box", "steel", 0, 0.08, s * (len / 2 - 0.06), [d - 0.08, 0.035, 0.05]);
  }
  fr.put("box", "steel", 0.22, 0.35, 0, [0.03, 0.03, len - 0.15]);
  // servo motor + control box under the top, pedal on the floor
  fr.put("box", "machineDark", 0.05, top - 0.17, 0.18, [0.18, 0.13, 0.16]);
  fr.put("box", "machineDark", -0.05, top - 0.12, -0.22, [0.14, 0.08, 0.2]);
  fr.put("box", "machineDark", -0.12, 0.05, 0.05, [0.26, 0.04, 0.16], -0.25);
  // machine: Sculta-modelled casting (bevelled bed, arm, head, belt cover), dark parts
  // (hand wheel with spokes, face plate, servo panel, tension knobs) and steel parts
  // (needle/presser bar, foot, needle plate, bobbin winder, thread stand) — see scripts/sculta/
  const mf = -0.02;
  fr.put("sewBody", "machine", mf, top, 0, [1, 1, 1]);
  fr.put("sewDark", "machineDark", mf, top, 0, [1, 1, 1]);
  fr.put("sewSteel", "steel", mf, top, 0, [1, 1, 1]);
  // thread cones under the stand's cross bar (stand at s = 0.17, bar along f)
  for (const k of [0, 1]) {
    const c = SPOOLS[Math.floor(Math.abs(x * 7 + z * 13 + k * 3)) % SPOOLS.length];
    fr.put("cone", "tint", mf - 0.09 - k * 0.1, top + 0.06, 0.17, [0.07, 0.12, 0.07], 0, c);
  }
  // work on the table: a stack of cut pieces on the right, sometimes a finished bundle on the left
  const h = hash2(x, z);
  if (h < 0.85) fr.put("box", "tint", 0.06, top + 0.012, 0.42, [0.26, 0.02 + h * 0.03, 0.2], 0, CUT[Math.floor(h * 97) % CUT.length]);
  if (h > 0.45) fr.put("box", "tint", 0.02, top + 0.01, -0.44, [0.24, 0.02, 0.18], 0, CUT[Math.floor(h * 53) % CUT.length]);
  // small LED lamp under the arm
  fr.put("box", "led", mf + 0.04, top + 0.27, -0.06, [0.02, 0.01, 0.06]);
}
