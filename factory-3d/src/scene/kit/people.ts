import * as THREE from "three";
import type { Builder, Shape, V3 } from "../builder";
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
  constructor(
    private b: Builder,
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
    return [this.x + this.F.x * f + this.R.x * s, y, this.z + this.F.z * f + this.R.z * s];
  }
  /** Primitive in local coords; size = [depth(f), height, width(s)]; pitch leans top forward. */
  put(shape: Shape, mat: MatKey, f: number, y: number, s: number, size: V3, pitch = 0, c?: string) {
    const q = this.yawQ.clone().multiply(new THREE.Quaternion().setFromAxisAngle(new THREE.Vector3(0, 0, 1), -pitch));
    this.b.addQ(shape, mat, this.p(f, y, s), size, q, c);
  }
  /** Limb: cylinder between two local points, with a ball at the far joint. */
  seg(mat: MatKey, a: V3, c: V3, r: number, joint = true) {
    const A = new THREE.Vector3(...this.p(...a));
    const C = new THREE.Vector3(...this.p(...c));
    const dir = C.clone().sub(A);
    const len = dir.length();
    const q = new THREE.Quaternion().setFromUnitVectors(UP, dir.normalize());
    const m = A.clone().add(C).multiplyScalar(0.5);
    this.b.addQ("cyl", mat, [m.x, m.y, m.z], [r * 2, len, r * 2], q);
    if (joint) this.b.sph(mat, C.x, C.y, C.z, r);
  }
}

const capOf = (rnd: Rnd): MatKey => {
  const v = rnd();
  return v < 0.74 ? "capBlue" : v < 0.9 ? "capPink" : "capYellow";
};

function head(fr: Frame, f: number, y: number, rnd: Rnd, pitch: number) {
  fr.seg("skin", [f - 0.03, y - 0.17, 0], [f, y - 0.08, 0], 0.045, false); // neck
  fr.put("sph", "skin", f, y, 0, [0.19, 0.23, 0.17], pitch);
  fr.put("sph", "hair", f - 0.05, y - 0.02, 0, [0.15, 0.2, 0.16], pitch);
  fr.put("sph", "mask", f + 0.065, y - 0.04, 0, [0.07, 0.1, 0.15], pitch);
  fr.put("sph", capOf(rnd), f - 0.01, y + 0.07, 0, [0.24, 0.13, 0.22], pitch);
}

/** Seated sewing operator facing (fx, fz), working at a 0.74 m table. */
export function seated(b: Builder, x: number, z: number, rnd: Rnd, fx = 0, fz = 0) {
  const fr = Frame.facing(b, x, z, fx, fz);
  const lean = 0.2 + rnd() * 0.12;
  // stool (white wooden, as in the photos)
  fr.put("box", "stool", -0.02, 0.45, 0, [0.32, 0.035, 0.36]);
  for (const sf of [-1, 1]) for (const ss of [-1, 1]) fr.put("box", "stool", -0.02 + sf * 0.12, 0.215, ss * 0.14, [0.035, 0.43, 0.035]);
  // pelvis + legs
  fr.put("sph", "pants", 0.02, 0.54, 0, [0.28, 0.17, 0.34]);
  for (const s of [-1, 1]) {
    fr.seg("pants", [0.02, 0.54, s * 0.09], [0.42, 0.53, s * 0.12], 0.07);
    fr.seg("pants", [0.42, 0.53, s * 0.12], [0.46, 0.09, s * 0.13], 0.058);
    fr.put("box", "pants", 0.52, 0.04, s * 0.13, [0.24, 0.08, 0.1], 0, "#1d2229");
  }
  // torso leaning to the machine
  fr.put("sph", "shirt", 0.07, 0.84, 0, [0.25, 0.6, 0.38], lean);
  const shY = 1.02;
  const shF = 0.07 + Math.sin(lean) * 0.2;
  head(fr, shF + 0.06, shY + 0.2, rnd, lean * 0.8);
  // arms: short sleeve, forearms on the table
  for (const s of [-1, 1]) {
    fr.seg("shirt", [shF, shY, s * 0.18], [shF + 0.06, shY - 0.1, s * 0.2], 0.058, false);
    fr.seg("skin", [shF + 0.06, shY - 0.1, s * 0.2], [shF + 0.18, 0.84, s * 0.21], 0.042);
    fr.seg("skin", [shF + 0.18, 0.84, s * 0.21], [0.52, 0.8, s * (0.09 + rnd() * 0.05)], 0.036);
    fr.put("sph", "skin", 0.57, 0.79, s * 0.1, [0.1, 0.045, 0.07]);
  }
}

/** Standing worker (packing, spreading, supervisors). */
export function standing(b: Builder, x: number, z: number, rnd: Rnd, fx = 0, fz = 0) {
  const fr = Frame.facing(b, x, z, fx || 1, fz);
  for (const s of [-1, 1]) {
    fr.seg("pants", [0, 0.9, s * 0.09], [0.02, 0.47, s * 0.1], 0.075);
    fr.seg("pants", [0.02, 0.47, s * 0.1], [0, 0.08, s * 0.1], 0.06);
    fr.put("box", "pants", 0.06, 0.04, s * 0.1, [0.25, 0.08, 0.1], 0, "#1d2229");
  }
  fr.put("sph", "pants", 0, 0.92, 0, [0.26, 0.2, 0.34]);
  fr.put("sph", "shirt", 0.02, 1.2, 0, [0.25, 0.6, 0.38], 0.08);
  head(fr, 0.06, 1.6, rnd, 0.1);
  for (const s of [-1, 1]) {
    fr.seg("shirt", [0.03, 1.4, s * 0.18], [0.06, 1.28, s * 0.21], 0.058, false);
    fr.seg("skin", [0.06, 1.28, s * 0.21], [0.12, 1.08, s * 0.22], 0.042);
    fr.seg("skin", [0.12, 1.08, s * 0.22], [0.36, 1.0, s * 0.14], 0.036);
  }
}

const SPOOLS = ["#f4f4f4", "#1f2a44", "#c23b3b", "#2b2b2b", "#d8c39a"];

/**
 * Industrial lockstitch station: table, machine head (needle on the operator's left,
 * hand wheel on the right), thread stand, servo motor, pedal.
 * The operator faces (fx, fz); `along` is the table's long side.
 */
export function sewTable(b: Builder, x: number, z: number, along: Axis, len = 1.15, fx?: number, fz?: number) {
  // default: operator in front of the long side
  const fr = Frame.facing(b, x, z, fx ?? (along === "z" ? 1 : 0), fz ?? (along === "x" ? 1 : 0));
  const top = 0.74;
  const d = 0.6;
  fr.put("box", "tableTop", 0, top - 0.02, 0, [d, 0.04, len]);
  for (const s of [-1, 1]) {
    fr.put("box", "steel", 0, (top - 0.04) / 2, s * (len / 2 - 0.06), [d - 0.08, top - 0.04, 0.035]);
    fr.put("box", "steel", 0, 0.08, s * (len / 2 - 0.06), [d - 0.08, 0.035, 0.05]);
  }
  fr.put("box", "steel", 0.22, 0.35, 0, [0.03, 0.03, len - 0.15]);
  // servo motor + control box under the top, pedal on the floor
  fr.put("box", "machineDark", 0.05, top - 0.17, 0.18, [0.18, 0.13, 0.16]);
  fr.put("box", "machineDark", -0.05, top - 0.12, -0.22, [0.14, 0.08, 0.2]);
  fr.put("box", "machineDark", -0.12, 0.05, 0.05, [0.26, 0.04, 0.16], -0.25);
  // machine head (cream/white body, grey details) — 0.06 m behind the table front
  const mf = -0.02;
  fr.put("box", "machine", mf, top + 0.025, 0, [0.18, 0.05, 0.48]); // bed
  fr.put("box", "machine", mf + 0.01, top + 0.19, 0.17, [0.13, 0.3, 0.11]); // pillar
  fr.put("box", "machine", mf + 0.01, top + 0.33, 0.0, [0.12, 0.11, 0.42]); // arm
  fr.put("box", "machine", mf + 0.015, top + 0.24, -0.17, [0.12, 0.22, 0.1]); // head
  fr.put("box", "machineDark", mf + 0.06, top + 0.25, -0.17, [0.015, 0.12, 0.07]); // face plate / panel
  fr.put("cyl", "steel", mf + 0.035, top + 0.1, -0.19, [0.012, 0.1, 0.012]); // needle bar
  fr.put("box", "steel", mf + 0.04, top + 0.055, -0.19, [0.05, 0.012, 0.03]); // presser foot
  // hand wheel (axis along s)
  const hw = new THREE.Quaternion()
    .copy(fr.yawQ)
    .multiply(new THREE.Quaternion().setFromAxisAngle(new THREE.Vector3(1, 0, 0), Math.PI / 2));
  b.addQ("cyl", "machineDark", fr.p(mf + 0.01, top + 0.3, 0.25), [0.13, 0.03, 0.13], hw);
  // control panel on the arm
  fr.put("box", "monitor", mf + 0.07, top + 0.34, 0.05, [0.01, 0.05, 0.1]);
  // thread stand at the back right with spools
  fr.put("cyl", "steel", mf - 0.2, top + 0.3, 0.32, [0.012, 0.6, 0.012]);
  fr.put("box", "steel", mf - 0.2, top + 0.6, 0.32, [0.02, 0.01, 0.2]);
  for (const s of [-0.06, 0.06]) {
    const c = SPOOLS[Math.floor(Math.abs(x * 7 + z * 13 + s * 50)) % SPOOLS.length];
    fr.put("cone", "tint", mf - 0.2, top + 0.1, 0.32 + s, [0.07, 0.12, 0.07], 0, c);
  }
  // small LED lamp under the arm
  fr.put("box", "led", mf + 0.04, top + 0.27, -0.06, [0.02, 0.01, 0.06]);
}
