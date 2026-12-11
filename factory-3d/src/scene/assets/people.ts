// Realistic garment workers (MPFB / MakeHuman, CC0) decimated for the browser:
// blender/make_people.py → blender/export_people_web.py → people.gen.ts.
import * as THREE from "three";
import { PEOPLE } from "./people.gen";

type Part = { p: string; n: string; i: string; i32: boolean };
export type HumanPart = "skin" | "hair" | "shirt" | "pants" | "shoes" | "eyes";

function bytes(b64: string) {
  const s = atob(b64);
  const out = new Uint8Array(s.length);
  for (let k = 0; k < s.length; k++) out[k] = s.charCodeAt(k);
  return out.buffer;
}

function decode(part: Part) {
  const g = new THREE.BufferGeometry();
  g.setAttribute("position", new THREE.BufferAttribute(new Float32Array(bytes(part.p)), 3));
  g.setAttribute("normal", new THREE.BufferAttribute(new Float32Array(bytes(part.n)), 3));
  const idx = bytes(part.i);
  g.setIndex(new THREE.BufferAttribute(part.i32 ? new Uint32Array(idx) : new Uint16Array(idx), 1));
  g.computeBoundingSphere();
  return g;
}

export type HumanVariant = {
  name: string;
  kind: "seated" | "standing" | "anim";
  /** Base of the skull and skull axis (local frame: x forward, y up, z right). */
  head: [number, number, number];
  /** Top of the skull/hair on the skull axis. */
  crown: [number, number, number];
  up: [number, number, number];
  parts: Partial<Record<HumanPart, THREE.BufferGeometry>>;
};

export const HUMANS: HumanVariant[] = Object.entries(PEOPLE).map(([name, v]) => ({
  name,
  kind: v.kind,
  head: [...v.head] as [number, number, number],
  crown: [...v.crown] as [number, number, number],
  up: [...v.up] as [number, number, number],
  parts: Object.fromEntries(Object.entries(v.parts).map(([k, p]) => [k, decode(p as Part)])),
}));
