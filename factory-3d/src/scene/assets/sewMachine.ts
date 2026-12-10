// Industrial sewing machine modelled with Sculta (scripts/sculta/sew-machine.mjs → build:assets).
import * as THREE from "three";
import { SEW_MACHINE } from "./sewMachine.gen";

type Part = { p: string; n: string; i: string; i32: boolean };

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
  return g;
}

/** Station-local metres: x = towards operator, y = up (0 = table top), z = along table (z < 0 = needle). */
export const sewMachineGeometry = () => ({
  body: decode(SEW_MACHINE.body),
  dark: decode(SEW_MACHINE.dark),
  steel: decode(SEW_MACHINE.steel),
});
