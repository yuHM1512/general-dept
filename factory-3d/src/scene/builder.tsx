import * as THREE from "three";
import { useLayoutEffect, useRef } from "react";
import { mats, NO_SHADOW, type MatKey } from "./materials";

export type V3 = [number, number, number];
export type Shape = "box" | "cyl" | "sph" | "cone" | "taper" | "torso" | "sewHead" | "rbox" | "decal";
type Item = { p: V3; s: V3; r?: V3; c?: string };
type Group = { key: string; shape: Shape; mat: MatKey; items: Item[] };

/** Replace zero/NaN normals from degenerate triangles (they poison SSAO with NaNs). */
export function safeNormals<G extends THREE.BufferGeometry>(g: G): G {
  g.computeVertexNormals();
  const n = g.attributes.normal as THREE.BufferAttribute;
  for (let i = 0; i < n.count; i++) {
    const x = n.getX(i), y = n.getY(i), z = n.getZ(i);
    const l = Math.hypot(x, y, z);
    if (!(l > 1e-6)) n.setXYZ(i, 0, 1, 0);
    else n.setXYZ(i, x / l, y / l, z / l);
  }
  n.needsUpdate = true;
  return g;
}

/** Human torso (hips → waist → chest → shoulders), unit height/diameter, centred. */
function torsoGeometry() {
  const prof: [number, number][] = [
    [0, 0], [0.3, 0.01], [0.42, 0.05], [0.45, 0.13], [0.4, 0.33], [0.38, 0.42],
    [0.43, 0.58], [0.47, 0.72], [0.48, 0.82], [0.42, 0.92], [0.24, 0.98], [0.1, 1],
  ];
  const g = new THREE.LatheGeometry(prof.map(([r, y]) => new THREE.Vector2(r, y)), 18);
  g.translate(0, -0.5, 0);
  return safeNormals(g);
}

/**
 * Industrial lockstitch machine head (JUKI/JACK/Brother style): bed, pillar, arm and
 * needle head as one curved silhouette, extruded 1 m along x (scale x = machine depth).
 * Units are metres in y/z; z<0 = needle head (operator's left).
 */
function sewHeadGeometry() {
  const sh = new THREE.Shape();
  sh.moveTo(-0.24, 0);
  sh.lineTo(0.24, 0);
  sh.lineTo(0.24, 0.05);
  sh.lineTo(0.215, 0.058);
  sh.quadraticCurveTo(0.235, 0.18, 0.228, 0.29); // pillar back, slight belly
  sh.quadraticCurveTo(0.225, 0.345, 0.17, 0.348); // rounded arm shoulder
  sh.lineTo(-0.19, 0.345);
  sh.quadraticCurveTo(-0.236, 0.343, -0.236, 0.3); // head top corner
  sh.lineTo(-0.232, 0.105);
  sh.quadraticCurveTo(-0.23, 0.095, -0.215, 0.095);
  sh.lineTo(-0.125, 0.095);
  sh.quadraticCurveTo(-0.115, 0.1, -0.115, 0.115);
  sh.lineTo(-0.115, 0.215);
  sh.quadraticCurveTo(-0.11, 0.228, -0.09, 0.228); // throat corner
  sh.lineTo(0.08, 0.228);
  sh.quadraticCurveTo(0.125, 0.225, 0.128, 0.18); // pillar front curve
  sh.lineTo(0.135, 0.06);
  sh.lineTo(0.14, 0.05);
  sh.lineTo(-0.24, 0.05);
  sh.lineTo(-0.24, 0);
  const g = new THREE.ExtrudeGeometry(sh, { depth: 1, bevelEnabled: false, curveSegments: 6 });
  g.translate(0, 0, -0.5);
  // (sx, y, ez) → (−ez, y, sx): extrusion becomes local x (machine depth), outline lies in y/z
  g.applyMatrix4(new THREE.Matrix4().set(0, 0, -1, 0, 0, 1, 0, 0, 1, 0, 0, 0, 0, 0, 0, 1));
  return safeNormals(g);
}

/** Box with softened edges (cabinets, bins, stool seats). */
function roundedBox() {
  const bev = 0.06;
  const h = 0.5 - bev; // outline half-size (bevel grows it back to 0.5)
  const r = 0.1;
  const a = h - r;
  const sh = new THREE.Shape();
  sh.moveTo(-a, -h);
  sh.lineTo(a, -h);
  sh.quadraticCurveTo(h, -h, h, -a);
  sh.lineTo(h, a);
  sh.quadraticCurveTo(h, h, a, h);
  sh.lineTo(-a, h);
  sh.quadraticCurveTo(-h, h, -h, a);
  sh.lineTo(-h, -a);
  sh.quadraticCurveTo(-h, -h, -a, -h);
  const g = new THREE.ExtrudeGeometry(sh, { depth: 1 - 2 * bev, bevelEnabled: true, bevelSize: bev, bevelThickness: bev, bevelSegments: 2, curveSegments: 3 });
  g.translate(0, 0, -0.5 + bev);
  g.rotateX(-Math.PI / 2);
  return safeNormals(g);
}

const GEOM: Record<Shape, THREE.BufferGeometry> = {
  box: new THREE.BoxGeometry(1, 1, 1),
  cyl: new THREE.CylinderGeometry(0.5, 0.5, 1, 14),
  sph: new THREE.SphereGeometry(0.5, 16, 12),
  cone: new THREE.ConeGeometry(0.5, 1, 9),
  taper: new THREE.CylinderGeometry(0.4, 0.5, 1, 12),
  torso: torsoGeometry(),
  sewHead: sewHeadGeometry(),
  rbox: roundedBox(),
  decal: new THREE.PlaneGeometry(1, 1).rotateX(-Math.PI / 2),
};

/**
 * Collects static primitives grouped by (shape, material); each group is drawn as a
 * single InstancedMesh. All coordinates are world-space metres.
 */
export class Builder {
  groups = new Map<string, Group>();

  private add(shape: Shape, mat: MatKey, p: V3, s: V3, r?: V3, c?: string) {
    const key = `${shape}:${mat}`;
    let g = this.groups.get(key);
    if (!g) this.groups.set(key, (g = { key, shape, mat, items: [] }));
    g.items.push({ p, s, r, c });
  }

  /** Any primitive with an arbitrary orientation (used by articulated props). */
  addQ(shape: Shape, mat: MatKey, p: V3, s: V3, q: THREE.Quaternion, c?: string) {
    const e = new THREE.Euler().setFromQuaternion(q);
    this.add(shape, mat, p, s, [e.x, e.y, e.z], c);
  }

  /** Soft contact shadow on the floor (w × d metres, axis-aligned unless ry). */
  shadow(x: number, z: number, w: number, d: number, ry = 0) {
    this.add("decal", "contact", [x, 0.016, z], [w, 1, d], ry ? [0, ry, 0] : undefined);
  }

  /** Box by centre. */
  box(mat: MatKey, x: number, y: number, z: number, w: number, h: number, d: number, c?: string, ry = 0) {
    this.add("box", mat, [x, y, z], [w, h, d], ry ? [0, ry, 0] : undefined, c);
  }
  /** Box standing on y0. */
  on(mat: MatKey, x: number, y0: number, z: number, w: number, h: number, d: number, c?: string, ry = 0) {
    this.box(mat, x, y0 + h / 2, z, w, h, d, c, ry);
  }
  /** Vertical cylinder standing on y0. */
  cyl(mat: MatKey, x: number, y0: number, z: number, r: number, h: number, c?: string) {
    this.add("cyl", mat, [x, y0 + h / 2, z], [r * 2, h, r * 2], undefined, c);
  }
  /** Horizontal cylinder along x, by centre. */
  cylX(mat: MatKey, x: number, y: number, z: number, r: number, len: number, c?: string) {
    this.add("cyl", mat, [x, y, z], [r * 2, len, r * 2], [0, 0, Math.PI / 2], c);
  }
  /** Horizontal cylinder along z, by centre. */
  cylZ(mat: MatKey, x: number, y: number, z: number, r: number, len: number, c?: string) {
    this.add("cyl", mat, [x, y, z], [r * 2, len, r * 2], [Math.PI / 2, 0, 0], c);
  }
  sph(mat: MatKey, x: number, y: number, z: number, r: number, c?: string, sy = 1) {
    this.add("sph", mat, [x, y, z], [r * 2, r * 2 * sy, r * 2], undefined, c);
  }
  cone(mat: MatKey, x: number, y0: number, z: number, r: number, h: number, c?: string) {
    this.add("cone", mat, [x, y0 + h / 2, z], [r * 2, h, r * 2], undefined, c);
  }
}

function Batch({ group }: { group: Group }) {
  const ref = useRef<THREE.InstancedMesh>(null);
  useLayoutEffect(() => {
    const mesh = ref.current!;
    const o = new THREE.Object3D();
    const col = new THREE.Color();
    const hasColor = group.items.some((i) => i.c);
    group.items.forEach((it, i) => {
      o.position.set(...it.p);
      o.rotation.set(...(it.r ?? [0, 0, 0]));
      o.scale.set(...it.s);
      o.updateMatrix();
      mesh.setMatrixAt(i, o.matrix);
      if (hasColor) mesh.setColorAt(i, col.set(it.c ?? "#ffffff"));
    });
    mesh.instanceMatrix.needsUpdate = true;
    if (mesh.instanceColor) mesh.instanceColor.needsUpdate = true;
    mesh.computeBoundingSphere();
    mesh.computeBoundingBox();
  }, [group]);
  const shadow = !NO_SHADOW.has(group.mat);
  return (
    <instancedMesh
      ref={ref}
      args={[GEOM[group.shape], mats()[group.mat], group.items.length]}
      castShadow={shadow}
      receiveShadow
    />
  );
}

export function Batches({ builder }: { builder: Builder }) {
  return (
    <>
      {[...builder.groups.values()].map((g) => (
        <Batch key={g.key} group={g} />
      ))}
    </>
  );
}

/** Deterministic PRNG — renders must be identical frame to frame. */
export function rng(seed: number) {
  let a = seed >>> 0;
  return () => {
    a = (a + 0x6d2b79f5) >>> 0;
    let t = a;
    t = Math.imul(t ^ (t >>> 15), t | 1);
    t ^= t + Math.imul(t ^ (t >>> 7), t | 61);
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
