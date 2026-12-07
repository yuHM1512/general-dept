import * as THREE from "three";
import { useLayoutEffect, useRef } from "react";
import { mats, NO_SHADOW, type MatKey } from "./materials";

export type V3 = [number, number, number];
export type Shape = "box" | "cyl" | "sph" | "cone";
type Item = { p: V3; s: V3; r?: V3; c?: string };
type Group = { key: string; shape: Shape; mat: MatKey; items: Item[] };

const GEOM: Record<Shape, THREE.BufferGeometry> = {
  box: new THREE.BoxGeometry(1, 1, 1),
  cyl: new THREE.CylinderGeometry(0.5, 0.5, 1, 14),
  sph: new THREE.SphereGeometry(0.5, 14, 10),
  cone: new THREE.ConeGeometry(0.5, 1, 9),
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
