// Renders the moving agents of fleet.ts: one InstancedMesh per (shape, material, clipped) across all
// agents; matrices are recomposed from the agents' poses whenever t changes.
import * as THREE from "three";
import { useLayoutEffect, useMemo, useRef } from "react";
import { useThree } from "@react-three/fiber";
import { GEOM } from "./builder";
import { bevelDepthMaterial, bevelVariant } from "./bevel";
import { mats, NO_SHADOW, type MatKey } from "./materials";
import { agents, SITE_CLIP, type AsmItem } from "./sim";

type Slot = { agent: number; item: AsmItem };
type Group = { key: string; shape: string; mat: MatKey; clip: boolean; slots: Slot[]; colored: boolean };

const clipCache = new Map<THREE.Material, THREE.Material>();
function clipped<M extends THREE.Material>(m: M): M {
  let c = clipCache.get(m) as M | undefined;
  if (!c) {
    c = m.clone() as M;
    c.onBeforeCompile = m.onBeforeCompile;
    const key = m.customProgramCacheKey();
    c.customProgramCacheKey = () => `${key}|clip`;
    c.clippingPlanes = SITE_CLIP;
    c.clipShadows = true;
    clipCache.set(m, c);
  }
  return c;
}

const _m = new THREE.Matrix4();
const _q = new THREE.Quaternion();
const _p = new THREE.Vector3();
const _one = new THREE.Vector3(1, 1, 1);
const _zero = new THREE.Matrix4().makeScale(0, 0, 0);
const _up = new THREE.Vector3(0, 1, 0);

/** `ground`: agents on the site (world y); otherwise agents in the hall (rendered inside the raised group). */
export function Fleet({ t, ground = false }: { t: number; ground?: boolean }) {
  const gl = useThree((s) => s.gl);
  const list = useMemo(() => agents().filter((a) => !!a.ground === ground), [ground]);
  const groups = useMemo(() => {
    const map = new Map<string, Group>();
    list.forEach((a, ai) => {
      for (const it of a.asm.items) {
        const key = `${it.shape}:${it.mat}:${a.asm.clip ? 1 : 0}`;
        let g = map.get(key);
        if (!g) map.set(key, (g = { key, shape: it.shape, mat: it.mat, clip: a.asm.clip, slots: [], colored: false }));
        g.slots.push({ agent: ai, item: it });
        if (it.c) g.colored = true;
      }
    });
    return [...map.values()];
  }, [list]);
  const refs = useRef<(THREE.InstancedMesh | null)[]>([]);

  useLayoutEffect(() => {
    gl.localClippingEnabled = true;
  }, [gl]);

  // colours never change
  useLayoutEffect(() => {
    const col = new THREE.Color();
    groups.forEach((g, gi) => {
      const mesh = refs.current[gi];
      if (!mesh || !g.colored) return;
      g.slots.forEach((s, i) => mesh.setColorAt(i, col.set(s.item.c ?? "#ffffff")));
      if (mesh.instanceColor) mesh.instanceColor.needsUpdate = true;
    });
  }, [groups]);

  useLayoutEffect(() => {
    const poses = list.map((a) => a.pose(t));
    const world = poses.map((p) => {
      const bob = p.walk !== undefined ? Math.abs(Math.sin(p.walk * 3.3)) * 0.018 : 0;
      _q.setFromAxisAngle(_up, p.yaw);
      _p.set(p.x, (p.y ?? 0) + bob, p.z);
      return new THREE.Matrix4().compose(_p, _q, _one);
    });
    groups.forEach((g, gi) => {
      const mesh = refs.current[gi];
      if (!mesh) return;
      g.slots.forEach((s, i) => {
        const p = poses[s.agent];
        const tag = s.item.tag;
        if (p.hidden || (s.item.load && !p.load) || (tag && !p.show?.includes(tag))) mesh.setMatrixAt(i, _zero);
        else mesh.setMatrixAt(i, _m.multiplyMatrices(world[s.agent], s.item.m));
      });
      mesh.instanceMatrix.needsUpdate = true;
    });
  }, [t, list, groups]);

  return (
    <>
      {groups.map((g, gi) => {
        const bevel = g.shape === "bbox";
        let mat: THREE.Material = mats()[g.mat];
        if (g.clip) mat = clipped(mat);
        if (bevel) mat = bevelVariant(mat);
        let depth: THREE.Material | undefined = bevel ? bevelDepthMaterial() : undefined;
        if (depth && g.clip) depth = clipped(depth);
        return (
          <instancedMesh
            key={g.key}
            ref={(m) => {
              refs.current[gi] = m;
            }}
            args={[GEOM[g.shape], mat, g.slots.length]}
            castShadow={!NO_SHADOW.has(g.mat)}
            receiveShadow
            frustumCulled={false}
            customDepthMaterial={depth}
          />
        );
      })}
    </>
  );
}
