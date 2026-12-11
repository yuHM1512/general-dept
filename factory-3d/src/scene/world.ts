// Scene content shared by the realtime viewer/video (Scene.tsx) and the Blender export
// (scripts/export-blender.ts): static instanced primitives + hanger loop definitions.
import * as THREE from "three";
import { mergeGeometries } from "three/examples/jsm/utils/BufferGeometryUtils.js";
import { safeNormals, Builder, rng } from "./builder";
import { edges, FLAT_LINES, LANES, ZONES, type Rect } from "./layout";
import { buildExterior, buildRoof, buildShell } from "./kit/building";
import { finishing, flatLine, hangerLane, laneRail, machineStore, RAIL_GAP } from "./kit/lines";
import { serviceRooms, storageAreas } from "./kit/areas";
import { buildStack } from "./kit/tower";

/** All static primitives; `opts.people` records workers instead of building their bodies. */
export function buildStatic(opts: { people?: boolean; realPeople?: boolean; diorama?: boolean } = {}) {
  const b = new Builder();
  if (opts.people) b.people = [];
  b.realPeople = opts.realPeople ?? true;
  b.animated = !!opts.diorama;
  const rnd = rng(29);
  if (opts.diorama) {
    // site at world y = 0 (separate random stream so the hall layout does not shift);
    // the hall incl. the 3-storey shell is raised to floor 2 by the renderer
    b.site = new Builder();
    buildExterior(b.site, rng(31), true);
    buildStack(b);
  } else buildExterior(b, rnd);
  buildShell(b, rnd);
  buildRoof(b, rnd);
  for (const l of LANES) hangerLane(b, l, rnd);
  const z = (id: string) => ZONES.find((q) => q.id === id)!.r;
  for (const f of FLAT_LINES) flatLine(b, z(f.zone), f.axis, f.rows, rnd);
  machineStore(b, z("luan1"), rnd);
  machineStore(b, z("luan2"), rnd);
  for (const zn of ZONES) if (zn.kind === "done") finishing(b, zn.r, rnd, zn.id === "dongthung" ? "pack" : "qc");
  storageAreas(b, rnd);
  serviceRooms(b, rnd);
  // yellow floor marking around production zones
  const outline = (r: Rect) => {
    const { x0, x1, z0, z1 } = edges(r);
    const w = 0.08;
    b.box("yellow", r.x, 0.012, z0, r.w, 0.012, w);
    b.box("yellow", r.x, 0.012, z1, r.w, 0.012, w);
    b.box("yellow", x0, 0.012, r.z, w, 0.012, r.d);
    b.box("yellow", x1, 0.012, r.z, w, 0.012, r.d);
  };
  for (const zn of ZONES) if (zn.kind !== "office") outline(zn.r);
  for (const l of LANES) outline(l.r);
  return b;
}

export function hangerGeometry() {
  const bar = new THREE.BoxGeometry(0.36, 0.03, 0.025);
  const hook = new THREE.TorusGeometry(0.035, 0.006, 6, 14, Math.PI * 1.3);
  hook.rotateZ(-0.2);
  hook.translate(0, 0.075, 0);
  const stem = new THREE.CylinderGeometry(0.005, 0.005, 0.05, 6);
  stem.translate(0, 0.03, 0);
  const jawL = new THREE.BoxGeometry(0.05, 0.07, 0.035);
  jawL.translate(-0.15, -0.045, 0);
  const jawR = jawL.clone();
  jawR.translate(0.3, 0, 0);
  return safeNormals(mergeGeometries([bar, hook, stem, jawL, jawR])!);
}

export function garmentGeometry() {
  // Jacket hanging from the clamp: shoulders, set-in sleeves, flared hem; soft (bevelled) cloth.
  const sh = new THREE.Shape();
  sh.moveTo(-0.07, 0);
  sh.quadraticCurveTo(0, -0.03, 0.07, 0); // neckline
  sh.lineTo(0.19, -0.04); // shoulder
  sh.lineTo(0.27, -0.36); // sleeve outer
  sh.lineTo(0.2, -0.38); // cuff
  sh.lineTo(0.165, -0.16); // underarm
  sh.quadraticCurveTo(0.17, -0.42, 0.2, -0.66); // side seam, slight flare
  sh.quadraticCurveTo(0, -0.69, -0.2, -0.66); // hem
  sh.quadraticCurveTo(-0.17, -0.42, -0.165, -0.16);
  sh.lineTo(-0.2, -0.38);
  sh.lineTo(-0.27, -0.36);
  sh.lineTo(-0.19, -0.04);
  sh.lineTo(-0.07, 0);
  const g = new THREE.ExtrudeGeometry(sh, {
    depth: 0.02,
    bevelEnabled: true,
    bevelThickness: 0.025,
    bevelSize: 0.012,
    bevelSegments: 3,
    curveSegments: 6,
  });
  g.translate(0, -0.07, -0.01);
  // gentle body volume: bulge the middle of the panel
  const pos = g.attributes.position as THREE.BufferAttribute;
  for (let i = 0; i < pos.count; i++) {
    const x = pos.getX(i);
    const y = pos.getY(i);
    const z = pos.getZ(i);
    const k = Math.max(0, 1 - Math.abs(x) / 0.2) * Math.min(1, Math.max(0, (-y - 0.1) / 0.3));
    pos.setZ(i, z * (1 + k * 1.6));
  }
  return safeNormals(g);
}

/** Hanger pitch along the rail loop (m). */
export const HANGER_SPACING = 0.32;

/** One closed rail loop per lane: centre x, straight z-range, perimeter and hanger count. */
export function hangerLoops() {
  return LANES.map((l) => {
    const r = laneRail(l);
    const straight = r.ze - r.zs;
    const per = 2 * straight + 2 * (RAIL_GAP * 2);
    return { ...r, straight, per, n: Math.floor(per / HANGER_SPACING) };
  });
}

/** Rail speed of lane `li` (m/s). */
export const laneSpeed = (li: number) => 0.38 + li * 0.03;

const CLOTH_COLORS = ["#262a33", "#1f2d47", "#34363b", "#6f5f45", "#3e4a3a", "#7a2f35"];
/** Each lane runs one style/colour, like a real line. */
export const laneClothColor = (li: number) => CLOTH_COLORS[li % CLOTH_COLORS.length];
/** ~25% of hangers return empty. */
export const hasCloth = (i: number, li: number) => (i * 7 + li) % 4 !== 0;
