// Export the XN2 scene for the Blender (Cycles) version:
//   out/blender/scene.glb  — every static primitive group realised in world space, one mesh per
//                            (material, shape), instance colours as COLOR_0; plus the hanger and
//                            garment meshes (local space) for the animated rail loops.
//   out/blender/scene.json — camera path + roof fade per frame, rail loops, floors, sun.
// Coordinates stay three.js (Y-up, metres); the Blender glTF importer converts to Z-up and
// blender/build_scene.py converts the JSON the same way.
// Usage: npm run export:blender   (then: npm run blender:build)
import * as THREE from "three";
import { mkdirSync, writeFileSync } from "node:fs";
import { resolve } from "node:path";
import { bevelBoxGeometry, BEVEL_RADIUS } from "../src/scene/bevel";
import { GEOM } from "../src/scene/builder";
import { AISLES, ANNEX, BUILDING, edges, LANES, PARAPET_H } from "../src/scene/layout";
import { RAIL_Y } from "../src/scene/kit/lines";
import { droneAt, DURATION_S, roofOpacity } from "../src/scene/timeline";
import { buildStatic, garmentGeometry, hangerGeometry, hangerLoops, hasCloth, laneClothColor, laneSpeed } from "../src/scene/world";

const OUT = resolve(process.argv[2] ?? "out/blender");
const FPS = 30;
const SKIP = new Set(["contact"]); // baked contact-shadow decals: Cycles computes real ones

type MeshOut = { name: string; mat: string; pos: Float32Array; nor: Float32Array; col: Float32Array | null; idx: Uint32Array };

const unitBevel = bevelBoxGeometry();

/** Realise one (shape, material) group: every instance transformed into world space. */
function realise(key: string, shape: string, mat: string, items: { p: number[]; s: number[]; r?: number[]; c?: string }[]): MeshOut {
  const geo = shape === "bbox" ? unitBevel : (GEOM as Record<string, THREE.BufferGeometry>)[shape];
  const P = geo.attributes.position as THREE.BufferAttribute;
  const N = geo.attributes.normal as THREE.BufferAttribute;
  const I = geo.index ? Array.from(geo.index.array as ArrayLike<number>) : [...Array(P.count).keys()];
  const nv = P.count, ni = I.length, n = items.length;
  const pos = new Float32Array(nv * n * 3);
  const nor = new Float32Array(nv * n * 3);
  const hasCol = items.some((i) => i.c);
  const col = hasCol ? new Float32Array(nv * n * 3) : null;
  const idx = new Uint32Array(ni * n);
  const m = new THREE.Matrix4(), q = new THREE.Quaternion(), e = new THREE.Euler(), s = new THREE.Vector3();
  const nm = new THREE.Matrix3();
  const v = new THREE.Vector3(), nn = new THREE.Vector3(), c = new THREE.Color();
  items.forEach((it, k) => {
    e.set(...((it.r ?? [0, 0, 0]) as [number, number, number]));
    q.setFromEuler(e);
    s.set(...(it.s as [number, number, number]));
    m.compose(new THREE.Vector3(...(it.p as [number, number, number])), q, s);
    nm.getNormalMatrix(m);
    const rOnly = new THREE.Matrix4().makeRotationFromQuaternion(q);
    // bevel band in world units, same as the realtime shader (src/scene/bevel.ts)
    const r = Math.min(BEVEL_RADIUS, 0.3 * Math.min(Math.abs(s.x), Math.abs(s.y), Math.abs(s.z)));
    if (hasCol) c.set(it.c ?? "#ffffff"); // three.Color.set(hex) → linear working space
    for (let i = 0; i < nv; i++) {
      const o = (k * nv + i) * 3;
      nn.fromBufferAttribute(N, i);
      if (shape === "bbox") {
        v.fromBufferAttribute(P, i);
        v.set(
          Math.sign(v.x) * (0.5 - r / Math.abs(s.x)) + (nn.x * r) / Math.abs(s.x),
          Math.sign(v.y) * (0.5 - r / Math.abs(s.y)) + (nn.y * r) / Math.abs(s.y),
          Math.sign(v.z) * (0.5 - r / Math.abs(s.z)) + (nn.z * r) / Math.abs(s.z),
        ).applyMatrix4(m);
        nn.applyMatrix4(rOnly).normalize();
      } else {
        v.fromBufferAttribute(P, i).applyMatrix4(m);
        nn.applyMatrix3(nm).normalize();
      }
      pos[o] = v.x; pos[o + 1] = v.y; pos[o + 2] = v.z;
      nor[o] = nn.x; nor[o + 1] = nn.y; nor[o + 2] = nn.z;
      if (col) { col[o] = c.r; col[o + 1] = c.g; col[o + 2] = c.b; }
    }
    for (let j = 0; j < ni; j++) idx[k * ni + j] = I[j] + k * nv;
  });
  return { name: key.replace(":", "__"), mat, pos, nor, col, idx };
}

function localMesh(name: string, mat: string, geo: THREE.BufferGeometry): MeshOut {
  const P = geo.attributes.position.array as Float32Array;
  const N = geo.attributes.normal.array as Float32Array;
  const I = geo.index ? Uint32Array.from(geo.index.array as ArrayLike<number>) : Uint32Array.from([...Array(P.length / 3).keys()]);
  return { name, mat, pos: Float32Array.from(P), nor: Float32Array.from(N), col: null, idx: I };
}

/** Minimal glTF 2.0 binary writer (positions, normals, optional vertex colours, uint32 indices). */
function writeGlb(meshes: MeshOut[], file: string) {
  const mats = [...new Set(meshes.map((m) => m.mat))];
  const chunks: Buffer[] = [];
  let byteLength = 0;
  const bufferViews: object[] = [];
  const accessors: object[] = [];
  const push = (arr: Float32Array | Uint32Array, target: number, type: string, ctype: number, minmax = false) => {
    const buf = Buffer.from(arr.buffer, arr.byteOffset, arr.byteLength);
    const pad = (4 - (buf.length % 4)) % 4;
    bufferViews.push({ buffer: 0, byteOffset: byteLength, byteLength: buf.length, target });
    chunks.push(buf, Buffer.alloc(pad));
    byteLength += buf.length + pad;
    const comps = type === "VEC3" ? 3 : 1;
    const acc: Record<string, unknown> = { bufferView: bufferViews.length - 1, componentType: ctype, count: arr.length / comps, type };
    if (minmax) {
      const mn = [Infinity, Infinity, Infinity], mx = [-Infinity, -Infinity, -Infinity];
      for (let i = 0; i < arr.length; i++) { mn[i % 3] = Math.min(mn[i % 3], arr[i]); mx[i % 3] = Math.max(mx[i % 3], arr[i]); }
      acc.min = mn; acc.max = mx;
    }
    accessors.push(acc);
    return accessors.length - 1;
  };
  const gltfMeshes = meshes.map((m) => {
    const attributes: Record<string, number> = {
      POSITION: push(m.pos, 34962, "VEC3", 5126, true),
      NORMAL: push(m.nor, 34962, "VEC3", 5126),
    };
    if (m.col) attributes.COLOR_0 = push(m.col, 34962, "VEC3", 5126);
    const indices = push(m.idx, 34963, "SCALAR", 5125);
    return { name: m.name, primitives: [{ attributes, indices, material: mats.indexOf(m.mat) }] };
  });
  const json = {
    asset: { version: "2.0", generator: "xn2 export-blender" },
    scene: 0,
    scenes: [{ nodes: meshes.map((_, i) => i) }],
    nodes: meshes.map((m, i) => ({ name: m.name, mesh: i })),
    meshes: gltfMeshes,
    materials: mats.map((name) => ({ name, pbrMetallicRoughness: { baseColorFactor: [0.8, 0.8, 0.8, 1] } })),
    buffers: [{ byteLength }],
    bufferViews,
    accessors,
  };
  const jsonBuf = Buffer.from(JSON.stringify(json));
  const jsonPad = Buffer.alloc((4 - (jsonBuf.length % 4)) % 4, 0x20);
  const bin = Buffer.concat(chunks);
  const header = Buffer.alloc(12);
  const total = 12 + 8 + jsonBuf.length + jsonPad.length + 8 + bin.length;
  header.writeUInt32LE(0x46546c67, 0); header.writeUInt32LE(2, 4); header.writeUInt32LE(total, 8);
  const jh = Buffer.alloc(8); jh.writeUInt32LE(jsonBuf.length + jsonPad.length, 0); jh.writeUInt32LE(0x4e4f534a, 4);
  const bh = Buffer.alloc(8); bh.writeUInt32LE(bin.length, 0); bh.writeUInt32LE(0x004e4942, 4);
  writeFileSync(file, Buffer.concat([header, jh, jsonBuf, jsonPad, bh, bin]));
}

// ── static scene ──
const b = buildStatic({ people: true });
const meshes: MeshOut[] = [];
let tris = 0;
for (const g of b.groups.values()) {
  if (SKIP.has(g.mat)) continue;
  const m = realise(g.key, g.shape, g.mat, g.items);
  tris += m.idx.length / 3;
  meshes.push(m);
}
// hanger loop parts (local space; build_scene.py lays them along each rail loop)
meshes.push(localMesh("__hanger", "hanger", hangerGeometry()));
meshes.push(localMesh("__garment", "cloth", garmentGeometry()));

mkdirSync(OUT, { recursive: true });
writeGlb(meshes, resolve(OUT, "scene.glb"));

// ── animation + layout data ──
const frames = DURATION_S * FPS;
const camera: number[][] = [];
const roof: number[] = [];
for (let f = 0; f < frames; f++) {
  const t = f / FPS;
  const { pos, look } = droneAt(t);
  camera.push([pos.x, pos.y, pos.z, look.x, look.y, look.z].map((x) => +x.toFixed(4)));
  roof.push(+roofOpacity(t).toFixed(4));
}
const loops = hangerLoops().map((l, li) => ({
  ...l,
  y: RAIL_Y - 0.12,
  speed: laneSpeed(li),
  color: laneClothColor(li),
  cloth: Array.from({ length: l.n }, (_, i) => hasCloth(i, li)),
}));
const rect = (r: { x: number; z: number; w: number; d: number }) => ({ x: r.x, z: r.z, w: r.w, d: r.d });
const data = {
  fps: FPS,
  frames,
  fov: 50,
  camera,
  roof,
  loops,
  floors: { building: rect(BUILDING), annex: rect(ANNEX), aisles: AISLES.map(rect) },
  sign: { x: 4, y: PARAPET_H - 1.0, z: edges(BUILDING).z1 + 0.2, w: 14.5, h: 2.0, title: "XÍ NGHIỆP 2", sub: "Chuyền treo · May bệt" },
  sun: [-0.72, 0.42, 0.55],
  lanes: LANES.length,
  people: b.people,
};
writeFileSync(resolve(OUT, "scene.json"), JSON.stringify(data));
console.log(`exported ${meshes.length} meshes, ${(tris / 1e6).toFixed(2)} M tris, ${frames} camera frames → ${OUT}`);
