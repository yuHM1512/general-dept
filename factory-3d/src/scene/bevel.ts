// "Bevelled box" for instanced primitives: every box gets a rounded edge of constant world size
// (~1.2 cm), whatever the instance's non-uniform scale. Edges catch the light like real
// furniture / castings instead of reading as flat CG cardboard.
//
// How: the geometry is a unit box (every vertex on a corner, ±0.5) whose normals encode the
// edge band (grid coords ±0.5 and ±(0.5 − e0) → band direction). In the vertex shader the
// band is rebuilt in world units from the instance scale: sign·(0.5 − r/s) + normal·r/s.
// One band segment + smoothly interpolated normals ⇒ looks rounded at 108 tris/box.
import * as THREE from "three";

const E0 = 0.02; // band width baked into the geometry (only seen by code paths without the patch)
export const BEVEL_RADIUS = 0.012; // metres

export function bevelBoxGeometry() {
  const g = new THREE.BoxGeometry(1, 1, 1, 3, 3, 3);
  const pos = g.attributes.position as THREE.BufferAttribute;
  const nor = g.attributes.normal as THREE.BufferAttribute;
  // BoxGeometry grid with 3 segments: ±0.5, ±1/6 → remap ±1/6 to ±(0.5 − E0)
  const remap = (v: number) => (Math.abs(v) > 0.4 ? Math.sign(v) * 0.5 : Math.sign(v) * (0.5 - E0));
  const inner = new THREE.Vector3();
  const off = new THREE.Vector3();
  for (let i = 0; i < pos.count; i++) {
    const x = remap(pos.getX(i)), y = remap(pos.getY(i)), z = remap(pos.getZ(i));
    inner.set(Math.sign(x), Math.sign(y), Math.sign(z)).multiplyScalar(0.5 - E0);
    off.set(x, y, z).sub(inner).normalize();
    nor.setXYZ(i, off.x, off.y, off.z);
    // stored as the exact box corner: code paths without the patch (AO G-buffer, raycast,
    // bounds) see a perfect box (band triangles collapse to zero area); the patched shader
    // only needs sign(position) + the band normal
    pos.setXYZ(i, Math.sign(x) * 0.5, Math.sign(y) * 0.5, Math.sign(z) * 0.5);
  }
  pos.needsUpdate = true;
  nor.needsUpdate = true;
  return g;
}

const SCALE_GLSL = /* glsl */ `
  vec3 bvScale = vec3(length(instanceMatrix[0].xyz), length(instanceMatrix[1].xyz), length(instanceMatrix[2].xyz));
  float bvR = min(${BEVEL_RADIUS.toFixed(4)}, 0.3 * min(bvScale.x, min(bvScale.y, bvScale.z)));
  vec3 bvE = bvR / max(bvScale, vec3(1e-5));`;

/** Patch a (standard or depth) shader: rebuild the edge band in world units per instance. */
export function patchBevel(sh: THREE.WebGLProgramParametersWithUniforms, withNormal: boolean) {
  let vs = sh.vertexShader;
  if (withNormal) {
    // three divides instanced normals by scale² then multiplies by the instance matrix ⇒ pre-multiply
    vs = vs.replace(
      "#include <beginnormal_vertex>",
      `${SCALE_GLSL}
      vec3 objectNormal = normal * bvScale;
      #ifdef USE_TANGENT
        vec3 objectTangent = vec3( tangent.xyz );
      #endif`,
    );
    vs = vs.replace("#include <begin_vertex>", `vec3 transformed = sign(position) * (0.5 - bvE) + normal * bvE;`);
  } else {
    vs = vs.replace("#include <begin_vertex>", `${SCALE_GLSL}\nvec3 transformed = sign(position) * (0.5 - bvE) + normal * bvE;`);
  }
  sh.vertexShader = vs;
}

const variants = new Map<THREE.Material, THREE.Material>();

/** Bevel-aware clone of a scene material (cached; keeps any existing onBeforeCompile patch). */
export function bevelVariant<M extends THREE.Material>(m: M): M {
  let v = variants.get(m) as M | undefined;
  if (v) return v;
  v = m.clone() as M;
  const base = m.onBeforeCompile;
  const baseKey = m.customProgramCacheKey();
  v.onBeforeCompile = (sh, r) => {
    base.call(m, sh, r);
    patchBevel(sh, true);
  };
  v.customProgramCacheKey = () => `${baseKey}|bevel`;
  variants.set(m, v);
  return v;
}

/** Bevel clones of `m` (so opacity fades on shared materials reach them too). */
export const variantOf = (m: THREE.Material) => variants.get(m);

let depth: THREE.MeshDepthMaterial | null = null;
/** Shadow-map depth material that matches the bevelled silhouette. */
export function bevelDepthMaterial() {
  if (depth) return depth;
  depth = new THREE.MeshDepthMaterial({ depthPacking: THREE.RGBADepthPacking });
  depth.onBeforeCompile = (sh) => patchBevel(sh, false);
  depth.customProgramCacheKey = () => "bevel-depth";
  return depth;
}
