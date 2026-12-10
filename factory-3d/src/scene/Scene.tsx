import * as THREE from "three";
import { useLayoutEffect, useMemo, useRef } from "react";
import { useThree } from "@react-three/fiber";
import { Sky } from "three/examples/jsm/objects/Sky.js";
import { DepthHaze, GlossyFloor, PostFX, type FxQuality } from "./Effects";
import { FactoryEnvironment } from "./environment";
import { variantOf } from "./bevel";
import { mergeGeometries } from "three/examples/jsm/utils/BufferGeometryUtils.js";
import { safeNormals, Batches, Builder, rng } from "./builder";
import { FADE_KEYS, mats, WALL_FADE_KEYS, signTexture, tileRoughness, tileTexture } from "./materials";
import { AISLES, ANNEX, BUILDING, edges, FLAT_LINES, KIND_COLORS, LANES, PARAPET_H, ZONES, type Rect } from "./layout";
import { buildExterior, buildRoof, buildShell } from "./kit/building";
import { finishing, flatLine, hangerLane, laneRail, machineStore, RAIL_GAP, RAIL_Y } from "./kit/lines";
import { serviceRooms, storageAreas } from "./kit/areas";
import { droneAt } from "./timeline";

const SUN_DIR = new THREE.Vector3(-0.72, 0.42, 0.55).normalize();

function buildStatic() {
  const b = new Builder();
  const rnd = rng(29);
  buildExterior(b, rnd);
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

function Atmosphere({ shadowSize }: { shadowSize: number }) {
  const scene = useThree((s) => s.scene);
  const gl = useThree((s) => s.gl);
  useLayoutEffect(() => {
    const pm = new THREE.PMREMGenerator(gl);
    const hall = new FactoryEnvironment();
    const env = pm.fromScene(hall, 0.03).texture;
    hall.dispose();
    scene.environment = env;
    scene.environmentIntensity = 0.4;
    scene.fog = new THREE.Fog("#cdd6de", 110, 480);
    return () => {
      env.dispose();
      pm.dispose();
    };
  }, [gl, scene]);
  const sky = useMemo(() => {
    const s = new Sky();
    s.scale.setScalar(1500);
    const u = s.material.uniforms;
    u.turbidity.value = 5;
    u.rayleigh.value = 1.4;
    u.mieCoefficient.value = 0.004;
    u.mieDirectionalG.value = 0.82;
    u.sunPosition.value.copy(SUN_DIR);
    return s;
  }, []);
  const sun = SUN_DIR.clone().multiplyScalar(160);
  return (
    <>
      <primitive object={sky} />
      <hemisphereLight args={["#eef2f6", "#8c7b62", 1.15]} />
      <directionalLight
        castShadow
        position={sun}
        intensity={3.1}
        color="#ffe1b5"
        shadow-mapSize={[shadowSize, shadowSize]}
        shadow-camera-left={-62}
        shadow-camera-right={62}
        shadow-camera-top={48}
        shadow-camera-bottom={-48}
        shadow-camera-near={20}
        shadow-camera-far={320}
        shadow-bias={-0.0004}
        shadow-normalBias={0.03}
      />
    </>
  );
}

function Floors() {
  const floorMat = useMemo(() => {
    // 60 cm beige ceramic tiles (as in the photos); 4 tiles per texture → 2.4 m repeat
    const t = tileTexture("#bba390", "#9c8877", 4, 11, 1);
    const r = tileRoughness(4, 11);
    for (const x of [t, r]) x.repeat.set(BUILDING.w / 2.4, BUILDING.d / 2.4);
    return new THREE.MeshStandardMaterial({ map: t, roughnessMap: r, roughness: 1, metalness: 0.0, envMapIntensity: 0.3 });
  }, []);
  const aisleTex = useMemo(() => tileTexture("#c3ae9c", "#a28f7f", 2, 23, 1.4), []);
  const aisleRough = useMemo(() => tileRoughness(2, 23), []);
  return (
    <>
      <mesh rotation-x={-Math.PI / 2} position={[BUILDING.x, 0.002, BUILDING.z]} receiveShadow material={floorMat}>
        <planeGeometry args={[BUILDING.w, BUILDING.d]} />
      </mesh>
      <mesh rotation-x={-Math.PI / 2} position={[ANNEX.x, 0.002, ANNEX.z]} receiveShadow>
        <planeGeometry args={[ANNEX.w, ANNEX.d]} />
        <meshStandardMaterial color="#d9d3c6" roughness={0.6} />
      </mesh>
      {AISLES.map((r, i) => {
        const t = aisleTex.clone();
        const rm = aisleRough.clone();
        for (const x of [t, rm]) {
          x.repeat.set(r.w / 1.2, r.d / 1.2);
          x.needsUpdate = true;
        }
        return (
          <mesh key={i} rotation-x={-Math.PI / 2} position={[r.x, 0.006, r.z]} receiveShadow>
            <planeGeometry args={[r.w, r.d]} />
            <meshStandardMaterial map={t} roughnessMap={rm} roughness={1} metalness={0} envMapIntensity={0.3} />
          </mesh>
        );
      })}
    </>
  );
}

/** Sign on the south wall — fades together with the perimeter walls (see applyRoofOpacity). */
const signMat = new THREE.MeshStandardMaterial({ emissive: "#ffffff", emissiveIntensity: 0.25, roughness: 0.5, transparent: true });
function FacadeSign() {
  useMemo(() => {
    const tex = signTexture("XÍ NGHIỆP 2", "Chuyền treo · May bệt");
    signMat.map = tex;
    signMat.emissiveMap = tex;
    signMat.needsUpdate = true;
  }, []);
  const z = edges(BUILDING).z1 + 0.2;
  return (
    <mesh position={[4, PARAPET_H - 1.0, z]} material={signMat}>
      <planeGeometry args={[14.5, 2.0]} />
    </mesh>
  );
}

function hangerGeometry() {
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

function garmentGeometry() {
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

/** Pink clamp hangers carrying cut garment pieces around each rail loop. */
export function Hangers({ t }: { t: number }) {
  const SPACING = 0.32;
  const loops = useMemo(
    () =>
      LANES.map((l) => {
        const r = laneRail(l);
        const straight = r.ze - r.zs;
        const per = 2 * straight + 2 * (RAIL_GAP * 2);
        return { ...r, straight, per, n: Math.floor(per / SPACING) };
      }),
    [],
  );
  const total = loops.reduce((a, l) => a + l.n, 0);
  const hookRef = useRef<THREE.InstancedMesh>(null);
  const clothRef = useRef<THREE.InstancedMesh>(null);
  const geo = useMemo(() => ({ hook: hangerGeometry(), cloth: garmentGeometry() }), []);
  const clothColors = ["#262a33", "#1f2d47", "#34363b", "#6f5f45", "#3e4a3a", "#7a2f35"];
  useLayoutEffect(() => {
    const o = new THREE.Object3D();
    const col = new THREE.Color();
    let k = 0;
    for (const [li, l] of loops.entries()) {
      const speed = 0.38 + li * 0.03;
      // each lane runs one style/colour, like a real line
      const laneColor = clothColors[li % clothColors.length];
      for (let i = 0; i < l.n; i++) {
        let s = ((((i / l.n) * l.per + t * speed) % l.per) + l.per) % l.per;
        let x: number;
        let z: number;
        let ry = 0;
        const g = RAIL_GAP * 2;
        if (s < l.straight) {
          x = l.cx + RAIL_GAP;
          z = l.zs + s;
        } else if ((s -= l.straight) < g) {
          x = l.cx + RAIL_GAP - s;
          z = l.ze;
          ry = Math.PI / 2;
        } else if ((s -= g) < l.straight) {
          x = l.cx - RAIL_GAP;
          z = l.ze - s;
        } else {
          s -= l.straight;
          x = l.cx - RAIL_GAP + s;
          z = l.zs;
          ry = Math.PI / 2;
        }
        const sway = Math.sin(t * 2.1 + i * 1.7) * 0.06;
        o.position.set(x, RAIL_Y - 0.12, z);
        o.rotation.set(sway, ry, 0);
        o.scale.setScalar(1);
        o.updateMatrix();
        hookRef.current!.setMatrixAt(k, o.matrix);
        const has = (i * 7 + li) % 4 !== 0; // ~25% empty hangers returning
        if (!has) o.scale.setScalar(0.0001);
        o.updateMatrix();
        clothRef.current!.setMatrixAt(k, o.matrix);
        clothRef.current!.setColorAt(k, col.set(laneColor));
        k++;
      }
    }
    hookRef.current!.instanceMatrix.needsUpdate = true;
    clothRef.current!.instanceMatrix.needsUpdate = true;
    if (clothRef.current!.instanceColor) clothRef.current!.instanceColor.needsUpdate = true;
    hookRef.current!.computeBoundingSphere();
    clothRef.current!.computeBoundingSphere();
  }, [t, loops]);
  return (
    <>
      <instancedMesh ref={hookRef} args={[geo.hook, mats().hanger, total]} castShadow />
      <instancedMesh ref={clothRef} args={[geo.cloth, mats().cloth, total]} castShadow receiveShadow />
    </>
  );
}

/** Label card: solid white, near-black bold text, colour bar for the zone kind (2× res for crisp text). */
function labelTexture(title: string, sub: string | undefined, color: string) {
  const K = 2; // supersampling
  const c = document.createElement("canvas");
  const g = c.getContext("2d")!;
  const font1 = `800 ${64 * K}px "Segoe UI", Inter, Arial, sans-serif`;
  const font2 = `700 ${40 * K}px "Segoe UI", Inter, Arial, sans-serif`;
  g.font = font1;
  let w = g.measureText(title).width;
  if (sub) {
    g.font = font2;
    w = Math.max(w, g.measureText(sub).width);
  }
  c.width = Math.ceil(w + 76 * K);
  c.height = (sub ? 146 : 104) * K;
  // soft drop shadow so the card separates from busy backgrounds
  g.fillStyle = "rgba(0,0,0,0.18)";
  g.beginPath();
  g.roundRect(4 * K, 6 * K, c.width - 8 * K, c.height - 8 * K, 20 * K);
  g.fill();
  g.fillStyle = "#ffffff";
  g.beginPath();
  g.roundRect(0, 0, c.width - 4 * K, c.height - 6 * K, 20 * K);
  g.fill();
  g.strokeStyle = "#c9ced4";
  g.lineWidth = 2 * K;
  g.stroke();
  g.fillStyle = color;
  g.beginPath();
  g.roundRect(0, 0, 16 * K, c.height - 6 * K, [20 * K, 0, 0, 20 * K]);
  g.fill();
  g.fillStyle = "#111418";
  g.font = font1;
  g.textBaseline = "top";
  g.fillText(title, 38 * K, 14 * K);
  if (sub) {
    g.font = font2;
    g.fillStyle = "#3a4048";
    g.fillText(sub, 38 * K, 90 * K);
  }
  const t = new THREE.CanvasTexture(c);
  t.colorSpace = THREE.SRGBColorSpace;
  t.anisotropy = 8;
  t.generateMipmaps = true;
  t.minFilter = THREE.LinearMipmapLinearFilter;
  return { t, aspect: c.width / c.height, h: sub ? 3.0 : 1.9 };
}

/** Render layer for screen-space-clean overlays (drawn after post-processing). */
export const OVERLAY_LAYER = 1;

/** Zone labels (sprites) + translucent floor tint by zone kind. */
function Overlays({ opacity, onTop }: { opacity: number; onTop: boolean }) {
  const items = useMemo(() => {
    const zoneItems = ZONES.filter((z) => z.id !== "luan2").map((z) => ({
      r: z.r,
      color: KIND_COLORS[z.kind],
      ...labelTexture(z.label, undefined, KIND_COLORS[z.kind]),
      y: 6.2,
    }));
    const laneItems = LANES.map((l, i) => ({
      r: l.r,
      color: KIND_COLORS.treo,
      ...labelTexture(l.label, l.halves ? `Treo · trái ${l.halves[0]}, phải ${l.halves[1]}` : "Treo", KIND_COLORS.treo),
      y: 6.6 + (i % 2) * 1.6,
    }));
    return [...zoneItems, ...laneItems];
  }, []);
  const tints = useMemo(
    () => [
      ...ZONES.map((z) => ({ r: z.r, color: KIND_COLORS[z.kind] })),
      ...LANES.map((l) => ({ r: l.r, color: KIND_COLORS.treo })),
    ],
    [],
  );
  const spriteMats = useMemo(
    () => items.map((it) => new THREE.SpriteMaterial({ map: it.t, transparent: true, depthTest: false, depthWrite: false, fog: false, toneMapped: false })),
    [items],
  );
  const tintMats = useMemo(
    () =>
      tints.map(
        (t) => new THREE.MeshBasicMaterial({ color: t.color, transparent: true, depthWrite: false, polygonOffset: true, polygonOffsetFactor: -2 }),
      ),
    [tints],
  );
  useLayoutEffect(() => {
    for (const m of spriteMats) m.opacity = opacity;
    for (const m of tintMats) m.opacity = opacity * 0.42;
  }, [opacity, spriteMats, tintMats]);
  if (opacity <= 0.001) return null;
  return (
    <>
      {tints.map((t, i) => (
        <mesh key={`t${i}`} rotation-x={-Math.PI / 2} position={[t.r.x, 0.03, t.r.z]} material={tintMats[i]} renderOrder={2}>
          <planeGeometry args={[t.r.w - 0.2, t.r.d - 0.2]} />
        </mesh>
      ))}
      {items.map((it, i) => (
        <sprite
          key={`l${i}`}
          material={spriteMats[i]}
          position={[it.r.x, it.y, it.r.z]}
          scale={[it.h * it.aspect, it.h, 1]}
          renderOrder={10}
          layers={onTop ? OVERLAY_LAYER : 0}
        />
      ))}
    </>
  );
}

export function CameraRig({ t }: { t: number }) {
  const camera = useThree((s) => s.camera);
  useLayoutEffect(() => {
    const { pos, look } = droneAt(t);
    camera.position.copy(pos);
    camera.lookAt(look);
    camera.updateMatrixWorld();
  }, [t, camera]);
  return null;
}

/** Roof + ceiling + perimeter walls transparency: 1 = shown, 0 = hidden (mutates shared materials). */
export function applyRoofOpacity(opacity: number) {
  const m = mats();
  const base = [...FADE_KEYS.map((k) => m[k]), ...WALL_FADE_KEYS.map((k) => m[k]), signMat];
  const all = [...base, ...base.map(variantOf).filter((v): v is THREE.Material => !!v)];
  for (const mat of all) {
    mat.opacity = opacity;
    mat.depthWrite = opacity > 0.98;
    mat.visible = opacity > 0.01;
  }
}

type WorldProps = {
  /** Roof/ceiling opacity 0..1 */
  roof: number;
  /** Zone labels + floor tint opacity 0..1 */
  overlay: number;
  /** Animation time (s) for the hangers; omit to render hangers yourself. */
  t?: number;
  shadowSize?: number;
  /** Realism pass (AO, bloom, glossy floor, haze). */
  fx?: FxQuality | "off";
};

/** The whole XN2 factory, independent of Remotion (used by the video and the web viewer). */
export function FactoryWorld({ roof, overlay, t, shadowSize = 4096, fx = "high" }: WorldProps) {
  const b = useMemo(buildStatic, []);
  useLayoutEffect(() => applyRoofOpacity(roof), [roof]);
  return (
    <>
      <Atmosphere shadowSize={shadowSize} />
      <Floors />
      <Batches builder={b} />
      <FacadeSign />
      {t !== undefined && <Hangers t={t} />}
      <Overlays opacity={overlay} onTop={fx !== "off"} />
      {fx !== "off" && (
        <>
          <GlossyFloor resolution={fx === "high" ? 0.5 : 0.33} />
          <DepthHaze />
          {/*POST*/}<PostFX quality={fx} />
        </>
      )}
    </>
  );
}
