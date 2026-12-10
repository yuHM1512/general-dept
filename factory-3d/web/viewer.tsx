// Interactive XN2 viewer for the FastAPI portal.
// Bundled by `npm run build:web` into ../static/3d/xn2-viewer.js (IIFE, global `XN2Viewer`).
// The Jinja page owns the UI (buttons); this bundle only exposes a small controller API.
import * as THREE from "three";
import { createRoot } from "react-dom/client";
import { useEffect, useLayoutEffect, useRef, useState } from "react";
import { Canvas, useFrame, useThree } from "@react-three/fiber";
import { OrbitControls } from "three/examples/jsm/controls/OrbitControls.js";
import { applyRoofOpacity, FactoryWorld, Hangers } from "../src/scene/Scene";

type V3 = [number, number, number];
type View = { pos: V3; target: V3; roof: boolean; labels: boolean };

export const VIEWS: Record<string, View> = {
  overview: { pos: [-2, 74, 40], target: [2, 0, 0], roof: false, labels: true },
  exterior: { pos: [-74, 24, 80], target: [0, 3, 0], roof: true, labels: false },
  entrance: { pos: [-23.3, 2.3, 16], target: [-23.3, 1.5, 0], roof: true, labels: false },
  hanger: { pos: [25, 3.7, -19], target: [25, 1.2, -4], roof: true, labels: false },
  storage: { pos: [-28, 9, 24], target: [-38, 0, 6], roof: false, labels: true },
};

export type ViewerState = { roof: boolean; labels: boolean; autoRotate: boolean; animate: boolean; view: string; hq: boolean };

function Controls({ view, nonce, autoRotate }: { view: View; nonce: number; autoRotate: boolean }) {
  const camera = useThree((s) => s.camera);
  const dom = useThree((s) => s.gl.domElement);
  const ctl = useRef<OrbitControls | null>(null);
  const fly = useRef<{ p0: THREE.Vector3; t0: THREE.Vector3; p1: THREE.Vector3; t1: THREE.Vector3; k: number } | null>(null);

  useEffect(() => {
    const c = new OrbitControls(camera, dom);
    c.enableDamping = true;
    c.dampingFactor = 0.08;
    c.minDistance = 0.8;
    c.maxDistance = 260;
    c.maxPolarAngle = Math.PI * 0.495;
    c.zoomSpeed = 1.1;
    c.screenSpacePanning = true;
    c.addEventListener("start", () => (fly.current = null));
    ctl.current = c;
    return () => c.dispose();
  }, [camera, dom]);

  // fly to the selected preset
  useLayoutEffect(() => {
    const c = ctl.current;
    const p1 = new THREE.Vector3(...view.pos);
    const t1 = new THREE.Vector3(...view.target);
    if (!c || nonce === 0) {
      camera.position.copy(p1);
      c?.target.copy(t1);
      camera.lookAt(t1);
      return;
    }
    fly.current = { p0: camera.position.clone(), t0: c.target.clone(), p1, t1, k: 0 };
  }, [nonce, view, camera]);

  useFrame((_, dt) => {
    const c = ctl.current;
    if (!c) return;
    const f = fly.current;
    if (f) {
      f.k = Math.min(1, f.k + dt / 1.6);
      const e = f.k * f.k * (3 - 2 * f.k);
      camera.position.lerpVectors(f.p0, f.p1, e);
      c.target.lerpVectors(f.t0, f.t1, e);
      if (f.k >= 1) fly.current = null;
    }
    c.autoRotate = autoRotate && !f;
    c.autoRotateSpeed = 0.6;
    // keep the pivot within the site
    c.target.x = THREE.MathUtils.clamp(c.target.x, -90, 90);
    c.target.z = THREE.MathUtils.clamp(c.target.z, -70, 70);
    c.target.y = THREE.MathUtils.clamp(c.target.y, 0, 20);
    c.update();
  });
  return null;
}

/** Smooth roof fade driven per frame (avoids React re-renders). */
function RoofFader({ on }: { on: boolean }) {
  const v = useRef(on ? 1 : 0);
  useFrame((_, dt) => {
    const target = on ? 1 : 0;
    if (v.current === target) return;
    v.current = THREE.MathUtils.clamp(v.current + Math.sign(target - v.current) * dt * 2.5, 0, 1);
    applyRoofOpacity(v.current);
  });
  return null;
}

function LiveHangers({ running }: { running: boolean }) {
  const [t, setT] = useState(0);
  const acc = useRef(0);
  useFrame((_, dt) => {
    if (!running) return;
    acc.current += Math.min(dt, 0.1);
    setT(acc.current);
  });
  return <Hangers t={t} />;
}

type Api = { set: (patch: Partial<ViewerState>) => void };

function Viewer({ initial, register, onChange, onReady }: {
  initial: ViewerState;
  register: (api: Api) => void;
  onChange?: (s: ViewerState) => void;
  onReady?: () => void;
}) {
  const [state, setState] = useState(initial);
  const [nonce, setNonce] = useState(0);
  useEffect(() => {
    register({
      set: (patch) => {
        setState((s) => {
          let next = { ...s, ...patch };
          if (patch.view && VIEWS[patch.view]) {
            const v = VIEWS[patch.view];
            next = { ...next, roof: patch.roof ?? v.roof, labels: patch.labels ?? v.labels };
            setNonce((n) => n + 1);
          }
          return next;
        });
      },
    });
  }, [register]);
  useEffect(() => onChange?.(state), [state, onChange]);
  const view = VIEWS[state.view] ?? VIEWS.overview;
  return (
    <Canvas
      shadows
      dpr={state.hq ? [1, 1.75] : [1, 1.25]}
      camera={{ fov: 50, near: 0.25, far: 1800, position: view.pos }}
      gl={{ antialias: true }}
      onCreated={({ gl }) => {
        gl.toneMappingExposure = 0.85;
        // wait one frame so the first image is on screen before hiding the loader
        requestAnimationFrame(() => onReady?.());
      }}
      style={{ width: "100%", height: "100%", touchAction: "none" }}
    >
      <FactoryWorld roof={initial.roof ? 1 : 0} overlay={state.labels ? 1 : 0} shadowSize={state.hq ? 2048 : 1024} fx={state.hq ? "high" : "low"} ao={0.5} />
      <RoofFader on={state.roof} />
      <LiveHangers running={state.animate} />
      <Controls view={view} nonce={nonce} autoRotate={state.autoRotate} />
    </Canvas>
  );
}

export function mount(
  el: HTMLElement,
  opts: { view?: string; onChange?: (s: ViewerState) => void; onReady?: () => void } = {},
) {
  const v = VIEWS[opts.view ?? "overview"] ?? VIEWS.overview;
  const initial: ViewerState = {
    view: opts.view ?? "overview",
    roof: v.roof,
    labels: v.labels,
    autoRotate: false,
    animate: true,
    // high quality by default; weak office PCs (≤ 4 threads) start in the light mode
    hq: (navigator.hardwareConcurrency ?? 8) > 4,
  };
  let api: Api | null = null;
  const queue: Partial<ViewerState>[] = [];
  const root = createRoot(el);
  root.render(
    <Viewer
      initial={initial}
      register={(a) => {
        api = a;
        queue.splice(0).forEach((p) => a.set(p));
      }}
      onChange={opts.onChange}
      onReady={opts.onReady}
    />,
  );
  const set = (p: Partial<ViewerState>) => (api ? api.set(p) : queue.push(p));
  return {
    set,
    setView: (view: string) => set({ view }),
    dispose: () => root.unmount(),
    views: Object.keys(VIEWS),
  };
}

declare global {
  interface Window {
    XN2Viewer: { mount: typeof mount };
  }
}
window.XN2Viewer = { mount };
