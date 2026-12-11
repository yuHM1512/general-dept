// Interactive XN2 viewer for the FastAPI portal ("sa bàn" presentation).
// Bundled by `npm run build:web` into ../static/3d/xn2-viewer.js (IIFE, global `XN2Viewer`).
// The Jinja page owns the HUD (buttons, captions, clock); this bundle exposes a small controller API.
//
// Camera: 7 cinematic shots (CAM 01–07). Auto tour cycles through them; dragging/zooming switches to
// free orbit, and after a few idle seconds the tour resumes from where the camera is.
import * as THREE from "three";
import { createRoot } from "react-dom/client";
import { useEffect, useLayoutEffect, useRef, useState, type MutableRefObject } from "react";
import { Canvas, useFrame, useThree } from "@react-three/fiber";
import { OrbitControls } from "three/examples/jsm/controls/OrbitControls.js";
import { applyRoofOpacity, FactoryWorld, Hangers } from "../src/scene/Scene";
import { Fleet } from "../src/scene/FleetView";
import { agentPose } from "../src/scene/sim";
import { callStations } from "../src/scene/kit/lines";
import { FLOOR2_Y as FY } from "../src/scene/layout";

type V3 = [number, number, number];
type Cam = { pos: THREE.Vector3; target: THREE.Vector3 };
type Shot = {
  id: string;
  title: string;
  sub: string;
  roof: boolean;
  labels: boolean;
  dur: number;
  /** Camera at `u` seconds into the shot, `sim` = simulation time. */
  cam: (u: number, sim: number) => { pos: V3; target: V3 };
  /** Follow shots are smoothed (the subject turns around abruptly). */
  follow?: boolean;
};

const orbit = (c: V3, r: number, h: number, a0: number, w: number) => (u: number) => {
  const a = a0 + w * u;
  return { pos: [c[0] + Math.cos(a) * r, h, c[2] + Math.sin(a) * r] as V3, target: c };
};

/** Follow a hand trolley (hall agent): camera behind-left, above the aisle. */
const followTrolley = (id: string, off: V3, look = 0.6) => (_u: number, sim: number) => {
  const p = agentPose(id, sim) ?? { x: 0, z: 0, yaw: 0 };
  return { pos: [p.x + off[0], FY + off[1], p.z + off[2]] as V3, target: [p.x + Math.cos(p.yaw) * look, FY + 0.7, p.z - Math.sin(p.yaw) * look] as V3 };
};
/** Call station whose cycle starts just after `t0` (so the shot sees call → take down). */
function stationFor(t0: number) {
  const st = callStations();
  let best = st[0];
  let bestD = Infinity;
  for (const s of st) {
    if (s.lane > 2) continue; // XN2 lanes nearest the main door
    const d = (((-(t0 + s.k * 9.7)) % 44) + 44) % 44; // seconds until the next call
    if (d > 0.5 && d < bestD) [best, bestD] = [s, d];
  }
  return best;
}

export const SHOTS: Shot[] = [
  {
    id: "building",
    title: "Toà nhà 3 tầng",
    sub: "Xí nghiệp 2 ở tầng 2 · container chờ xuất trước kho thành phẩm",
    roof: true,
    labels: false,
    dur: 13,
    cam: orbit([4, 5, 14], 96, 46, 1.12, 0.018),
  },
  {
    id: "overview",
    title: "Toàn cảnh XN2 (tầng 2)",
    sub: "Bỏ tầng 3 và mái · mặt cắt nhà xưởng",
    roof: false,
    labels: false,
    dur: 15,
    cam: orbit([1, FY - 4, 8], 168, FY + 104, 2.2, -0.01),
  },
  {
    id: "inbound",
    title: "Nhập bán thành phẩm",
    sub: "Thang hàng → cửa chính → xe đẩy BTP vào Phối hàng",
    roof: false,
    labels: false,
    dur: 16,
    follow: true,
    cam: followTrolley("btp_in1", [4.8, 6.6, 6.4]),
  },
  {
    id: "btp",
    title: "Phối hàng ra chuyền",
    sub: "Xe đẩy chia BTP từ Phối hàng đến đầu chuyền",
    roof: false,
    labels: false,
    dur: 16,
    follow: true,
    cam: followTrolley("btp1", [-5.5, 6.8, 6.2]),
  },
  {
    id: "hanger",
    title: "Chuyền treo · gọi móc",
    sub: "Bấm nút gọi móc → lấy BTP xuống may → treo lại → bấm nút trả móc",
    roof: false,
    labels: false,
    dur: 18,
    cam: (u, sim) => {
      const st = stationFor(sim - u);
      const s = st.s;
      const k = Math.min(u, 18) / 18;
      return {
        pos: [st.cx + s * (4.3 - k * 0.6), FY + 2.5 - k * 0.3, st.z + 3.1 - k * 1.2],
        target: [st.cx + s * 1.75, FY + 1.25, st.z],
      };
    },
  },
  {
    id: "packing",
    title: "Hoàn thành & đóng thùng",
    sub: "Đóng thùng thủ công · pallet thành phẩm",
    roof: false,
    labels: false,
    dur: 14,
    cam: orbit([40.6, FY + 0.6, 6.6], 9.5, FY + 6.2, 2.45, -0.035),
  },
  {
    id: "outbound",
    title: "Thành phẩm xuống kho",
    sub: "Xe đẩy thùng ra Cửa số 2 → thang hàng xuống kho thành phẩm (tầng 1)",
    roof: false,
    labels: false,
    dur: 16,
    follow: true,
    cam: followTrolley("carton_out", [-6.2, 6.4, 4.2]),
  },
];

const IDLE_RESUME = 12; // s without input → tour resumes

export type ViewerState = { roof: boolean; labels: boolean; animate: boolean; tour: boolean; view: string; hq: boolean };
export type ShotInfo = { index: number; id: string; title: string; sub: string; free: boolean };

type Request = { shot: number; nonce: number };

function Director({
  request,
  tour,
  sim,
  onShot,
}: {
  request: Request;
  tour: boolean;
  sim: MutableRefObject<number>;
  onShot: (index: number | null) => void;
}) {
  const camera = useThree((s) => s.camera);
  const dom = useThree((s) => s.gl.domElement);
  const ctl = useRef<OrbitControls | null>(null);
  const st = useRef({ mode: "shot" as "shot" | "free", idx: request.shot, u: 0, from: null as Cam | null, lastInput: -1e9, clock: 0 });
  const smooth = useRef<Cam | null>(null);
  const tourRef = useRef(tour);
  tourRef.current = tour;

  useEffect(() => {
    const c = new OrbitControls(camera, dom);
    c.enableDamping = true;
    c.dampingFactor = 0.08;
    c.minDistance = 0.8;
    c.maxDistance = 300;
    c.maxPolarAngle = Math.PI * 0.495;
    c.zoomSpeed = 1.1;
    c.screenSpacePanning = true;
    const input = () => {
      const s = st.current;
      s.lastInput = s.clock;
      if (s.mode !== "free") {
        s.mode = "free";
        onShot(null);
      }
    };
    c.addEventListener("start", input);
    c.addEventListener("end", input);
    ctl.current = c;
    return () => c.dispose();
  }, [camera, dom, onShot]);

  const start = (idx: number, blend: boolean) => {
    const s = st.current;
    s.mode = "shot";
    s.idx = idx;
    s.u = 0;
    s.from = blend ? { pos: camera.position.clone(), target: ctl.current?.target.clone() ?? new THREE.Vector3() } : null;
    smooth.current = null;
    onShot(idx);
  };

  // explicit shot requests from the page (Views menu)
  useLayoutEffect(() => {
    start(request.shot, request.nonce > 0);
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [request.nonce]);

  useFrame((_, dtRaw) => {
    const dt = Math.min(dtRaw, 0.1);
    const s = st.current;
    const c = ctl.current;
    s.clock += dt;
    if (!c) return;
    if (s.mode === "free") {
      if (tourRef.current && s.clock - s.lastInput > IDLE_RESUME) start((s.idx + 1) % SHOTS.length, true);
      else {
        c.target.x = THREE.MathUtils.clamp(c.target.x, -95, 95);
        c.target.z = THREE.MathUtils.clamp(c.target.z, -70, 75);
        c.target.y = THREE.MathUtils.clamp(c.target.y, 0, 20);
        c.update();
        return;
      }
    }
    const shot = SHOTS[s.idx];
    s.u += dt;
    if (s.u > shot.dur && tourRef.current) {
      start((s.idx + 1) % SHOTS.length, true);
      return;
    }
    const k = shot.cam(s.u, sim.current);
    const want: Cam = { pos: new THREE.Vector3(...k.pos), target: new THREE.Vector3(...k.target) };
    if (shot.follow) {
      const sm = smooth.current;
      if (!sm) smooth.current = want;
      else {
        const a = 1 - Math.exp(-dt * 1.6);
        sm.pos.lerp(want.pos, a);
        sm.target.lerp(want.target, a);
      }
      want.pos.copy(smooth.current!.pos);
      want.target.copy(smooth.current!.target);
    }
    if (s.from) {
      // fly from where the camera was: ease over 2.4 s, arcing up a little on long moves
      const e = THREE.MathUtils.smootherstep(s.u / 2.4, 0, 1);
      const d = s.from.pos.distanceTo(want.pos);
      want.pos.lerpVectors(s.from.pos, want.pos, e);
      want.pos.y += Math.sin(e * Math.PI) * Math.min(d * 0.25, 30);
      want.target.lerpVectors(s.from.target, want.target, e);
      if (e >= 1) s.from = null;
    }
    camera.position.copy(want.pos);
    c.target.copy(want.target);
    camera.lookAt(want.target);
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

/** Simulation clock: hangers, vehicles, trolleys, people. */
function LiveSim({ running, sim, onTick }: { running: boolean; sim: MutableRefObject<number>; onTick?: (t: number) => void }) {
  const [t, setT] = useState(sim.current);
  const last = useRef(0);
  useFrame((_, dt) => {
    if (!running) return;
    sim.current += Math.min(dt, 0.1);
    setT(sim.current);
    if (onTick && Math.abs(sim.current - last.current) > 0.25) {
      last.current = sim.current;
      onTick(sim.current);
    }
  });
  return (
    <>
      {/* XN2 = floor 2: hall agents live in the raised hall group */}
      <group position-y={FY}>
        <Hangers t={t} />
        <Fleet t={t} />
      </group>
      <Fleet t={t} ground />
    </>
  );
}

type Api = { set: (patch: Partial<ViewerState>) => void };

function Viewer({
  initial,
  register,
  onChange,
  onReady,
  onShot,
  onTick,
}: {
  initial: ViewerState;
  register: (api: Api) => void;
  onChange?: (s: ViewerState) => void;
  onReady?: () => void;
  onShot?: (s: ShotInfo) => void;
  onTick?: (t: number) => void;
}) {
  const [state, setState] = useState(initial);
  const [request, setRequest] = useState<Request>({ shot: Math.max(0, SHOTS.findIndex((s) => s.id === initial.view)), nonce: 0 });
  // start 60 s into the logistics cycle: both trucks are docked and the forklifts busy
  const sim = useRef(60);
  useEffect(() => {
    register({
      set: (patch) => {
        const i = patch.view ? SHOTS.findIndex((s) => s.id === patch.view) : -1;
        if (i >= 0) setRequest((r) => ({ shot: i, nonce: r.nonce + 1 }));
        setState((s) => ({ ...s, ...patch, view: s.view }));
      },
    });
  }, [register]);
  useEffect(() => onChange?.(state), [state, onChange]);
  const shotRef = useRef(onShot);
  shotRef.current = onShot;
  const [handleShot] = useState(() => (idx: number | null) => {
    const sh = idx === null ? null : SHOTS[idx];
    setState((s) => ({ ...s, view: sh ? sh.id : "free", ...(sh ? { roof: sh.roof, labels: sh.labels } : {}) }));
    shotRef.current?.(
      sh ? { index: idx!, id: sh.id, title: sh.title, sub: sh.sub, free: false } : { index: -1, id: "free", title: "Tự do", sub: "Kéo để xoay · cuộn để phóng to", free: true },
    );
  });
  const first = SHOTS[request.shot].cam(0, sim.current);
  return (
    <Canvas
      shadows
      dpr={state.hq ? [1, 1.75] : [1, 1.25]}
      camera={{ fov: 42, near: 0.25, far: 2000, position: first.pos }}
      gl={{ antialias: true }}
      onCreated={({ gl }) => {
        gl.toneMappingExposure = 0.85;
        requestAnimationFrame(() => onReady?.());
      }}
      style={{ width: "100%", height: "100%", touchAction: "none" }}
    >
      <FactoryWorld
        roof={initial.roof ? 1 : 0}
        overlay={state.labels ? 1 : 0}
        shadowSize={state.hq ? 2048 : 1024}
        fx={state.hq ? "high" : "low"}
        ao={0.5}
        diorama
        tiltShift={state.hq}
      />
      <RoofFader on={state.roof} />
      <LiveSim running={state.animate} sim={sim} onTick={onTick} />
      <Director request={request} tour={state.tour} sim={sim} onShot={handleShot} />
    </Canvas>
  );
}

export function mount(
  el: HTMLElement,
  opts: {
    view?: string;
    onChange?: (s: ViewerState) => void;
    onReady?: () => void;
    onShot?: (s: ShotInfo) => void;
    onTick?: (t: number) => void;
  } = {},
) {
  const sh = SHOTS.find((s) => s.id === opts.view) ?? SHOTS[0];
  const initial: ViewerState = {
    view: sh.id,
    roof: sh.roof,
    labels: sh.labels,
    animate: true,
    tour: true,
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
      onShot={opts.onShot}
      onTick={opts.onTick}
    />,
  );
  const set = (p: Partial<ViewerState>) => (api ? api.set(p) : queue.push(p));
  return {
    set,
    setView: (view: string) => set({ view }),
    dispose: () => root.unmount(),
    views: SHOTS.map((s) => s.id),
    shots: SHOTS.map((s, i) => ({ id: s.id, title: s.title, index: i })),
  };
}

declare global {
  interface Window {
    XN2Viewer: { mount: typeof mount };
  }
}
window.XN2Viewer = { mount };
