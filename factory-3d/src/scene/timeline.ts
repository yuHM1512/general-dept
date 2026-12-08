import * as THREE from "three";

export const FPS = 60;
export const DURATION_S = 60;

// ---------------------------------------------------------------------------
// Drone path — chỉnh kịch bản bay ở đây. t = giây, pos = vị trí camera, look = điểm nhìn.
// Hệ toạ độ: xem layout.ts (x: trái→phải mặt bằng, z: trên→dưới, y: cao). Đơn vị mét.
// ---------------------------------------------------------------------------
type Key = { t: number; pos: [number, number, number]; look: [number, number, number] };

export const DRONE_KEYS: Key[] = [
  // 1. Toàn cảnh bên ngoài
  { t: 0, pos: [-98, 13, 82], look: [-4, 4, 0] },
  { t: 4, pos: [-70, 20, 74], look: [0, 4, 0] },
  { t: 8, pos: [-30, 42, 60], look: [0, 0, 4] },
  // 2. Mái mở ra — nhìn mặt bằng từ trên cao
  { t: 11.5, pos: [-2, 68, 34], look: [0, 0, 2] },
  { t: 16, pos: [10, 66, 31], look: [4, 0, 0] },
  // 3. Hạ xuống trước Cửa số 3
  { t: 19, pos: [2, 38, 50], look: [-8, 0, 12] },
  { t: 22, pos: [-11, 10, 37], look: [-11.8, 2, 20] },
  { t: 24.5, pos: [-11.8, 2.3, 27.5], look: [-11.8, 2, 15] },
  // 4. Bay qua cửa, rẽ vào lối dọc giữa T6 Bệt và chuyền treo T3+5
  { t: 26.5, pos: [-12.2, 2.0, 20.2], look: [-16, 1.8, 14] },
  { t: 28.5, pos: [-19.2, 2.0, 18.0], look: [-23.3, 1.8, 8] },
  { t: 30.5, pos: [-23.3, 2.0, 11], look: [-23.3, 1.8, -4] },
  { t: 34.5, pos: [-23.3, 2.1, -11], look: [-20, 2, -18] },
  // 5. Lối trên dọc khu để máy luân chuyển
  { t: 36.5, pos: [-16, 2.4, -16.8], look: [-5, 2, -16.5] },
  { t: 41, pos: [8, 2.6, -16.8], look: [20, 2, -16] },
  // 6. Rẽ vào chuyền treo T4+7, bay trên ray treo
  { t: 44, pos: [20, 3.1, -16.4], look: [25, 2.4, -10] },
  { t: 46, pos: [25, 3.6, -12], look: [25, 1.5, 0] },
  { t: 50, pos: [25, 3.6, 4], look: [25, 1.2, 14] },
  // 7. Bay lên xuyên mái, kết bằng toàn cảnh
  { t: 53, pos: [26, 10, 16], look: [26, 0, 24] },
  { t: 56.5, pos: [10, 32, 48], look: [2, 0, 0] },
  { t: 60, pos: [-6, 50, 60], look: [2, 0, -5] },
];

/** Monotone cubic (Fritsch–Carlson) with zero end slopes → C1 timing, ease-in/out at ends. */
function monotone(xs: number[], ys: number[]) {
  const n = xs.length;
  const dx: number[] = [];
  const m: number[] = [];
  for (let i = 0; i < n - 1; i++) {
    dx[i] = xs[i + 1] - xs[i];
    m[i] = (ys[i + 1] - ys[i]) / dx[i];
  }
  const tan: number[] = new Array(n).fill(0);
  for (let i = 1; i < n - 1; i++) {
    tan[i] = m[i - 1] * m[i] <= 0 ? 0 : (3 * (dx[i - 1] + dx[i])) / ((2 * dx[i] + dx[i - 1]) / m[i - 1] + (dx[i] + 2 * dx[i - 1]) / m[i]);
  }
  return (x: number) => {
    if (x <= xs[0]) return ys[0];
    if (x >= xs[n - 1]) return ys[n - 1];
    let i = 0;
    while (x > xs[i + 1]) i++;
    const h = dx[i];
    const s = (x - xs[i]) / h;
    const s2 = s * s;
    const s3 = s2 * s;
    return (
      ys[i] * (2 * s3 - 3 * s2 + 1) +
      h * tan[i] * (s3 - 2 * s2 + s) +
      ys[i + 1] * (-2 * s3 + 3 * s2) +
      h * tan[i + 1] * (s3 - s2)
    );
  };
}

const posCurve = new THREE.CatmullRomCurve3(DRONE_KEYS.map((k) => new THREE.Vector3(...k.pos)), false, "centripetal");
const lookCurve = new THREE.CatmullRomCurve3(DRONE_KEYS.map((k) => new THREE.Vector3(...k.look)), false, "centripetal");
const keyToU = monotone(
  DRONE_KEYS.map((k) => k.t),
  DRONE_KEYS.map((_, i) => i / (DRONE_KEYS.length - 1)),
);

/**
 * Smooth timing: the key times only set the pacing *intent*. We measure "effort" along the
 * path (metres moved + metres-equivalent of turning), take the speed implied by the keys,
 * low-pass it (Gaussian, σ = 1.2 s) and integrate again → no speed jumps at key boundaries,
 * and the drone naturally slows down while it turns. Precomputed once.
 */
const timeToU = (() => {
  const N = 4000; // path samples
  const TURN_M_PER_RAD = 10; // how many metres of travel one radian of turning "costs"
  const us: number[] = [];
  const effort: number[] = [0];
  let pPrev = posCurve.getPoint(0);
  let dPrev = lookCurve.getPoint(0).sub(pPrev).normalize();
  us.push(0);
  for (let i = 1; i <= N; i++) {
    const u = i / N;
    const p = posCurve.getPoint(u);
    const d = lookCurve.getPoint(u).sub(p).normalize();
    effort.push(effort[i - 1] + p.distanceTo(pPrev) + dPrev.angleTo(d) * TURN_M_PER_RAD);
    us.push(u);
    pPrev = p;
    dPrev = d;
  }
  const uToEffort = (u: number) => {
    const f = Math.min(N, Math.max(0, u * N));
    const i = Math.floor(f);
    return i >= N ? effort[N] : effort[i] + (effort[i + 1] - effort[i]) * (f - i);
  };
  // effort speed implied by the key times
  const STEP = 1 / 240;
  const M = Math.round(DURATION_S / STEP);
  const raw: number[] = [];
  for (let j = 0; j < M; j++) {
    const a = uToEffort(keyToU(j * STEP));
    const b = uToEffort(keyToU((j + 1) * STEP));
    raw.push((b - a) / STEP);
  }
  // Gaussian low-pass with zero-speed padding at both ends (gentle start/stop)
  const sigma = 1.2 / STEP;
  const R = Math.ceil(sigma * 3);
  const kern: number[] = [];
  for (let k = -R; k <= R; k++) kern.push(Math.exp(-(k * k) / (2 * sigma * sigma)));
  const ksum = kern.reduce((x, y) => x + y, 0);
  const smooth: number[] = [];
  for (let j = 0; j < M; j++) {
    let acc = 0;
    for (let k = -R; k <= R; k++) {
      const q = j + k;
      if (q >= 0 && q < M) acc += raw[q] * kern[k + R];
    }
    // taper the very ends to exactly zero speed
    const edge = Math.min(1, Math.min(j, M - 1 - j) / (1.6 / STEP));
    smooth.push((acc / ksum) * (edge * edge * (3 - 2 * edge)));
  }
  // integrate, rescale to the full path, then map effort → u
  const cum: number[] = [0];
  for (let j = 0; j < M; j++) cum.push(cum[j] + smooth[j] * STEP);
  const scale = effort[N] / cum[M];
  let cursor = 0;
  const table: number[] = [];
  for (let j = 0; j <= M; j++) {
    const e = cum[j] * scale;
    while (cursor < N && effort[cursor + 1] < e) cursor++;
    const e0 = effort[cursor];
    const e1 = effort[Math.min(N, cursor + 1)];
    const f = e1 > e0 ? (e - e0) / (e1 - e0) : 0;
    table.push((cursor + Math.min(1, Math.max(0, f))) / N);
  }
  return (t: number) => {
    const f = Math.min(M, Math.max(0, t / STEP));
    const i = Math.floor(f);
    return i >= M ? table[M] : table[i] + (table[i + 1] - table[i]) * (f - i);
  };
})();

/** Raw path sample (before the final smoothing). */
function rawAt(t: number) {
  const u = timeToU(t);
  return { pos: posCurve.getPoint(u), look: lookCurve.getPoint(u) };
}

/**
 * Final pass: Gaussian-smooth the sampled trajectory (σ = 0.25 s) to remove the tiny
 * velocity kinks Catmull-Rom leaves at every key. Sampled at 240 Hz, linearly interpolated.
 */
const smoothPath = (() => {
  const HZ = 240;
  const M = DURATION_S * HZ;
  const raw = Array.from({ length: M + 1 }, (_, i) => rawAt(i / HZ));
  const sigma = 0.25 * HZ;
  const R = Math.ceil(sigma * 3);
  const w = Array.from({ length: 2 * R + 1 }, (_, k) => Math.exp(-((k - R) ** 2) / (2 * sigma * sigma)));
  const pos: THREE.Vector3[] = [];
  const look: THREE.Vector3[] = [];
  for (let i = 0; i <= M; i++) {
    const p = new THREE.Vector3();
    const l = new THREE.Vector3();
    let ws = 0;
    for (let k = -R; k <= R; k++) {
      const q = Math.min(M, Math.max(0, i + k)); // clamp → endpoints stay put
      const wk = w[k + R];
      p.addScaledVector(raw[q].pos, wk);
      l.addScaledVector(raw[q].look, wk);
      ws += wk;
    }
    pos.push(p.divideScalar(ws));
    look.push(l.divideScalar(ws));
  }
  return { HZ, M, pos, look };
})();

export function droneAt(t: number) {
  const { HZ, M, pos, look } = smoothPath;
  const f = Math.min(M, Math.max(0, t * HZ));
  const i = Math.min(M - 1, Math.floor(f));
  const k = f - i;
  return { pos: pos[i].clone().lerp(pos[i + 1], k), look: look[i].clone().lerp(look[i + 1], k) };
}

// ---------------------------------------------------------------------------
// Hiệu ứng theo thời gian
// ---------------------------------------------------------------------------
/** Piecewise-linear lookup, clamped at both ends (no Remotion dependency → usable on the web). */
function keyed(t: number, ts: number[], vs: number[]) {
  if (t <= ts[0]) return vs[0];
  for (let i = 1; i < ts.length; i++) {
    if (t <= ts[i]) return vs[i - 1] + ((vs[i] - vs[i - 1]) * (t - ts[i - 1])) / (ts[i] - ts[i - 1]);
  }
  return vs[vs.length - 1];
}

/** Mái + trần: 1 = hiện, 0 = ẩn. */
export const roofOpacity = (t: number) =>
  keyed(t, [0, 8, 11, 21, 24.5, 48.2, 49.7, 60], [1, 1, 0, 0, 1, 1, 0, 0]);

/** Nhãn khu vực + phủ màu sàn theo loại khu. */
export const overlayOpacity = (t: number) =>
  keyed(t, [0, 11, 12.5, 19, 20.5, 54, 56, 60], [0, 0, 1, 1, 0, 0, 1, 1]);

export type Caption = { from: number; to: number; title: string; sub: string; legend?: boolean };
export const CAPTIONS: Caption[] = [
  { from: 0.6, to: 7, title: "Xí nghiệp 2 · Mô hình 3D nhà xưởng", sub: "Dựng lại theo mặt bằng và hình ảnh thực tế" },
  {
    from: 11.5,
    to: 19.5,
    title: "Mặt bằng tổng thể",
    sub: "6 chuyền treo · 3 khu may bệt · khu hoàn thành · kho, phối hàng, văn phòng",
    legend: true,
  },
  { from: 26.2, to: 34, title: "Lối đi chính", sub: "Cửa số 3 → giữa T6 Bệt và chuyền treo T3+5" },
  { from: 36.2, to: 43, title: "Khu để máy luân chuyển", sub: "Máy may dự trữ, điều chuyển nhanh giữa các chuyền" },
  { from: 44.5, to: 51, title: "Chuyền treo T4+7", sub: "Hệ thống treo tự động · trạm may hai bên ray" },
  { from: 54.5, to: 60, title: "XN2 · Bố trí sản xuất", sub: "Chuyền treo · May bệt · Hoàn thành · Kho & phối hàng", legend: true },
];
