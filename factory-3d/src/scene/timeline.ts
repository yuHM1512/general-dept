import * as THREE from "three";

export const FPS = 30;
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
  { t: 28.5, pos: [-17.8, 2.0, 17.8], look: [-20.6, 1.8, 8] },
  { t: 30.5, pos: [-20.6, 2.0, 11], look: [-20.6, 1.8, -4] },
  { t: 34.5, pos: [-20.6, 2.1, -11], look: [-18, 2, -18] },
  // 5. Lối trên dọc khu Rải chuyền
  { t: 36.5, pos: [-16, 2.4, -16.8], look: [-5, 2, -16.5] },
  { t: 41, pos: [8, 2.6, -16.8], look: [20, 2, -16] },
  // 6. Rẽ vào chuyền treo T4+7, bay trên ray treo
  { t: 44, pos: [20, 3.1, -16.4], look: [25, 2.4, -10] },
  { t: 46, pos: [25, 3.6, -12], look: [25, 1.5, 0] },
  { t: 50, pos: [25, 3.6, 4], look: [25, 1.2, 14] },
  // 7. Bay lên xuyên mái, kết bằng toàn cảnh
  { t: 53, pos: [26, 10, 16], look: [20, 0, 4] },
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
const timeToU = monotone(
  DRONE_KEYS.map((k) => k.t),
  DRONE_KEYS.map((_, i) => i / (DRONE_KEYS.length - 1)),
);

export function droneAt(t: number) {
  const u = timeToU(t);
  return { pos: posCurve.getPoint(u), look: lookCurve.getPoint(u) };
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
  keyed(t, [0, 8, 11, 21, 24.5, 49.6, 51.4, 60], [1, 1, 0, 0, 1, 1, 0, 0]);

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
    sub: "6 chuyền treo · 3 khu may bệt · rải chuyền · kho, phối hàng, văn phòng",
    legend: true,
  },
  { from: 26.2, to: 34, title: "Lối đi chính", sub: "Cửa số 3 → giữa T6 Bệt và chuyền treo T3+5" },
  { from: 36.2, to: 43, title: "Khu rải chuyền", sub: "Cấp bán thành phẩm cho đầu chuyền" },
  { from: 44.5, to: 51, title: "Chuyền treo T4+7", sub: "Hệ thống treo tự động · trạm may hai bên ray" },
  { from: 54.5, to: 60, title: "XN2 · Bố trí sản xuất", sub: "Chuyền treo · May bệt · Kho & phối hàng", legend: true },
];
