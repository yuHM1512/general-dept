// Mặt bằng XN2 — số hoá từ "XN2 - Mặt bằng.png".
// Toạ độ được nhập thẳng bằng pixel của bản vẽ (dễ đối chiếu), rồi quy đổi sang mét.
// Trục: x = chiều dài xưởng (trái → phải trên bản vẽ), z = chiều sâu (trên → dưới), y = chiều cao.
// Kích thước là mô phỏng: 1 px ≈ 6 cm → xưởng ≈ 88 m × 41 m.

export const S = 0.06;
const CX = 876; // tâm bản vẽ theo px
const CZ = 504;
export const X = (px: number) => (px - CX) * S;
export const Z = (py: number) => (py - CZ) * S;

export type Rect = { x: number; z: number; w: number; d: number };
export const rect = (x1: number, y1: number, x2: number, y2: number): Rect => ({
  x: (X(x1) + X(x2)) / 2,
  z: (Z(y1) + Z(y2)) / 2,
  w: Math.abs(X(x2) - X(x1)),
  d: Math.abs(Z(y2) - Z(y1)),
});
export const edges = (r: Rect) => ({
  x0: r.x - r.w / 2,
  x1: r.x + r.w / 2,
  z0: r.z - r.d / 2,
  z1: r.z + r.d / 2,
});

export const WALL_H = 4.6; // chiều cao trần
export const PARAPET_H = 5.4; // tường bao ngoài (có tường chắn mái)

export const BUILDING = rect(140, 162, 1612, 846);
export const ANNEX = rect(1612, 253, 1708, 732); // dãy phòng chức năng bên phải

export type ZoneKind = "treo" | "bet" | "rai" | "pack" | "kho" | "office";

export const KIND_COLORS: Record<ZoneKind, string> = {
  treo: "#2563eb",
  bet: "#16a34a",
  rai: "#9333ea",
  pack: "#d97706",
  kho: "#64748b",
  office: "#0e7490",
};

export const KIND_NAMES: Record<ZoneKind, string> = {
  treo: "Chuyền treo",
  bet: "May bệt",
  rai: "Rải chuyền",
  pack: "Bỏ bao, xếp gói",
  kho: "Kho & phối hàng",
  office: "Văn phòng & kỹ thuật",
};

export type Zone = { id: string; label: string; kind: ZoneKind; r: Rect };

export const ZONES: Zone[] = [
  { id: "trangtri", label: "Trang trí", kind: "kho", r: rect(218, 162, 320, 236) },
  { id: "maylaptrinh", label: "Máy lập trình", kind: "kho", r: rect(142, 268, 318, 503) },
  { id: "mayduphong", label: "Máy dự phòng", kind: "kho", r: rect(142, 505, 318, 643) },
  { id: "phulieu", label: "Phụ liệu", kind: "kho", r: rect(142, 646, 318, 740) },
  { id: "phoihang", label: "Phối hàng", kind: "kho", r: rect(198, 740, 318, 846) },
  { id: "rai1", label: "Rải chuyền", kind: "rai", r: rect(374, 164, 938, 200) },
  { id: "rai2", label: "Rải chuyền", kind: "rai", r: rect(988, 164, 1520, 202) },
  { id: "t6", label: "T6 · Bệt", kind: "bet", r: rect(372, 245, 498, 762) },
  { id: "t28bet", label: "T2+8 · Bệt", kind: "bet", r: rect(980, 243, 1053, 764) },
  { id: "bobao", label: "Bỏ bao, xếp gói", kind: "pack", r: rect(567, 690, 910, 764) },
  { id: "maybet", label: "May – Bệt", kind: "bet", r: rect(1121, 646, 1450, 762) },
  { id: "vp1", label: "Văn phòng", kind: "office", r: rect(1612, 253, 1708, 339) },
  { id: "vp2", label: "Văn phòng", kind: "office", r: rect(1612, 339, 1708, 425) },
  { id: "baotri", label: "Bảo trì + Kỹ thuật", kind: "office", r: rect(1612, 425, 1708, 529) },
  { id: "ktnhan", label: "P. Kiểm tra nhãn", kind: "office", r: rect(1612, 529, 1708, 610) },
  { id: "hutam", label: "Hút ẩm", kind: "office", r: rect(1612, 610, 1708, 732) },
  { id: "hutchi", label: "Hút chỉ, cắt dây", kind: "office", r: rect(1545, 560, 1612, 846) },
];

// Chuyền treo: mỗi làn là một vòng ray chạy dọc trục z, trạm may hai bên.
export type Lane = { id: string; label: string; r: Rect };
export const LANES: Lane[] = [
  { id: "c1a", label: "T3+5", r: rect(567, 245, 671, 690) },
  { id: "c1b", label: "T3+5", r: rect(671, 245, 788, 646) },
  { id: "c1c", label: "T2+8", r: rect(788, 245, 910, 690) },
  { id: "c2a", label: "T1", r: rect(1121, 245, 1236, 646) },
  { id: "c2b", label: "T4+7", r: rect(1236, 245, 1350, 646) },
  { id: "c2c", label: "T4+7", r: rect(1350, 245, 1478, 646) },
];

// Khối đặc (cầu thang / WC) — ô đen trên bản vẽ.
export const CORES: Rect[] = [rect(140, 162, 218, 236), rect(140, 740, 198, 846)];

// Cửa trên tường bao: [x1, x2] theo px.
export const DOORS_NORTH: { px: [number, number]; label?: string }[] = [
  { px: [322, 374] },
  { px: [938, 988], label: "Cửa số 1" },
  { px: [1518, 1568], label: "Cửa số 2" },
];
export const DOORS_SOUTH: { px: [number, number]; label?: string }[] = [
  { px: [322, 374] },
  { px: [654, 704], label: "Cửa số 3" },
  { px: [1176, 1226], label: "Cửa số 4" },
];

// Lối đi lát gạch xám (giống ảnh thực tế).
export const AISLES: Rect[] = [
  rect(320, 764, 1545, 846), // lối chính phía dưới (Cửa 3, Cửa 4)
  rect(318, 202, 1530, 245), // lối trên, dọc rải chuyền
  rect(318, 162, 372, 846), // lối dọc khu kho
  rect(498, 245, 567, 764),
  rect(910, 245, 980, 690),
  rect(1053, 245, 1121, 764),
  rect(1478, 202, 1612, 560),
];

// Lưới cột (px) — đặt ở ranh giới khu để không chắn lối camera bay.
export const COLUMN_XS = [435, 788, 1015, 1236, 1500];
export const COLUMN_ZS = [380, 520, 680];

// Chuyền bệt: hướng dãy bàn và số dãy (dùng chung cho 3D và mặt bằng 2D).
export const FLAT_LINES: { zone: string; axis: "x" | "z"; rows: number }[] = [
  { zone: "t6", axis: "z", rows: 2 },
  { zone: "t28bet", axis: "z", rows: 1 },
  { zone: "maybet", axis: "x", rows: 2 },
];

// Ray treo: vòng ray trong mỗi làn + bước trạm may (dùng chung cho 3D và 2D).
export const RAIL_GAP = 0.35;
export const STATION_STEP = 1.45;
export const STATION_OFFSET = 1.75;
export function laneRail(l: Lane) {
  const { z0, z1 } = edges(l.r);
  return { cx: l.r.x, zs: z0 + 2.3, ze: z1 - 0.8, z0, z1 };
}
/** z of each station pair along a lane. */
export function laneStations(l: Lane) {
  const { zs, ze } = laneRail(l);
  const out: number[] = [];
  for (let z = zs + 0.6; z < ze - 0.3; z += STATION_STEP) out.push(z);
  return out;
}
