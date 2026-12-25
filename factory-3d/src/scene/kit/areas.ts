import type { Builder } from "../builder";
import { BUILDING, edges, ZONES, type Rect } from "../layout";
import { basketCart, btpTrolley, pallet, seated, sewTable, shelfUnit, standing } from "./props";

type Rnd = () => number;
const zone = (id: string): Rect => ZONES.find((z) => z.id === id)!.r;

export function storageAreas(b: Builder, rnd: Rnd) {
  // Máy lập trình: programmed machines on benches, 3 rows along z
  {
    const r = zone("maylaptrinh");
    const { z0, z1 } = edges(r);
    for (const dx of [-3.4, 0, 3.4]) {
      for (let z = z0 + 1.4; z < z1 - 1; z += 1.5) {
        for (const s of [-1, 1]) {
          sewTable(b, r.x + dx + s * 0.4, z, "z", 1.2);
          if (rnd() < 0.4) b.on("machineDark", r.x + dx + s * 0.4, 0.74, z, 0.4, 0.32, 0.55);
        }
      }
    }
    standing(b, r.x + 1.7, r.z + 3, rnd, 0, -1);
  }
  // Máy dự phòng: covered spare machines
  {
    const r = zone("mayduphong");
    const { x0, z0, z1 } = edges(r);
    for (let x = x0 + 1.4; x < r.x + r.w / 2 - 1; x += 1.6)
      for (let z = z0 + 1.2; z < z1 - 1; z += 1.5)
        b.on("tint", x, 0, z, 0.9, 1.0 + rnd() * 0.25, 1.1, rnd() < 0.55 ? "#2f5fa8" : "#5e7d56");
  }
  // Phụ liệu: shelves run horizontally (along x), parallel rows with picking aisles
  {
    const r = zone("phulieu");
    const { z0 } = edges(r);
    for (const dz of [0.7, 2.5, 4.3]) shelfUnit(b, r.x - 0.4, z0 + dz, "x", r.w - 2.6, rnd);
  }
  // Phối hàng: sorting table against the wall, accessory trolleys on the open side
  {
    const r = zone("phoihang");
    const { x0, x1, z0, z1 } = edges(r);
    const tz = (z0 + 1.2 + z1 - 0.5) / 2;
    const tl = z1 - 0.5 - (z0 + 1.2);
    b.shadow(x0 + 0.6, tz, 1.4, tl + 0.4);
    b.on("tableTop", x0 + 0.6, 0.8, tz, 1.0, 0.05, tl);
    for (const e of [-1, 1]) for (const f of [-0.42, 0.42]) b.on("steel", x0 + 0.6 + f, 0, tz + e * (tl / 2 - 0.1), 0.05, 0.8, 0.05);
    for (let z = z0 + 1.6; z < z1 - 0.8; z += 0.8)
      if (rnd() < 0.75) b.on("tint", x0 + 0.6, 0.85, z, 0.6, 0.06 + rnd() * 0.18, 0.5, rnd() < 0.5 ? "#2b2c31" : "#8c7350");
    standing(b, x0 + 1.55, tz - 1, rnd, -1, 0);
    standing(b, x0 + 1.55, tz + 1.2, rnd, -1, 0);
    // xe đẩy chứa phụ liệu
    for (let i = 0; i < 4; i++) btpTrolley(b, x1 - 0.8, z0 + 1.2 + i * 1.4, rnd, "z");
    basketCart(b, r.x + 0.3, z0 + 1.2);
    pallet(b, r.x + 0.3, z1 - 1.2);
  }
  // Trang trí: worktables
  {
    const r = zone("trangtri");
    b.on("tableTop", r.x, 0.8, r.z, r.w - 1.6, 0.05, 1.2);
    for (const s of [-1, 1]) seated(b, r.x + s * 1.2, r.z + 1, rnd, 0, -1);
  }
  // fan + exit door on west wall near Phối hàng
  const west = edges(BUILDING).x0 + 0.2;
  b.box("fan", west + 0.05, 2.6, zone("phulieu").z, 0.15, 1.6, 1.6);
}

export function serviceRooms(b: Builder, rnd: Rnd) {
  const desks = (r: Rect, n: number) => {
    const { z0 } = edges(r);
    for (let i = 0; i < n; i++) {
      const z = z0 + 1.4 + i * 1.8;
      b.on("desk", r.x, 0.74, z, 1.4, 0.04, 0.7);
      for (const s of [-1, 1]) b.on("steel", r.x + s * 0.65, 0, z, 0.04, 0.74, 0.6);
      b.on("monitor", r.x, 0.78, z - 0.15, 0.5, 0.32, 0.04);
      if (rnd() < 0.75) seated(b, r.x, z + 0.65, rnd, 0, -1);
    }
  };
  // Phòng họp: long table, chairs, wall TV
  {
    const r = zone("vp1");
    b.shadow(r.x, r.z, 1.8, 3.6);
    b.on("desk", r.x, 0.74, r.z, 1.2, 0.05, 3.2);
    for (const e of [-1.3, 1.3]) b.on("steel", r.x, 0, r.z + e, 0.9, 0.74, 0.06);
    for (const s of [-1, 1])
      for (let i = 0; i < 4; i++) {
        const z = r.z - 1.2 + i * 0.8;
        b.on("stool", r.x + s * 0.95, 0, z, 0.45, 0.46, 0.45);
        b.on("stool", r.x + s * 1.15, 0.46, z, 0.06, 0.5, 0.45);
        if (rnd() < 0.35) seated(b, r.x + s * 1.0, z, rnd, -s, 0);
      }
    const { z0 } = edges(r);
    b.box("tvFrame", r.x, 1.7, z0 + 0.16, 1.6, 0.92, 0.06);
    b.box("tvScreen", r.x, 1.7, z0 + 0.2, 1.48, 0.82, 0.02);
  }
  desks(zone("vp2"), 3);
  {
    const r = zone("baotri");
    b.on("wood", r.x, 0.85, r.z - 1, 2.6, 0.06, 0.9);
    shelfUnit(b, r.x + 1.9, r.z + 1, "z", 2.4, rnd);
    sewTable(b, r.x - 1, r.z + 1.5, "x");
    standing(b, r.x, r.z - 0.2, rnd, 0, -1);
  }
  {
    const r = zone("ktnhan");
    b.on("tableTop", r.x, 0.78, r.z, 2.4, 0.05, 1.1);
    b.on("board", r.x, 0.83, r.z, 1.0, 0.02, 0.6);
    for (const s of [-1, 1]) seated(b, r.x + s * 0.7, r.z + 0.95, rnd, 0, -1);
  }
  {
    const r = zone("hutam");
    for (let i = 0; i < 3; i++) b.on("cabinet", r.x - 1.6 + i * 1.6, 0, r.z - 2, 1.0, 1.7, 0.7);
    shelfUnit(b, r.x, r.z + 1.8, "x", 3.6, rnd);
  }
  // Chấm công + bảng thông báo on the east wall, near Cửa số 2
  {
    const r = zone("chamcong");
    const wx = edges(BUILDING).x1 - 0.19;
    b.box("steel", wx - 0.03, 1.65, r.z + 0.6, 0.05, 1.3, 2.5);
    b.box("board", wx - 0.06, 1.65, r.z + 0.6, 0.03, 1.18, 2.38);
    b.box("boardRed", wx - 0.075, 2.17, r.z + 0.6, 0.02, 0.12, 2.38);
    for (let i = 0; i < 6; i++)
      b.box("cloth", wx - 0.08, 1.35 + (i % 2) * 0.42, r.z - 0.3 + Math.floor(i / 2) * 0.62, 0.01, 0.3, 0.22);
    // time clock + card rack
    b.box("monitor", wx - 0.08, 1.45, r.z - 1.6, 0.12, 0.3, 0.24);
    b.box("led", wx - 0.15, 1.52, r.z - 1.6, 0.01, 0.08, 0.16);
    b.box("steel", wx - 0.05, 1.4, r.z - 2.3, 0.06, 0.8, 0.5);
  }
  {
    const r = zone("hutchi");
    const { z0, z1 } = edges(r);
    for (let z = z0 + 2; z < z1 - 2; z += 3) {
      b.on("machineDark", r.x, 0, z, 1.1, 1.1, 1.3);
      b.cyl("steel", r.x, 1.1, z, 0.08, 1.2);
      b.cylX("steel", r.x - 0.6, 2.3, z, 0.06, 1.2);
    }
    standing(b, r.x - 1.2, r.z, rnd, 1, 0);
  }
}
