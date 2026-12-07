import type { Builder } from "../builder";
import { BUILDING, edges, ZONES, type Rect } from "../layout";
import { basketCart, btpTrolley, cartonStack, pallet, seated, sewTable, shelfUnit, standing } from "./props";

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
  // Phụ liệu: white shelves full of cartons
  {
    const r = zone("phulieu");
    const { x0, x1, z0 } = edges(r);
    shelfUnit(b, (x0 + x1) / 2 - 0.5, z0 + 0.6, "x", r.w - 2.5, rnd);
    shelfUnit(b, x0 + 0.6, r.z + 0.6, "z", r.d - 2.4, rnd);
    shelfUnit(b, r.x + 0.5, r.z + 1.3, "x", 5, rnd);
    pallet(b, r.x + 3.5, r.z + 1.5);
  }
  // Phối hàng: BTP trolleys, blue pallets, sorting table, big wall fan
  {
    const r = zone("phoihang");
    const { x0, x1, z0 } = edges(r);
    for (let i = 0; i < 4; i++) btpTrolley(b, x0 + 1.2 + i * 1.5, z0 + 1.2, rnd, "z");
    shelfUnit(b, x1 - 0.6, r.z + 0.6, "z", r.d - 2.5, rnd);
    for (let i = 0; i < 2; i++) pallet(b, x1 - 2.2, r.z - 1 + i * 1.3, "z");
    b.on("tableTop", r.x, 0.8, r.z + 1.8, 2.2, 0.05, 0.9);
    basketCart(b, r.x - 1.6, r.z + 1.8);
    standing(b, r.x, r.z + 0.6, rnd, 0, 1);
    standing(b, x0 + 2, z0 + 2.6, rnd, 0, -1);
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
  // pallets and carton stock along the left aisle
  for (let i = 0; i < 3; i++) cartonStack(b, -31.9, 3 + i * 1.4, rnd, 2);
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
  desks(zone("vp1"), 3);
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
