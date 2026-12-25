import { agents } from "../src/scene/sim";
const movers = agents().filter((a) => /^(btp|fg|carton_out|walk)/.test(a.id));
// footprint: circles along local +x (pusher at origin, trolley ahead)
const fp = (id: string) => (id.startsWith("walk") ? [[0, 0.28]] : [[0, 0.28], [0.72, 0.36], [1.32, 0.36]]);
let worst = new Map<string, { d: number; t: number }>();
for (let t = 0; t < 4000; t += 0.25) {
  const P = movers.map((a) => ({ id: a.id, p: a.pose(t) }));
  for (let i = 0; i < P.length; i++)
    for (let j = i + 1; j < P.length; j++) {
      const A = P[i], B = P[j];
      if (A.p.hidden || B.p.hidden) continue;
      let m = Infinity;
      for (const [fa, ra] of fp(A.id)) for (const [fb, rb] of fp(B.id)) {
        const ax = A.p.x + Math.cos(A.p.yaw) * fa, az = A.p.z - Math.sin(A.p.yaw) * fa;
        const bx = B.p.x + Math.cos(B.p.yaw) * fb, bz = B.p.z - Math.sin(B.p.yaw) * fb;
        m = Math.min(m, Math.hypot(ax - bx, az - bz) - ra - rb);
      }
      const k = A.id + "|" + B.id;
      const w = worst.get(k);
      if (!w || m < w.d) worst.set(k, { d: m, t });
    }
}
const rows = [...worst.entries()].sort((a, b) => a[1].d - b[1].d).slice(0, 12);
for (const [k, v] of rows) console.log(k.padEnd(26), v.d.toFixed(2), "t=" + v.t);
