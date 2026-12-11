import { distribution, CYCLE, type Pose } from "../src/scene/sim";
const circ = (p: Pose) => [[0, 0.28], [0.72, 0.36], [1.32, 0.36]].map(([f, r]) => [p.x + Math.cos(p.yaw) * f, p.z - Math.sin(p.yaw) * f, r]);
function score(phase: number[], split: number[]) {
  const fns = distribution({ phase, split });
  let m = Infinity;
  for (let t = 0; t < CYCLE; t += 0.5) {
    const C = fns.map((f) => circ(f(t)));
    for (let i = 0; i < 3; i++) for (let j = i + 1; j < 3; j++)
      for (const [ax, az, ra] of C[i]) for (const [bx, bz, rb] of C[j]) m = Math.min(m, Math.hypot(ax - bx, az - bz) - ra - rb);
  }
  return m;
}
let best = { s: -Infinity, phase: [0, 0, 0], split: [0.5, 0.5, 0.5] };
const splits = [0.25, 0.5, 0.75];
for (const s0 of splits) for (const s1 of splits) for (const s2 of splits)
  for (let p1 = 0; p1 < CYCLE; p1 += 4) for (let p2 = 0; p2 < CYCLE; p2 += 4) {
    const sc = score([0, p1, p2], [s0, s1, s2]);
    if (sc > best.s) { best = { s: sc, phase: [0, p1, p2], split: [s0, s1, s2] }; }
  }
console.log(JSON.stringify(best));
