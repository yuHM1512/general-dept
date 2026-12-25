// Sculta-Pipe script for the industrial lockstitch machine (JUKI/JACK/Brother style).
// Modelling frame (Sculta is Z-up, millimetres):
//   x = along the table (x < 0 = needle head, operator's left), y = away from the operator, z = up,
//   z = 0 is the table top. One part per scene material: body (cream casting), dark, steel.

/** Sample a quadratic Bézier (without its start point). */
function quad(p0, c, p1, n = 4) {
  const out = [];
  for (let i = 1; i <= n; i++) {
    const t = i / n;
    const a = (1 - t) * (1 - t), b = 2 * (1 - t) * t, d = t * t;
    out.push([a * p0[0] + b * c[0] + d * p1[0], a * p0[1] + b * c[1] + d * p1[1]]);
  }
  return out;
}

/** Side silhouette (x, z) of pillar + arm + head — the v1 `sewHead` outline, sampled. */
function silhouette() {
  const pts = [[215, 40]];
  const go = (c, p, n) => pts.push(...quad(pts[pts.length - 1], c, p, n));
  go([235, 180], [228, 290], 4); // pillar back, slight belly
  go([225, 345], [170, 348], 4); // rounded arm shoulder
  pts.push([-190, 345]);
  go([-236, 343], [-236, 300], 3); // head top corner
  pts.push([-232, 105]);
  go([-230, 95], [-215, 95], 2);
  pts.push([-125, 95]);
  go([-115, 100], [-115, 115], 2);
  pts.push([-115, 215]);
  go([-110, 228], [-90, 228], 2); // throat corner
  pts.push([80, 228]);
  go([125, 225], [128, 180], 3); // pillar front curve
  pts.push([135, 40]);
  return pts;
}

const P = (pts) => "[" + pts.map(([x, y]) => `(${x.toFixed(1)}, ${y.toFixed(1)})`).join(", ") + "]";

export function sewMachineScript() {
  return `
units("mm")

_arm = extrude2d(${P(silhouette())}, -48, 48) | rot(90, 0, 0) | bevel(sharp, 7)
_bed = box(480, 178, 50, z0=0) | bevel(sharp, 6)
_head = box(118, 112, 236, at=(-178, 0, 222)) | bevel(sharp, 9)
_cover = box(44, 92, 200, at=(214, 6, 142)) | bevel(sharp, 12)
body = _bed | add(_arm) | add(_head) | add(_cover) | smooth(angle=30)
  | mat("body", color=(0.93, 0.91, 0.86), roughness=0.45)


_spk = box(108, 9, 18)
_wheel = pipe(64, 50, 24) | add(_spk) | add(_spk | rot(0, 0, 60)) | add(_spk | rot(0, 0, 120))
  | add(cyl(17, 34, segs=20)) | rot(0, 90, 0) | move(258, 0, 290)
_plate = box(8, 98, 190, at=(-240, 0, 228)) | bevel(sharp, 3)
_panel = box(92, 14, 56, at=(60, -52, 298)) | bevel(sharp, 4)
_knob = cyl(13, 20, segs=16, axis=y) | rot(0, 0, 0)
dark = _wheel | add(_plate) | add(_panel)
  | add(_knob, at=[(-150, -58, 318), (-110, -58, 318)])
  | add(box(14, 30, 70, at=(-140, 44, 160)) | bevel(sharp, 4))
  | smooth(angle=30)
  | mat("dark", color=(0.24, 0.26, 0.29), roughness=0.45)


steel = cyl(5, 70, segs=12, at=(-200, -22, 108))
  | add(cyl(6, 80, segs=12, at=(-182, -22, 112)))
  | add(box(42, 26, 8, at=(-190, -22, 76)) | bevel(sharp, 2))
  | add(box(90, 96, 5, at=(-190, 0, 52)))
  | add(cyl(20, 26, segs=16, at=(150, -60, 62)))
  | add(cyl(5, 560, segs=10, at=(170, 140, 280)))
  | add(box(10, 190, 10, at=(170, 140, 560)))
  | add(cyl(4, 150, segs=8, axis=y, at=(-40, -44, 330)))
  | smooth(angle=30)
  | mat("steel", color=(0.62, 0.65, 0.68), metallic=0.7, roughness=0.35)
`;
}
