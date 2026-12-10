// Procedural "factory hall" environment map (replaces three's generic RoomEnvironment).
// A low, wide hall: warm tile floor, white walls with a tiled band, rows of fluorescent
// tubes on the ceiling and a strip of daylight windows on the long sides — so reflections on
// aluminium rails, steel, machine bodies and the glossy floor show what the real hall shows.
// Built from unlit boxes (HDR colours > 1 for emitters), prefiltered once with PMREM.
import * as THREE from "three";

const box = new THREE.BoxGeometry(1, 1, 1);

function basic(rgb: [number, number, number], side: THREE.Side = THREE.FrontSide) {
  const m = new THREE.MeshBasicMaterial({ side, toneMapped: false });
  m.color.setRGB(...rgb, THREE.LinearSRGBColorSpace);
  return m;
}

export class FactoryEnvironment extends THREE.Scene {
  constructor() {
    super();
    // hall: 60 × 4.6 × 32 m, camera (PMREM origin) at working height 1.6 m
    const W = 60, H = 4.6, D = 32, Y0 = -1.6;
    const add = (m: THREE.Material, x: number, y: number, z: number, sx: number, sy: number, sz: number) => {
      const o = new THREE.Mesh(box, m);
      o.position.set(x, y, z);
      o.scale.set(sx, sy, sz);
      this.add(o);
    };
    add(basic([0.62, 0.62, 0.6], THREE.BackSide), 0, Y0 + H / 2, 0, W, H, D); // walls + ceiling
    add(basic([0.3, 0.24, 0.19]), 0, Y0 - 0.05, 0, W, 0.1, D); // beige tile floor (darker)
    add(basic([0.78, 0.79, 0.78]), 0, Y0 + 0.95, D / 2 - 0.06, W, 1.9, 0.1); // white wall tiles
    add(basic([0.78, 0.79, 0.78]), 0, Y0 + 0.95, -D / 2 + 0.06, W, 1.9, 0.1);
    // daylight windows high on the long walls
    const sky = basic([1.5, 1.7, 1.95]);
    for (let x = -W / 2 + 4; x < W / 2 - 2; x += 6) {
      add(sky, x, Y0 + 3.0, D / 2 - 0.1, 3.2, 1.1, 0.05);
      add(sky, x, Y0 + 3.0, -D / 2 + 0.1, 3.2, 1.1, 0.05);
    }
    // fluorescent tube rows (long axis along z, like the lines below them)
    // (kept moderately bright and not too thin: tiny HDR emitters alias into speckles on rough mips)
    const tube = basic([3.0, 3.1, 3.3]);
    for (let x = -W / 2 + 2; x <= W / 2 - 2; x += 2.4)
      for (let z = -D / 2 + 2; z < D / 2 - 2; z += 2.2) add(tube, x, Y0 + H - 0.2, z, 0.3, 0.05, 1.4);
    // a few dark masses (lines, racks) to break up the lower hemisphere
    const dark = basic([0.16, 0.17, 0.18]);
    for (let x = -W / 2 + 5; x < W / 2 - 4; x += 7) add(dark, x, Y0 + 1.1, 9, 2.6, 2.2, 6);
  }

  dispose() {
    this.traverse((o) => {
      if (o instanceof THREE.Mesh) (o.material as THREE.Material).dispose();
    });
  }
}
