import * as THREE from "three";

const std = (color: string, o: THREE.MeshStandardMaterialParameters = {}) =>
  new THREE.MeshStandardMaterial({ color, roughness: 0.8, ...o });

function canvasTexture(w: number, h: number, draw: (g: CanvasRenderingContext2D) => void) {
  const c = document.createElement("canvas");
  c.width = w;
  c.height = h;
  draw(c.getContext("2d")!);
  const t = new THREE.CanvasTexture(c);
  t.colorSpace = THREE.SRGBColorSpace;
  t.anisotropy = 8;
  return t;
}

// Line-production dashboard like the TVs at each line head in the photos.
function dashboardTexture() {
  return canvasTexture(512, 288, (g) => {
    g.fillStyle = "#f4f6fb";
    g.fillRect(0, 0, 512, 288);
    g.fillStyle = "#0b2e63";
    g.fillRect(0, 0, 512, 46);
    g.fillStyle = "#ffffff";
    g.font = "bold 20px Segoe UI, Arial";
    g.fillText("SẢN LƯỢNG CHUYỀN", 16, 30);
    g.fillText("10:13", 440, 30);
    for (let i = 0; i < 6; i++) {
      g.fillStyle = "#ffffff";
      g.fillRect(12 + i * 83, 58, 75, 92);
      g.fillStyle = "#0b2e63";
      g.font = "bold 26px Segoe UI, Arial";
      g.fillText(String(140 + ((i * 37) % 60)), 20 + i * 83, 112);
      g.fillStyle = "#8aa0bf";
      g.fillRect(20 + i * 83, 126, 52, 6);
    }
    g.fillStyle = "#1f4f9c";
    g.fillRect(12, 162, 488, 10);
    for (let i = 0; i < 6; i++) {
      g.fillStyle = "#e02424";
      g.fillRect(24 + i * 80, 196, 60, 54);
      g.fillStyle = "#ffffff";
      g.font = "bold 18px Segoe UI, Arial";
      g.fillText(`${85 + i * 2}%`, 34 + i * 80, 230);
    }
  });
}

export function signTexture(title: string, sub: string) {
  return canvasTexture(1600, 220, (g) => {
    g.fillStyle = "#002c50";
    g.fillRect(0, 0, 1600, 220);
    g.fillStyle = "#1b6d24";
    g.fillRect(0, 196, 1600, 24);
    g.fillStyle = "#ffffff";
    g.font = "800 112px Segoe UI, Arial";
    g.textBaseline = "middle";
    g.fillText(title, 60, 100);
    g.font = "600 44px Segoe UI, Arial";
    g.fillStyle = "#b9d3ea";
    const w = g.measureText(sub).width;
    g.fillText(sub, 1540 - w, 104);
  });
}

/** Deterministic PRNG for textures. */
function trng(seed: number) {
  return () => {
    seed |= 0;
    seed = (seed + 0x6d2b79f5) | 0;
    let t = Math.imul(seed ^ (seed >>> 15), 1 | seed);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}

/** Ceramic tile texture with per-tile tone variation, scuffs and grout. */
export function tileTexture(base: string, grout: string, tiles = 4, seed = 7, wear = 1) {
  const r = trng(seed);
  const t = canvasTexture(1024, 1024, (g) => {
    const step = 1024 / tiles;
    g.fillStyle = base;
    g.fillRect(0, 0, 1024, 1024);
    for (let i = 0; i < tiles; i++)
      for (let j = 0; j < tiles; j++) {
        const v = r();
        g.fillStyle = v < 0.5 ? `rgba(255,255,255,${0.03 + v * 0.08})` : `rgba(60,40,30,${(v - 0.5) * 0.09})`;
        g.fillRect(i * step, j * step, step, step);
        // soft scuffs / foot traffic
        for (let k = 0; k < 6 * wear; k++) {
          const x = i * step + r() * step;
          const y = j * step + r() * step;
          const rad = 6 + r() * 40;
          const gr = g.createRadialGradient(x, y, 0, x, y, rad);
          gr.addColorStop(0, `rgba(70,55,45,${0.05 * wear})`);
          gr.addColorStop(1, "rgba(70,55,45,0)");
          g.fillStyle = gr;
          g.fillRect(x - rad, y - rad, rad * 2, rad * 2);
        }
      }
    g.strokeStyle = grout;
    g.lineWidth = 5;
    for (let i = 0; i <= tiles; i++) {
      g.beginPath();
      g.moveTo(i * step, 0);
      g.lineTo(i * step, 1024);
      g.moveTo(0, i * step);
      g.lineTo(1024, i * step);
      g.stroke();
    }
  });
  t.wrapS = t.wrapT = THREE.RepeatWrapping;
  t.anisotropy = 8;
  return t;
}

/** Roughness map matching tileTexture: glossy glaze, rough grout and patchy wear. */
export function tileRoughness(tiles = 4, seed = 7) {
  const r = trng(seed + 1);
  const t = canvasTexture(512, 512, (g) => {
    const step = 512 / tiles;
    g.fillStyle = "rgb(150,150,150)";
    g.fillRect(0, 0, 512, 512);
    for (let k = 0; k < 60; k++) {
      const x = r() * 512;
      const y = r() * 512;
      const rad = 20 + r() * 70;
      const gr = g.createRadialGradient(x, y, 0, x, y, rad);
      const c = 150 + Math.round(r() * 90);
      gr.addColorStop(0, `rgba(${c},${c},${c},0.6)`);
      gr.addColorStop(1, `rgba(${c},${c},${c},0)`);
      g.fillStyle = gr;
      g.fillRect(x - rad, y - rad, rad * 2, rad * 2);
    }
    g.strokeStyle = "rgb(235,235,235)";
    g.lineWidth = 4;
    for (let i = 0; i <= tiles; i++) {
      g.beginPath();
      g.moveTo(i * step, 0);
      g.lineTo(i * step, 512);
      g.moveTo(0, i * step);
      g.lineTo(512, i * step);
      g.stroke();
    }
  });
  t.colorSpace = THREE.NoColorSpace;
  t.wrapS = t.wrapT = THREE.RepeatWrapping;
  return t;
}

/** Map a texture by world position (x+z, y) so tiles keep their size on stretched instanced boxes. */
function worldMapped(m: THREE.MeshStandardMaterial, metres: number) {
  m.onBeforeCompile = (sh) => {
    sh.uniforms.uTileScale = { value: 1 / metres };
    sh.vertexShader = sh.vertexShader
      .replace("#include <common>", "#include <common>\nvarying vec3 vWorldP;")
      .replace(
        "#include <worldpos_vertex>",
        `#include <worldpos_vertex>
        vec4 wp4 = vec4(transformed, 1.0);
        #ifdef USE_INSTANCING
          wp4 = instanceMatrix * wp4;
        #endif
        vWorldP = (modelMatrix * wp4).xyz;`,
      );
    sh.fragmentShader = sh.fragmentShader
      .replace("#include <common>", "#include <common>\nvarying vec3 vWorldP;\nuniform float uTileScale;")
      .replace(
        "#include <map_fragment>",
        `vec4 sampledDiffuseColor = texture2D(map, vec2(vWorldP.x + vWorldP.z, vWorldP.y) * uTileScale);
        diffuseColor *= sampledDiffuseColor;`,
      );
  };
  m.customProgramCacheKey = () => `world-${metres}`;
  return m;
}

/** Soil cross-section for the diorama's cut faces: turf, dark topsoil, clay strata, pebbles (top = surface). */
function soilTexture() {
  const r = trng(91);
  const t = canvasTexture(1024, 1024, (g) => {
    const bands: [number, string][] = [
      [0, "#4f6b34"], [0.025, "#3b2c20"], [0.12, "#5a4030"], [0.3, "#6e5038"], [0.46, "#7d5d3f"],
      [0.62, "#6a4c35"], [0.8, "#584032"], [1, "#4a372b"],
    ];
    for (let i = 0; i < bands.length - 1; i++) {
      const [y0, c] = bands[i];
      const y1 = bands[i + 1][0];
      g.fillStyle = c;
      g.fillRect(0, y0 * 1024, 1024, (y1 - y0) * 1024 + 1);
    }
    // wavy strata lines
    for (let k = 0; k < 14; k++) {
      const y = 140 + r() * 860;
      g.strokeStyle = `rgba(${r() < 0.5 ? "30,20,14" : "150,115,80"},${0.12 + r() * 0.15})`;
      g.lineWidth = 2 + r() * 6;
      g.beginPath();
      for (let x = 0; x <= 1024; x += 32) g.lineTo(x, y + Math.sin(x * 0.012 + k) * 6 + (r() - 0.5) * 4);
      g.stroke();
    }
    // pebbles and roots
    for (let k = 0; k < 900; k++) {
      const y = 60 + r() * 960;
      const rad = 1 + r() * (y > 400 ? 6 : 3);
      g.fillStyle = `rgba(${150 + r() * 60},${130 + r() * 50},${105 + r() * 40},${0.25 + r() * 0.35})`;
      g.beginPath();
      g.ellipse(r() * 1024, y, rad * 1.3, rad, r() * 3, 0, Math.PI * 2);
      g.fill();
    }
    g.fillStyle = "rgba(255,255,255,0.08)";
    g.fillRect(0, 22, 1024, 4);
  });
  t.wrapS = t.wrapT = THREE.RepeatWrapping;
  return t;
}

/** Soft radial blob used for baked contact shadows. */
function contactTexture() {
  const t = canvasTexture(128, 128, (g) => {
    const gr = g.createRadialGradient(64, 64, 4, 64, 64, 64);
    gr.addColorStop(0, "rgba(255,255,255,1)");
    gr.addColorStop(0.45, "rgba(255,255,255,0.55)");
    gr.addColorStop(1, "rgba(255,255,255,0)");
    g.fillStyle = gr;
    g.fillRect(0, 0, 128, 128);
  });
  t.colorSpace = THREE.NoColorSpace;
  return t;
}

function createMaterials() {
  const dash = dashboardTexture();
  return {
    tint: std("#ffffff"),
    contact: new THREE.MeshBasicMaterial({
      color: "#1d1712",
      alphaMap: contactTexture(),
      transparent: true,
      opacity: 0.7,
      depthWrite: false,
      polygonOffset: true,
      polygonOffsetFactor: -4,
    }),
    wall: std("#eef0ec", { roughness: 0.92, transparent: true }),
    wallExt: std("#e7e3da", { roughness: 0.95, transparent: true }),
    // white glazed wall tiles up to ~1.9 m (photos), 4 tiles per 1.2 m
    wallTile: worldMapped(std("#ffffff", { map: tileTexture("#f1f2f0", "#cfd3d3", 4, 31, 0.25), roughness: 0.22, transparent: true }), 1.2),
    plinth: std("#8f969c"),
    trim: std("#9aa3ab", { metalness: 0.3, roughness: 0.5, transparent: true }),
    column: std("#f6f6f3"),
    core: std("#5d6268"),
    glass: std("#4f6f84", { roughness: 0.12, metalness: 0.55, transparent: true }),
    shutter: std("#aab2ba", { metalness: 0.5, roughness: 0.45, transparent: true }),
    alu: std("#a9b0b7", { roughness: 0.38, metalness: 0.55, envMapIntensity: 0.6 }),
    steel: std("#8d949b", { roughness: 0.45, metalness: 0.6 }),
    tableTop: std("#f1ede4", { roughness: 0.6 }),
    wood: std("#c9a678"),
    machine: std("#ece9df", { roughness: 0.5 }),
    machineDark: std("#4a5058", { roughness: 0.5 }),
    stool: std("#e2e2dc"),
    shirt: std("#f7f7f3"),
    pants: std("#2b3340"),
    skin: std("#e2bd9f", { roughness: 0.62 }),
    hair: std("#1c1814", { roughness: 0.9 }),
    mask: std("#eef3f6", { roughness: 0.9 }),
    led: new THREE.MeshStandardMaterial({ color: "#ffffff", emissive: new THREE.Color("#fff6e0"), emissiveIntensity: 2 }),
    capBlue: std("#2f6fd6"),
    capPink: std("#e36aa0"),
    capYellow: std("#e3d63c"),
    hanger: std("#ec8fbc", { roughness: 0.45 }),
    cloth: new THREE.MeshStandardMaterial({ color: "#ffffff", roughness: 0.95, side: THREE.DoubleSide }),
    tvFrame: std("#1b1e23", { roughness: 0.4 }),
    tvScreen: new THREE.MeshStandardMaterial({
      map: dash,
      emissiveMap: dash,
      emissive: new THREE.Color("#ffffff"),
      emissiveIntensity: 0.9,
      roughness: 0.35,
    }),
    cabinet: std("#f4f4f7", { roughness: 0.5 }),
    basket: std("#2552c9", { roughness: 0.6 }),
    basketRed: std("#d9302c", { roughness: 0.6 }),
    cardboard: std("#b48a5a"),
    shelf: std("#f2f2f0"),
    pallet: std("#2148c0", { roughness: 0.6 }),
    tarpGreen: std("#5e7d56"),
    tarpBlue: std("#2f5fa8"),
    fireRed: std("#c0262d", { roughness: 0.5 }),
    fan: std("#2c3237", { metalness: 0.4, roughness: 0.5, transparent: true }),
    board: std("#ffffff"),
    boardRed: std("#d0312d"),
    desk: std("#d8c4a2"),
    monitor: std("#22262b", { roughness: 0.3 }),
    yellow: std("#e8b923", { roughness: 0.45 }),
    grass: std("#7d9a5a", { roughness: 1 }),
    // diorama: cut faces of the island (texture spans the full 7 m depth, see SITE)
    soil: worldMapped(std("#ffffff", { map: soilTexture(), roughness: 1 }), 7),
    // low section walls left standing when the roof + full walls fade (dollhouse cut)
    wallCut: std("#e7e3da", { roughness: 0.95 }),
    wallCap: std("#3c4045", { roughness: 0.8 }),
    paint: std("#f2f2ee", { roughness: 0.6 }),
    canopy: std("#5b7f86", { roughness: 0.45, metalness: 0.35 }),
    tire: std("#202326", { roughness: 0.85 }),
    carGlass: std("#25313b", { roughness: 0.08, metalness: 0.6 }),
    vehicle: std("#ffffff", { roughness: 0.35, metalness: 0.25 }),
    // 3-storey building around XN2: ground floor stays, floor 3 fades with the roof
    facade: std("#dcd7cd", { roughness: 0.9 }),
    facadeGlass: std("#3f5a6c", { roughness: 0.1, metalness: 0.6 }),
    upper: std("#e2ddd3", { roughness: 0.9, transparent: true }),
    upperGlass: std("#46637a", { roughness: 0.1, metalness: 0.6, transparent: true }),
    asphalt: std("#5f6365", { roughness: 0.95 }),
    concrete: std("#bdb8ad", { roughness: 0.95 }),
    trunk: std("#6b4f36"),
    leaf: std("#557a40"),
    leaf2: std("#7a9a4f"),
    neighbor: std("#dcd8cf"),
    neighborRoof: std("#7f8a93"),
    // Roof & ceiling fade together when the camera rises above the building.
    roof: std("#cfcac0", { roughness: 0.95, transparent: true }),
    ceiling: std("#e4e6e7", { roughness: 0.92, emissive: new THREE.Color("#c9ccd0"), emissiveIntensity: 0.28, transparent: true }),
    roofUnit: std("#a9adb1", { metalness: 0.4, roughness: 0.5, transparent: true }),
    ceilLight: new THREE.MeshStandardMaterial({
      color: "#ffffff",
      emissive: new THREE.Color("#eaf3ff"),
      emissiveIntensity: 2.2,
      transparent: true,
    }),
    ceilPipe: std("#b3262b", { roughness: 0.5, transparent: true }),
    ceilDuct: std("#c6cbcf", { metalness: 0.65, roughness: 0.35, transparent: true }),
  };
}

export type Mats = ReturnType<typeof createMaterials>;
export type MatKey = keyof Mats;

let cache: Mats | null = null;
export const mats = (): Mats => (cache ??= createMaterials());

export const FADE_KEYS: MatKey[] = ["roof", "ceiling", "roofUnit", "ceilLight", "ceilPipe", "ceilDuct"];
/** Perimeter walls (+ windows, door frames, wall fan) open up together with the roof → airy top view. */
export const WALL_FADE_KEYS: MatKey[] = ["wallExt", "wallTile", "glass", "trim", "shutter", "fan", "wall", "upper", "upperGlass"];
export const NO_SHADOW = new Set<MatKey>([...FADE_KEYS, "contact", "grass", "asphalt", "concrete", "yellow", "paint", "tvScreen", "led", "soil"]);
