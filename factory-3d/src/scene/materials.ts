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

export function tileTexture(base: string, grout: string, tiles = 4) {
  const t = canvasTexture(512, 512, (g) => {
    g.fillStyle = base;
    g.fillRect(0, 0, 512, 512);
    // subtle per-tile shade variation, deterministic
    const step = 512 / tiles;
    for (let i = 0; i < tiles; i++)
      for (let j = 0; j < tiles; j++) {
        const v = ((i * 7 + j * 13) % 5) / 5;
        g.fillStyle = `rgba(255,255,255,${0.02 + v * 0.05})`;
        g.fillRect(i * step, j * step, step, step);
      }
    g.strokeStyle = grout;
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
  t.wrapS = t.wrapT = THREE.RepeatWrapping;
  return t;
}

function createMaterials() {
  const dash = dashboardTexture();
  return {
    tint: std("#ffffff"),
    wall: std("#eef0ec", { roughness: 0.92 }),
    wallExt: std("#e7e3da", { roughness: 0.95 }),
    plinth: std("#8f969c"),
    trim: std("#9aa3ab", { metalness: 0.3, roughness: 0.5 }),
    column: std("#f6f6f3"),
    core: std("#5d6268"),
    glass: std("#4f6f84", { roughness: 0.12, metalness: 0.55 }),
    shutter: std("#aab2ba", { metalness: 0.5, roughness: 0.45 }),
    alu: std("#cfd4d9", { roughness: 0.32, metalness: 0.75 }),
    steel: std("#8d949b", { roughness: 0.45, metalness: 0.6 }),
    tableTop: std("#f1ede4", { roughness: 0.6 }),
    wood: std("#c9a678"),
    machine: std("#ece9df", { roughness: 0.5 }),
    machineDark: std("#4a5058", { roughness: 0.5 }),
    stool: std("#e2e2dc"),
    shirt: std("#f7f7f3"),
    pants: std("#2b3340"),
    skin: std("#d9a982", { roughness: 0.7 }),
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
    fan: std("#2c3237", { metalness: 0.4, roughness: 0.5 }),
    board: std("#ffffff"),
    boardRed: std("#d0312d"),
    desk: std("#d8c4a2"),
    monitor: std("#22262b", { roughness: 0.3 }),
    yellow: std("#e8b923", { roughness: 0.45 }),
    grass: std("#7d9a5a", { roughness: 1 }),
    asphalt: std("#5f6365", { roughness: 0.95 }),
    concrete: std("#bdb8ad", { roughness: 0.95 }),
    trunk: std("#6b4f36"),
    leaf: std("#557a40"),
    leaf2: std("#7a9a4f"),
    neighbor: std("#dcd8cf"),
    neighborRoof: std("#7f8a93"),
    // Roof & ceiling fade together when the camera rises above the building.
    roof: std("#cfcac0", { roughness: 0.95, transparent: true }),
    ceiling: std("#e9ebec", { roughness: 0.9, emissive: new THREE.Color("#c9ccd0"), emissiveIntensity: 0.55, transparent: true }),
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
export const NO_SHADOW = new Set<MatKey>([...FADE_KEYS, "grass", "asphalt", "concrete", "yellow", "tvScreen", "led"]);
