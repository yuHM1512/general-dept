// Blender version → app assets: still images (gallery) + poster from the rendered PNG frames.
//   node scripts/blender-stills.mjs [framesDir]
import { execFileSync } from "node:child_process";
import { mkdirSync } from "node:fs";
import { join } from "node:path";

const FRAMES = process.argv[2] ?? "out/blender/frames";
const OUT = "../static/3d";
// frame (30 fps) → file; matches blender_stills in app/hdkp/routes.py
const STILLS = [
  [90, "blender/xn2-exterior.jpg"],
  [450, "blender/xn2-overview.jpg"],
  [900, "blender/xn2-entrance.jpg"],
  [1170, "blender/xn2-corridor.jpg"],
  [1440, "blender/xn2-hanger.jpg"],
  [1710, "blender/xn2-layout.jpg"],
  [1440, "xn2-blender-poster.jpg"],
];
mkdirSync(join(OUT, "blender"), { recursive: true });
for (const [f, name] of STILLS) {
  const src = join(FRAMES, `f_${String(f).padStart(4, "0")}.png`);
  execFileSync("npx", ["remotion", "ffmpeg", "-y", "-loglevel", "error", "-i", src, "-q:v", "3", join(OUT, name)], { stdio: "inherit", shell: true });
  console.log("still", name);
}
