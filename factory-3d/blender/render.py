# Render frames of out/blender/xn2.blend on the GPU (OptiX), resumable: frames whose PNG already
# exists are skipped, so the job can be stopped and restarted at any time.
#   F:/Tools/Blender/blender.exe -b out/blender/xn2.blend --python blender/render.py -- [start end step] [--out DIR] [--samples N]
# Note: GPU device selection lives in user preferences, not in the .blend — hence this script.
import os
import sys
import time

import bpy

args = sys.argv[sys.argv.index("--") + 1:] if "--" in sys.argv else []
opts = {}
pos = []
i = 0
while i < len(args):
    if args[i].startswith("--"):
        opts[args[i][2:]] = args[i + 1]
        i += 2
    else:
        pos.append(int(args[i]))
        i += 1

scene = bpy.context.scene
prefs = bpy.context.preferences.addons["cycles"].preferences
prefs.compute_device_type = "OPTIX"
prefs.get_devices()
for d in prefs.devices:
    d.use = d.type == "OPTIX"
scene.cycles.device = "GPU"
if "samples" in opts:
    scene.cycles.samples = int(opts["samples"])

start = pos[0] if len(pos) > 0 else scene.frame_start
end = pos[1] if len(pos) > 1 else scene.frame_end
step = pos[2] if len(pos) > 2 else 1
out_dir = os.path.abspath(bpy.path.abspath(opts.get("out", "//frames")))
os.makedirs(out_dir, exist_ok=True)

t0 = time.time()
done = 0
for f in range(start, end + 1, step):
    path = os.path.join(out_dir, f"f_{f:04d}.png")
    if os.path.exists(path):
        continue
    scene.frame_set(f)
    scene.render.filepath = path
    t = time.time()
    bpy.ops.render.render(write_still=True)
    done += 1
    print(f"[xn2] frame {f} {time.time() - t:.1f}s  (avg {(time.time() - t0) / done:.1f}s)", flush=True)
print(f"[xn2] rendered {done} frames in {time.time() - t0:.0f}s", flush=True)
