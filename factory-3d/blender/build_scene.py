# Build the Blender (Cycles) version of the XN2 scene from `npm run export:blender` output.
#   F:/Tools/Blender/blender.exe -b --factory-startup --python blender/build_scene.py -- out/blender
# Produces out/blender/xn2.blend: realistic materials (procedural tiles, paint, brushed metal, fabric,
# skin), sky + sun, emissive fluorescent tubes, camera flying the same drone path as the web video,
# roof/wall fade, animated hanger loops.
import json
import math
import os
import sys

import bpy
from mathutils import Vector

ARGS = sys.argv[sys.argv.index("--") + 1:] if "--" in sys.argv else []
DATA = os.path.abspath(ARGS[0] if ARGS else "out/blender")
SPEC = json.load(open(os.path.join(DATA, "scene.json"), encoding="utf-8"))


def B(x, y, z):
    """three.js (Y-up) → Blender (Z-up)."""
    return Vector((x, -z, y))


def srgb(h):
    h = h.lstrip("#")
    c = [int(h[i:i + 2], 16) / 255 for i in (0, 2, 4)]
    lin = [v / 12.92 if v <= 0.04045 else ((v + 0.055) / 1.055) ** 2.4 for v in c]
    return (*lin, 1.0)


# ───────────────────────── scene reset + import ─────────────────────────
bpy.ops.wm.read_factory_settings(use_empty=True)
bpy.context.preferences.edit.keyframe_new_interpolation_type = "LINEAR"
scene = bpy.context.scene
bpy.ops.import_scene.gltf(filepath=os.path.join(DATA, "scene.glb"))
imported = [o for o in bpy.context.scene.objects if o.type == "MESH"]

# every mesh gets an "inst" colour attribute (instance tint; white when the group has none)
for o in imported:
    me = o.data
    if me.color_attributes:
        ca = me.color_attributes[0]
        ca.name = "inst"
    else:
        ca = me.color_attributes.new("inst", "FLOAT_COLOR", "POINT")
        for d in ca.data:
            d.color = (1, 1, 1, 1)

# ───────────────────────── materials ─────────────────────────
FADE = {"roof", "ceiling", "roofUnit", "ceilLight", "ceilPipe", "ceilDuct",
        "wallExt", "wallTile", "glass", "trim", "shutter", "fan"}

# key: (hex colour, roughness, metallic, extra)
P = {
    "tint": ("#ffffff", 0.8, 0), "wall": ("#eef0ec", 0.85, 0, "paint"), "wallExt": ("#e7e3da", 0.9, 0, "paint"),
    "wallTile": ("#f1f2f0", 0.12, 0, "walltile"), "plinth": ("#8f969c", 0.9, 0, "concrete"),
    "trim": ("#9aa3ab", 0.45, 0.6), "column": ("#f6f6f3", 0.8, 0, "paint"), "core": ("#5d6268", 0.8, 0),
    "glass": ("#9fb6c4", 0.02, 0, "glass"), "shutter": ("#aab2ba", 0.4, 0.7, "brushed"),
    "alu": ("#c4c9ce", 0.28, 1.0, "brushed"), "steel": ("#9aa0a6", 0.35, 1.0, "brushed"),
    "tableTop": ("#f1ede4", 0.45, 0, "laminate"), "wood": ("#c9a678", 0.6, 0, "wood"),
    "machine": ("#ece9df", 0.32, 0, "enamel"), "machineDark": ("#3d434b", 0.4, 0.2), "stool": ("#e2e2dc", 0.6, 0),
    "shirt": ("#f7f7f3", 0.9, 0, "fabric"), "pants": ("#2b3340", 0.9, 0, "fabric"), "skin": ("#d9a982", 0.55, 0, "skin"),
    "hair": ("#1c1814", 0.6, 0, "hair"), "mask": ("#eef3f6", 0.95, 0, "fabric"),
    "led": ("#ffffff", 0.5, 0, ("emit", "#fff6e0", 25)),
    "capBlue": ("#2f6fd6", 0.95, 0, "fabric"), "capPink": ("#e36aa0", 0.95, 0, "fabric"), "capYellow": ("#e3d63c", 0.95, 0, "fabric"),
    "hanger": ("#ec8fbc", 0.4, 0, "plastic"), "cloth": ("#ffffff", 0.95, 0, "fabric"),
    "tvFrame": ("#1b1e23", 0.35, 0), "tvScreen": ("#0b2a52", 0.15, 0, ("emit", "#3a5f9a", 0.8)),
    "cabinet": ("#f4f4f7", 0.35, 0.1, "enamel"), "basket": ("#2552c9", 0.45, 0, "plastic"), "basketRed": ("#d9302c", 0.45, 0, "plastic"),
    "cardboard": ("#b48a5a", 0.85, 0, "cardboard"), "shelf": ("#f2f2f0", 0.4, 0.1, "enamel"), "pallet": ("#2148c0", 0.55, 0, "plastic"),
    "fireRed": ("#c0262d", 0.3, 0, "enamel"), "fan": ("#2c3237", 0.5, 0.4), "board": ("#ffffff", 0.5, 0),
    "boardRed": ("#d0312d", 0.5, 0), "desk": ("#d8c4a2", 0.5, 0, "wood"), "monitor": ("#22262b", 0.25, 0),
    "yellow": ("#e8b923", 0.4, 0), "grass": ("#6f8f4c", 1.0, 0, "grass"), "asphalt": ("#4f5355", 0.9, 0, "concrete"),
    "concrete": ("#bdb8ad", 0.9, 0, "concrete"), "trunk": ("#6b4f36", 0.9, 0), "leaf": ("#4f7339", 0.7, 0, "leaf"),
    "leaf2": ("#6f9046", 0.7, 0, "leaf"), "neighbor": ("#dcd8cf", 0.9, 0, "paint"), "neighborRoof": ("#7f8a93", 0.5, 0.6, "brushed"),
    "roof": ("#c9c4ba", 0.6, 0.5, "brushed"), "ceiling": ("#e4e6e7", 0.9, 0, "paint"), "roofUnit": ("#a9adb1", 0.45, 0.6),
    "ceilLight": ("#ffffff", 0.3, 0, ("emit", "#f2f6ff", 18)), "ceilPipe": ("#b3262b", 0.4, 0, "enamel"),
    "ceilDuct": ("#c6cbcf", 0.3, 0.9, "brushed"),
}


def node(nt, kind, x=0, y=0, **props):
    n = nt.nodes.new(kind)
    n.location = (x, y)
    for k, v in props.items():
        setattr(n, k, v)
    return n


def mix_rgb(nt, a, b, fac=1.0, blend="MULTIPLY", x=-300, y=120):
    """Colour mix; a/b are output sockets or RGBA tuples. Returns the colour output socket."""
    n = node(nt, "ShaderNodeMix", x, y, data_type="RGBA", blend_type=blend)
    n.inputs["Factor"].default_value = fac
    ia, ib = [i for i in n.inputs if i.type == "RGBA"][:2]
    for sock, val in ((ia, a), (ib, b)):
        if isinstance(val, tuple):
            sock.default_value = val
        else:
            nt.links.new(val, sock)
    return [o for o in n.outputs if o.type == "RGBA"][0]


def noise(nt, scale, detail=6.0, x=-900, y=0):
    tc = node(nt, "ShaderNodeTexCoord", x - 400, y)
    nz = node(nt, "ShaderNodeTexNoise", x - 200, y)
    nz.inputs["Scale"].default_value = scale
    nz.inputs["Detail"].default_value = detail
    nt.links.new(tc.outputs["Object"], nz.inputs["Vector"])
    return nz


def make_material(key):
    spec = P.get(key, ("#cccccc", 0.7, 0))
    hexc, rough, metal = spec[0], spec[1], spec[2]
    extra = spec[3] if len(spec) > 3 else None
    m = bpy.data.materials.get(key) or bpy.data.materials.new(key)
    m.use_nodes = True
    nt = m.node_tree
    nt.nodes.clear()
    out = node(nt, "ShaderNodeOutputMaterial", 400, 0)
    bsdf = node(nt, "ShaderNodeBsdfPrincipled", 0, 0)
    nt.links.new(bsdf.outputs["BSDF"], out.inputs["Surface"])
    bsdf.inputs["Roughness"].default_value = rough
    bsdf.inputs["Metallic"].default_value = metal

    # base colour × per-instance tint
    attr = node(nt, "ShaderNodeAttribute", -600, 300, attribute_name="inst")
    base = mix_rgb(nt, srgb(hexc), attr.outputs["Color"], 1.0, x=-300, y=300)

    bump_h = None  # height signal for a Bump node
    bump_strength = 0.0
    if extra == "paint":
        nz = noise(nt, 40, 4)
        bump_h, bump_strength = nz.outputs["Fac"], 0.04
    elif extra == "concrete":
        nz = noise(nt, 6, 10)
        base = mix_rgb(nt, base, nz.outputs["Color"], 0.35)
        bump_h, bump_strength = nz.outputs["Fac"], 0.15
    elif extra == "brushed":
        tc = node(nt, "ShaderNodeTexCoord", -1300, -300)
        mp = node(nt, "ShaderNodeMapping", -1100, -300)
        mp.inputs["Scale"].default_value = (1.0, 1.0, 400.0)
        nz = node(nt, "ShaderNodeTexNoise", -900, -300)
        nz.inputs["Scale"].default_value = 3
        nt.links.new(tc.outputs["Object"], mp.inputs["Vector"])
        nt.links.new(mp.outputs["Vector"], nz.inputs["Vector"])
        mr = node(nt, "ShaderNodeMapRange", -600, -300)
        mr.inputs["To Min"].default_value = rough * 0.7
        mr.inputs["To Max"].default_value = rough * 1.3
        nt.links.new(nz.outputs["Fac"], mr.inputs["Value"])
        nt.links.new(mr.outputs["Result"], bsdf.inputs["Roughness"])
    elif extra == "laminate" or extra == "enamel":
        bsdf.inputs["Coat Weight"].default_value = 0.6 if extra == "enamel" else 0.3
        bsdf.inputs["Coat Roughness"].default_value = 0.08
        nz = noise(nt, 120, 3)
        bump_h, bump_strength = nz.outputs["Fac"], 0.01
    elif extra == "fabric":
        bsdf.inputs["Sheen Weight"].default_value = 0.6
        bsdf.inputs["Sheen Roughness"].default_value = 0.4
        nz = noise(nt, 600, 2)
        bump_h, bump_strength = nz.outputs["Fac"], 0.08
    elif extra == "skin":
        bsdf.inputs["Subsurface Weight"].default_value = 0.25
        bsdf.inputs["Subsurface Radius"].default_value = (0.012, 0.005, 0.003)
    elif extra == "hair":
        bsdf.inputs["Coat Weight"].default_value = 0.3
        nz = noise(nt, 300, 2)
        bump_h, bump_strength = nz.outputs["Fac"], 0.2
    elif extra == "plastic":
        bsdf.inputs["Coat Weight"].default_value = 0.2
    elif extra == "cardboard":
        nz = noise(nt, 30, 8)
        bump_h, bump_strength = nz.outputs["Fac"], 0.06
    elif extra == "wood":
        wave = node(nt, "ShaderNodeTexWave", -900, 100)
        wave.inputs["Scale"].default_value = 3
        wave.inputs["Distortion"].default_value = 6
        base = mix_rgb(nt, base, wave.outputs["Color"], 0.25)
    elif extra == "grass" or extra == "leaf":
        nz = noise(nt, 25 if extra == "grass" else 8, 8)
        base = mix_rgb(nt, base, nz.outputs["Color"], 0.5)
        bump_h, bump_strength = nz.outputs["Fac"], 0.3
    elif extra == "glass":
        # thin window pane: tinted see-through (refraction would only cost samples)
        bsdf.inputs["Alpha"].default_value = 0.22
    elif extra == "walltile":
        tile_shader(nt, bsdf, base, size=0.3, mortar=0.004, grout="#cfd3d3", rough=(0.08, 0.6))
        base = None
    elif isinstance(extra, tuple) and extra[0] == "emit":
        bsdf.inputs["Emission Color"].default_value = srgb(extra[1])
        bsdf.inputs["Emission Strength"].default_value = extra[2]

    if base is not None:
        nt.links.new(base, bsdf.inputs["Base Color"])
    if bump_h is not None:
        bump = node(nt, "ShaderNodeBump", -300, -500)
        bump.inputs["Strength"].default_value = bump_strength
        bump.inputs["Distance"].default_value = 0.002
        nt.links.new(bump_h, bump.inputs["Height"])
        nt.links.new(bump.outputs["Normal"], bsdf.inputs["Normal"])
    if key in FADE:
        # roof/walls fade with the drone height: scene["roof"] keyed per frame
        roof = node(nt, "ShaderNodeAttribute", -600, -700, attribute_type="VIEW_LAYER", attribute_name="roof")
        a = node(nt, "ShaderNodeMath", -300, -700, operation="MULTIPLY")
        a.inputs[1].default_value = bsdf.inputs["Alpha"].default_value
        nt.links.new(roof.outputs["Fac"], a.inputs[0])
        nt.links.new(a.outputs["Value"], bsdf.inputs["Alpha"])
    return m


def tile_shader(nt, bsdf, base_tint, size, mortar, grout, rough, wear=0.0):
    """Square ceramic tiles (world-space), glossy glaze + rough grout + slight per-tile shade."""
    tc = node(nt, "ShaderNodeTexCoord", -1500, 0)
    brick = node(nt, "ShaderNodeTexBrick", -1100, 0, offset=0.0, squash=1.0)
    brick.inputs["Scale"].default_value = 1.0 / size
    brick.inputs["Mortar Size"].default_value = mortar / size
    brick.inputs["Brick Width"].default_value = 1.0
    brick.inputs["Row Height"].default_value = 1.0
    brick.inputs["Bias"].default_value = 0.0
    brick.inputs["Color1"].default_value = (1, 1, 1, 1)
    brick.inputs["Color2"].default_value = (0.86, 0.86, 0.86, 1)
    brick.inputs["Mortar"].default_value = srgb(grout)
    nt.links.new(tc.outputs["Object"], brick.inputs["Vector"])
    out_col = mix_rgb(nt, base_tint, brick.outputs["Color"], 1.0, x=-700, y=200)
    if wear > 0:
        nz = noise(nt, 0.8, 6, x=-700, y=450)
        out_col = mix_rgb(nt, out_col, nz.outputs["Color"], wear, x=-450, y=250)
    nt.links.new(out_col, bsdf.inputs["Base Color"])
    mr = node(nt, "ShaderNodeMapRange", -700, -200)
    mr.inputs["To Min"].default_value = rough[1]
    mr.inputs["To Max"].default_value = rough[0]
    inv = node(nt, "ShaderNodeMath", -900, -200, operation="SUBTRACT")
    inv.inputs[0].default_value = 1.0
    nt.links.new(brick.outputs["Fac"], inv.inputs[1])
    nt.links.new(inv.outputs["Value"], mr.inputs["Value"])
    nt.links.new(mr.outputs["Result"], bsdf.inputs["Roughness"])
    bump = node(nt, "ShaderNodeBump", -400, -400)
    bump.inputs["Strength"].default_value = 0.4
    bump.inputs["Distance"].default_value = 0.002
    nt.links.new(inv.outputs["Value"], bump.inputs["Height"])
    nt.links.new(bump.outputs["Normal"], bsdf.inputs["Normal"])


for o in imported:
    for slot in o.material_slots:
        if slot.material:
            slot.material = make_material(slot.material.name.split(".")[0])

# ───────────────────────── floors ─────────────────────────
def floor_material(name, tile, base, grout, wear):
    m = bpy.data.materials.new(name)
    m.use_nodes = True
    nt = m.node_tree
    nt.nodes.clear()
    out = node(nt, "ShaderNodeOutputMaterial", 400, 0)
    bsdf = node(nt, "ShaderNodeBsdfPrincipled", 0, 0)
    nt.links.new(bsdf.outputs["BSDF"], out.inputs["Surface"])
    rgb = node(nt, "ShaderNodeRGB", -1100, 400)
    rgb.outputs[0].default_value = srgb(base)
    tile_shader(nt, bsdf, rgb.outputs[0], size=tile, mortar=0.003, grout=grout, rough=(0.24, 0.75), wear=wear)
    return m


def plane(name, r, y, mat):
    bpy.ops.mesh.primitive_plane_add(size=1, location=B(r["x"], y, r["z"]))
    o = bpy.context.object
    o.name = name
    o.scale = (r["w"], r["d"], 1)
    bpy.ops.object.transform_apply(location=False, rotation=False, scale=True)
    o.data.materials.append(mat)
    return o


fl = SPEC["floors"]
plane("floor_hall", fl["building"], 0.002, floor_material("floorTile", 0.6, "#bba390", "#9c8877", 0.25))
plane("floor_annex", fl["annex"], 0.002, floor_material("floorAnnex", 0.4, "#d9d3c6", "#b9b2a6", 0.1))
aisle = floor_material("floorAisle", 0.6, "#c3ae9c", "#a28f7f", 0.35)
for i, r in enumerate(fl["aisles"]):
    plane(f"floor_aisle_{i}", r, 0.006, aisle)

# ───────────────────────── hanger loops (curve-deformed, animated) ─────────────────────────
hanger_src = bpy.data.objects["__hanger"]
garment_src = bpy.data.objects["__garment"]
for o in (hanger_src, garment_src):
    # local three frame → loop frame: along rail = +X (three z), across = +Y (three x), up = +Z (three y)
    o.rotation_mode = "XYZ"
for li, L in enumerate(SPEC["loops"]):
    G = 0.35  # RAIL_GAP
    pts = [(L["cx"] + G, L["zs"]), (L["cx"] + G, L["ze"]), (L["cx"] - G, L["ze"]), (L["cx"] - G, L["zs"])]
    cd = bpy.data.curves.new(f"rail_{li}", "CURVE")
    cd.dimensions = "3D"
    sp = cd.splines.new("POLY")
    sp.points.add(len(pts) - 1)
    for p, (x, z) in zip(sp.points, pts):
        v = B(x, L["y"], z)
        p.co = (v.x, v.y, v.z, 1)
    sp.use_cyclic_u = True
    cd.use_stretch = False
    cd.use_deform_bounds = False
    curve = bpy.data.objects.new(f"rail_{li}", cd)
    scene.collection.objects.link(curve)

    # N hangers laid along +X, each built from the source meshes in the loop frame
    import bmesh
    bm = bmesh.new()
    step = L["per"] / L["n"]
    for i in range(L["n"]):
        for src, need in ((hanger_src, True), (garment_src, L["cloth"][i])):
            if not need:
                continue
            tmp = bmesh.new()
            tmp.from_mesh(src.data)
            for v in tmp.verts:
                # source verts are in glTF→Blender space: (x3, -z3, y3); loop frame wants
                # along = -(-z3) … we map three (x, y, z) → (along=z, across=x, up=y)
                x3, y3, z3 = v.co.x, v.co.z, -v.co.y
                v.co = Vector((z3 + i * step, x3, y3))
            tmp_me = bpy.data.meshes.new("tmp")
            tmp.to_mesh(tmp_me)
            tmp.free()
            bm.from_mesh(tmp_me)
            bpy.data.meshes.remove(tmp_me)
    me = bpy.data.meshes.new(f"hangers_{li}")
    bm.to_mesh(me)
    bm.free()
    ca = me.color_attributes.get("inst") or me.color_attributes.new("inst", "FLOAT_COLOR", "POINT")
    col = srgb(L["color"])
    for d in ca.data:
        d.color = col
    me.materials.append(bpy.data.materials["cloth"])
    me.materials.append(bpy.data.materials["hanger"])
    obj = bpy.data.objects.new(f"hangers_{li}", me)
    scene.collection.objects.link(obj)
    obj.parent = curve
    obj.matrix_parent_inverse = curve.matrix_world.inverted()
    # material per face: garment faces vs hanger faces (by vertex count of the source parts)
    nh, ng = len(hanger_src.data.polygons), len(garment_src.data.polygons)
    k = 0
    for i in range(L["n"]):
        for cnt, mi in ((nh, 1), (ng if L["cloth"][i] else 0, 0)):
            for _ in range(cnt):
                me.polygons[k].material_index = mi
                k += 1
    mod = obj.modifiers.new("rail", "CURVE")
    mod.object = curve
    mod.deform_axis = "POS_X"
    # rail motion: shift along the loop, s = t·speed (wraps on the cyclic curve)
    fps = SPEC["fps"]
    obj.location = (0, 0, 0)
    obj.keyframe_insert("location", index=0, frame=0)
    obj.location = (L["speed"] * SPEC["frames"] / fps, 0, 0)
    obj.keyframe_insert("location", index=0, frame=SPEC["frames"])
for o in (hanger_src, garment_src):
    bpy.data.objects.remove(o)

# ───────────────────────── workers (MPFB humans, blender/make_people.py) ─────────────────────────
PEOPLE_BLEND = os.path.join(DATA, "people.blend")
if SPEC.get("people") and os.path.exists(PEOPLE_BLEND):
    with bpy.data.libraries.load(PEOPLE_BLEND, link=False) as (src, dst):
        dst.collections = [c for c in src.collections if c.startswith("person_") and not c.startswith("person_anim")]
    variants = {"seated": [], "standing": []}
    hidden = bpy.data.collections.new("_person_sources")
    scene.collection.children.link(hidden)
    hidden.hide_render = hidden.hide_viewport = True
    for c in dst.collections:
        hidden.children.link(c)
        variants["seated" if "seated" in c.name else "standing"].append(c)
    # clothes: plain fabric tinted per worker (instancer custom props "shirt" / "pants")
    for slot in ("shirt", "pants"):
        m = bpy.data.materials.get("person_" + slot)
        if m is None:
            continue
        m.use_nodes = True
        nt = m.node_tree
        nt.nodes.clear()
        outn = node(nt, "ShaderNodeOutputMaterial", 400, 0)
        bsdf = node(nt, "ShaderNodeBsdfPrincipled", 100, 0)
        attr = node(nt, "ShaderNodeAttribute", -300, 100, attribute_type="INSTANCER", attribute_name=slot)
        nt.links.new(attr.outputs["Color"], bsdf.inputs["Base Color"])
        bsdf.inputs["Roughness"].default_value = 0.85
        bsdf.inputs["Sheen Weight"].default_value = 0.5
        nz = noise(nt, 900, 2)
        bump = node(nt, "ShaderNodeBump", -100, -200)
        bump.inputs["Strength"].default_value = 0.06
        nt.links.new(nz.outputs["Fac"], bump.inputs["Height"])
        nt.links.new(bump.outputs["Normal"], bsdf.inputs["Normal"])
        nt.links.new(bsdf.outputs["BSDF"], outn.inputs["Surface"])
    pcoll = bpy.data.collections.new("workers")
    scene.collection.children.link(pcoll)
    for i, pp in enumerate(SPEC["people"]):
        pool = variants[pp["kind"]] or variants["seated"]
        if not pool:
            break
        e = bpy.data.objects.new(f"worker_{i:03d}", None)
        e.instance_type = "COLLECTION"
        e.instance_collection = pool[(i * 7 + int(abs(pp["x"]) * 3)) % len(pool)]
        e.location = B(pp["x"], 0, pp["z"])
        # model faces −Y; three.js forward (cos yaw, 0, −sin yaw) → Blender (cos yaw, sin yaw, 0)
        e.rotation_euler = (0, 0, pp["yaw"] + math.pi / 2)
        e.scale = (pp["sc"],) * 3
        e["shirt"] = srgb(pp["shirt"])[:3]
        e["pants"] = srgb(pp["pants"])[:3]
        pcoll.objects.link(e)
    print(f"[build] {len(SPEC['people'])} workers placed")

# ───────────────────────── world, sun ─────────────────────────
world = bpy.data.worlds.new("sky")
scene.world = world
world.use_nodes = True
wn = world.node_tree
wn.nodes.clear()
wout = node(wn, "ShaderNodeOutputWorld", 300, 0)
bg = node(wn, "ShaderNodeBackground", 100, 0)
sky = node(wn, "ShaderNodeTexSky", -200, 0)
for t in ("MULTIPLE_SCATTERING", "NISHITA", "SINGLE_SCATTERING", "HOSEK_WILKIE"):
    try:
        sky.sky_type = t
        break
    except TypeError:
        continue
sd = Vector((SPEC["sun"][0], -SPEC["sun"][2], SPEC["sun"][1])).normalized()
try:
    sky.sun_elevation = math.asin(sd.z)
    sky.sun_rotation = math.atan2(sd.x, -sd.y) if False else math.atan2(sd.y, sd.x) - math.pi / 2
    sky.sun_disc = False
except AttributeError:
    pass
bg.inputs["Strength"].default_value = 0.35
wn.links.new(sky.outputs["Color"], bg.inputs["Color"])
wn.links.new(bg.outputs["Background"], wout.inputs["Surface"])

sun_d = bpy.data.lights.new("sun", "SUN")
sun_d.energy = 3.5
sun_d.angle = math.radians(0.8)
sun_d.color = (1.0, 0.92, 0.82)
sun = bpy.data.objects.new("sun", sun_d)
scene.collection.objects.link(sun)
sun.rotation_euler = sd.to_track_quat("Z", "Y").to_euler()

# ───────────────────────── camera path + roof fade ─────────────────────────
cam_d = bpy.data.cameras.new("drone")
cam_d.sensor_fit = "VERTICAL"
cam_d.angle_y = math.radians(SPEC["fov"])
cam_d.clip_start = 0.1
cam_d.clip_end = 2000
cam = bpy.data.objects.new("drone", cam_d)
scene.collection.objects.link(cam)
target = bpy.data.objects.new("drone_target", None)
scene.collection.objects.link(target)
tr = cam.constraints.new("TRACK_TO")
tr.target = target
tr.track_axis = "TRACK_NEGATIVE_Z"
tr.up_axis = "UP_Y"
scene.camera = cam
scene["roof"] = 1.0
fade_objs = [o for o in bpy.data.objects if o.type == "MESH" and "__" in o.name and o.name.split("__")[-1].split(".")[0] in FADE]
prev_hidden = None
for f, (c, r) in enumerate(zip(SPEC["camera"], SPEC["roof"])):
    hidden = r < 0.02  # like the web viewer: fully faded roof/walls are not drawn at all
    if hidden != prev_hidden:
        for o in fade_objs:
            o.hide_render = hidden
            o.keyframe_insert("hide_render", frame=f)
        prev_hidden = hidden
    cam.location = B(*c[:3])
    target.location = B(*c[3:])
    cam.keyframe_insert("location", frame=f)
    target.keyframe_insert("location", frame=f)
    scene["roof"] = r
    scene.keyframe_insert('["roof"]', frame=f)

# ───────────────────────── render settings ─────────────────────────
scene.render.engine = "CYCLES"
scene.cycles.device = "GPU"
prefs = bpy.context.preferences.addons["cycles"].preferences
prefs.compute_device_type = "OPTIX"
prefs.get_devices()
for d in prefs.devices:
    d.use = d.type == "OPTIX"
scene.cycles.samples = 32
scene.cycles.use_adaptive_sampling = True
scene.cycles.adaptive_threshold = 0.05
scene.cycles.use_denoising = True
scene.cycles.denoiser = "OPTIX"
scene.cycles.denoising_input_passes = "RGB_ALBEDO_NORMAL"
scene.cycles.max_bounces = 4
scene.cycles.diffuse_bounces = 3
scene.cycles.glossy_bounces = 2
scene.cycles.transmission_bounces = 2
scene.cycles.transparent_max_bounces = 32
scene.cycles.caustics_reflective = False
scene.cycles.caustics_refractive = False
scene.cycles.blur_glossy = 1.0
scene.cycles.sample_clamp_indirect = 8.0
scene.cycles.use_light_tree = True
scene.render.resolution_x = 1920
scene.render.resolution_y = 1080
scene.render.fps = SPEC["fps"]
scene.frame_start = 0
scene.frame_end = SPEC["frames"] - 1
scene.view_settings.view_transform = "AgX"
scene.view_settings.look = "AgX - Medium High Contrast" if "AgX - Medium High Contrast" in [
    i.identifier for i in scene.view_settings.bl_rna.properties["look"].enum_items] else "None"
scene.render.image_settings.file_format = "PNG"
scene.render.filepath = os.path.join(DATA, "frames", "f_")
scene.render.use_persistent_data = True

out = os.path.join(DATA, "xn2.blend")
bpy.ops.wm.save_as_mainfile(filepath=out)
print("saved", out, "objects:", len(scene.objects))
