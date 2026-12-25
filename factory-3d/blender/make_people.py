# Realistic garment workers for the Blender version, built with MPFB (MakeHuman for Blender;
# generated humans and the MakeHuman system assets are CC0).
#   F:/Tools/Blender/blender.exe -b --python blender/make_people.py -- out/blender/people.blend [--preview out.png]
# Creates one collection per variant (seated sewing operators, standing workers), posed with the
# MPFB "default" rig and baked to plain meshes; build_scene.py instances them at every worker
# position exported from the web scene. Shirt / trousers / cap colours come from the instancer
# (custom properties on each instance), so a handful of variants covers all 291 workers.
import math
import os
import sys

import bpy
from mathutils import Vector

from bl_ext.user_default.mpfb.services.humanservice import HumanService
from bl_ext.user_default.mpfb.services.locationservice import LocationService
from bl_ext.user_default.mpfb.services.targetservice import TargetService

ARGS = sys.argv[sys.argv.index("--") + 1:] if "--" in sys.argv else []
OUT = os.path.abspath(ARGS[0] if ARGS else "out/blender/people.blend")
PREVIEW = ARGS[ARGS.index("--preview") + 1] if "--preview" in ARGS else None
DATA = LocationService.get_user_data()


def asset(*parts):
    return os.path.join(DATA, *parts)


# ── variants: (name, kind, macro tweaks, hair, clothes) ──
VARIANTS = [
    # long trousers + T-shirt only (factory dress code); colours are re-tinted per worker anyway
    ("seated_a", "seated", dict(age=0.45, weight=0.45, height=0.45, muscle=0.45), "ponytail01", "female_casualsuit01"),
    ("seated_b", "seated", dict(age=0.55, weight=0.6, height=0.4, muscle=0.5), "short02", "female_casualsuit01"),
    ("seated_c", "seated", dict(age=0.4, weight=0.4, height=0.5, muscle=0.4), "braid01", "female_casualsuit01"),
    ("seated_d", "seated", dict(age=0.6, weight=0.55, height=0.42, muscle=0.5), "bob01", "female_casualsuit01"),
    ("standing_a", "standing", dict(age=0.5, weight=0.5, height=0.48, muscle=0.5), "ponytail01", "female_casualsuit01"),
    ("standing_b", "standing", dict(age=0.45, weight=0.45, height=0.45, muscle=0.45), "short02", "female_casualsuit01"),
    # animation key poses for the web simulation (flip-book): same bodies as seated_a / standing_a / standing_b
    ("anim_reach", "reach", dict(age=0.45, weight=0.45, height=0.45, muscle=0.45), "ponytail01", "female_casualsuit01"),
    ("anim_push_a", "push_a", dict(age=0.5, weight=0.5, height=0.48, muscle=0.5), "ponytail01", "female_casualsuit01"),
    ("anim_push_b", "push_b", dict(age=0.5, weight=0.5, height=0.48, muscle=0.5), "ponytail01", "female_casualsuit01"),
    ("anim_walk_a", "walk_a", dict(age=0.45, weight=0.45, height=0.45, muscle=0.45), "short02", "female_casualsuit01"),
    ("anim_walk_b", "walk_b", dict(age=0.45, weight=0.45, height=0.45, muscle=0.45), "short02", "female_casualsuit01"),
]


def make_human(macro_tweaks, hair, clothes):
    macro = TargetService.get_default_macro_info_dict()
    macro.update(gender=0.0, cupsize=0.5, firmness=0.5, proportions=0.6)
    macro["race"] = {"asian": 1.0, "caucasian": 0.0, "african": 0.0}
    macro.update(macro_tweaks)
    h = HumanService.create_human(macro_detail_dict=macro, feet_on_ground=True)
    rig = HumanService.add_builtin_rig(h, "default")
    HumanService.set_character_skin(asset("skins", "young_asian_female", "young_asian_female.mhmat"), h, skin_type="MAKESKIN")
    for kind, folder, name in (
        ("Eyes", "eyes", os.path.join("low-poly", "low-poly.mhclo")),
        ("Eyebrows", "eyebrows", os.path.join("eyebrow001", "eyebrow001.mhclo")),
        ("Eyelashes", "eyelashes", os.path.join("eyelashes01", "eyelashes01.mhclo")),
        ("Hair", "hair", os.path.join(hair, hair + ".mhclo")),
        ("Clothes", "clothes", os.path.join(clothes, clothes + ".mhclo")),
        ("Clothes", "clothes", os.path.join("shoes02", "shoes02.mhclo")),
    ):
        f = asset(folder, name)
        if not os.path.exists(f):
            print("missing asset", f)
            continue
        ob = HumanService.add_mhclo_asset(f, h, asset_type=kind, subdiv_levels=0)
        if kind == "Clothes" and "suit" in name and ob is not None:
            split_suit(ob, rig)
    return h, rig


def flat_mat(name):
    m = bpy.data.materials.get(name) or bpy.data.materials.new(name)
    return m


def split_suit(ob, rig):
    """Replace the suit's textured material (logo print) by two plain slots, shirt above the hips and
    trousers below (decided in rest pose); build_scene tints them from the instancer's colours."""
    bpy.context.view_layer.update()
    hip = (rig.matrix_world @ rig.data.bones["pelvis.L"].head_local).z + 0.02
    me = ob.data
    me.materials.clear()
    me.materials.append(flat_mat("person_shirt"))
    me.materials.append(flat_mat("person_pants"))
    mw = ob.matrix_world
    for poly in me.polygons:
        poly.material_index = 0 if (mw @ poly.center).z > hip else 1


def aim(rig, name, direction):
    """Point a pose bone (head→tail) along an armature-space direction, keeping its head in place."""
    pb = rig.pose.bones.get(name)
    if pb is None:
        return
    bpy.context.view_layer.update()
    m = pb.matrix.copy()
    cur = m.to_3x3().col[1].normalized()
    rot = cur.rotation_difference(Vector(direction).normalized())
    nm = (rot.to_matrix() @ m.to_3x3()).to_4x4()
    nm.translation = m.translation
    pb.matrix = nm
    bpy.context.view_layer.update()


def pose(rig, kind, fwd):
    """Seated sewing / standing-at-table pose. fwd = the character's forward axis (armature space)."""
    F, U = Vector(fwd), Vector((0, 0, 1))
    S = F.cross(U).normalized()  # character's right... sign checked per side below

    def side(lr):  # .L is the character's left
        return -S if lr == "L" else S

    if kind in ("push_a", "push_b", "walk_a", "walk_b"):
        # one stride key: leading leg forward, trailing leg back with a bent knee
        lead = "L" if kind.endswith("_a") else "R"
        for lr in "LR":
            out = side(lr)
            fw = lr == lead
            thigh = (F * 0.36 - U) if fw else (-F * 0.3 - U)
            shin = (F * 0.12 - U) if fw else (-F * 0.55 - U)
            aim(rig, f"upperleg01.{lr}", thigh + out * 0.04)
            aim(rig, f"upperleg02.{lr}", thigh + out * 0.04)
            aim(rig, f"lowerleg01.{lr}", shin)
            aim(rig, f"lowerleg02.{lr}", shin)
            aim(rig, f"foot.{lr}", F * 0.9 - U * 0.3 if fw else F * 0.6 - U * 0.75)
        pushing = kind.startswith("push")
        lean = 0.14 if pushing else 0.04
        for b in ("spine05", "spine04", "spine03", "spine02", "spine01"):
            aim(rig, b, U * math.cos(lean) + F * math.sin(lean))
        aim(rig, "head", U * math.cos(0.15) + F * math.sin(0.15))
        for lr in "LR":
            out = side(lr)
            if pushing:
                # both hands on the trolley handle at ~1 m, elbows bent
                aim(rig, f"upperarm01.{lr}", -U * 0.75 + F * 0.55 + out * 0.12)
                aim(rig, f"upperarm02.{lr}", -U * 0.75 + F * 0.55 + out * 0.12)
                aim(rig, f"lowerarm01.{lr}", F * 0.97 + U * 0.05 - out * 0.12)
                aim(rig, f"lowerarm02.{lr}", F * 0.97 + U * 0.05 - out * 0.12)
                aim(rig, f"wrist.{lr}", F * 0.95 - U * 0.2)
            else:
                # arms swing opposite to the legs
                sw = -0.3 if lr == lead else 0.3
                aim(rig, f"upperarm01.{lr}", -U + F * sw + out * 0.12)
                aim(rig, f"upperarm02.{lr}", -U + F * sw + out * 0.12)
                aim(rig, f"lowerarm01.{lr}", -U + F * (sw + 0.25) + out * 0.04)
                aim(rig, f"lowerarm02.{lr}", -U + F * (sw + 0.25) + out * 0.04)
                aim(rig, f"wrist.{lr}", -U + F * (sw + 0.25))
        return
    if kind == "reach":
        # seated operator raising the right hand to the station call button / the hanger above
        pose(rig, "seated", fwd)
        out = side("R")
        aim(rig, "upperarm01.R", U * 0.7 + F * 0.62 + out * 0.2)
        aim(rig, "upperarm02.R", U * 0.7 + F * 0.62 + out * 0.2)
        aim(rig, "lowerarm01.R", U * 0.62 + F * 0.75 - out * 0.05)
        aim(rig, "lowerarm02.R", U * 0.62 + F * 0.75 - out * 0.05)
        aim(rig, "wrist.R", U * 0.5 + F * 0.85)
        aim(rig, "head", U * math.cos(0.05) + F * math.sin(0.05))  # looks up at the hanger
        return
    if kind == "seated":
        lean = 0.32
        for lr in "LR":
            out = side(lr)
            aim(rig, f"upperleg01.{lr}", F * 0.97 - U * 0.05 + out * 0.14)
            aim(rig, f"upperleg02.{lr}", F * 0.97 - U * 0.05 + out * 0.14)
            aim(rig, f"lowerleg01.{lr}", -U * 0.96 + F * 0.22 + out * 0.03)
            aim(rig, f"lowerleg02.{lr}", -U * 0.96 + F * 0.22 + out * 0.03)
            aim(rig, f"foot.{lr}", F * 0.85 - U * 0.5)
        for b in ("spine05", "spine04", "spine03", "spine02", "spine01"):
            aim(rig, b, U * math.cos(lean) + F * math.sin(lean))
        for b in ("neck01", "neck02", "neck03"):
            aim(rig, b, U * math.cos(lean + 0.25) + F * math.sin(lean + 0.25))
        aim(rig, "head", U * math.cos(0.55) + F * math.sin(0.55))  # looking down at the needle
        for lr in "LR":
            out = side(lr)
            aim(rig, f"upperarm01.{lr}", -U * 0.7 + F * 0.62 + out * 0.2)
            aim(rig, f"upperarm02.{lr}", -U * 0.7 + F * 0.62 + out * 0.2)
            aim(rig, f"lowerarm01.{lr}", F * 0.9 - U * 0.22 - out * 0.32)
            aim(rig, f"lowerarm02.{lr}", F * 0.9 - U * 0.22 - out * 0.32)
            aim(rig, f"wrist.{lr}", F * 0.85 - U * 0.45 - out * 0.2)
    else:
        for b in ("spine05", "spine04", "spine03", "spine02", "spine01"):
            aim(rig, b, U * math.cos(0.08) + F * math.sin(0.08))
        aim(rig, "head", U * math.cos(0.35) + F * math.sin(0.35))
        for lr in "LR":
            out = side(lr)
            aim(rig, f"upperarm01.{lr}", -U * 0.93 + F * 0.22 + out * 0.16)
            aim(rig, f"upperarm02.{lr}", -U * 0.93 + F * 0.22 + out * 0.16)
            aim(rig, f"lowerarm01.{lr}", F * 0.85 - U * 0.4 - out * 0.2)
            aim(rig, f"lowerarm02.{lr}", F * 0.85 - U * 0.4 - out * 0.2)
            aim(rig, f"wrist.{lr}", F * 0.8 - U * 0.55 - out * 0.1)


def facing(rig):
    """Character forward axis in armature space (from the eyes relative to the head)."""
    eye = rig.data.bones["eye.L"].head_local
    head = rig.data.bones["head"].head_local
    d = Vector((0, eye.y - head.y, 0))
    return d.normalized() if d.length > 1e-6 else Vector((0, -1, 0))


def bake(h, rig, name):
    """Apply the pose to the body + equipped assets, join into one mesh, drop the rig."""
    parts = [h] + [c for c in rig.children if c.type == "MESH" and c != h] + [c for c in h.children if c.type == "MESH"]
    parts = list(dict.fromkeys(parts))
    dg = bpy.context.evaluated_depsgraph_get()
    meshes = []
    for p in parts:
        ev = p.evaluated_get(dg)
        me = bpy.data.meshes.new_from_object(ev, depsgraph=dg)
        me.transform(p.matrix_world)
        o = bpy.data.objects.new(p.name + "_baked", me)
        bpy.context.scene.collection.objects.link(o)
        meshes.append(o)
    bpy.ops.object.select_all(action="DESELECT")
    for o in meshes:
        o.select_set(True)
    bpy.context.view_layer.objects.active = meshes[0]
    bpy.ops.object.join()
    out = bpy.context.view_layer.objects.active
    out.name = name
    for o in parts + [rig]:
        bpy.data.objects.remove(o, do_unlink=True)
    for me in list(bpy.data.meshes):
        if me.users == 0:
            bpy.data.meshes.remove(me)
    return out


bpy.ops.wm.read_factory_settings(use_empty=True)
scene = bpy.context.scene
result = {}
for vi, (name, kind, tweaks, hair, clothes) in enumerate(VARIANTS):
    h, rig = make_human(tweaks, hair, clothes)
    fwd = facing(rig)
    pose(rig, kind, fwd)
    bpy.context.view_layer.update()
    hb = rig.pose.bones["head"]
    head_pos = rig.matrix_world @ hb.head
    head_up = (rig.matrix_world.to_3x3() @ hb.matrix.to_3x3().col[1]).normalized()
    body = bake(h, rig, name)
    # put the soles on z = 0, centre the pelvis on the origin, face −Y (= +X after the instance yaw)
    bb = [body.matrix_world @ Vector(c) for c in body.bound_box]
    zmin = min(v.z for v in bb)
    body.location.z -= zmin
    # head joint (base of skull) + skull axis, for the web version's bouffant cap
    body["head"] = (head_pos.x, head_pos.y, head_pos.z - zmin)
    body["head_up"] = tuple(head_up)
    bpy.ops.object.select_all(action="DESELECT")
    body.select_set(True)
    bpy.context.view_layer.objects.active = body
    bpy.ops.object.transform_apply(location=True, rotation=True, scale=True)
    coll = bpy.data.collections.new("person_" + name)
    scene.collection.children.link(coll)
    for c in body.users_collection:
        c.objects.unlink(body)
    coll.objects.link(body)
    dims = body.dimensions
    print(f"[people] {name}: {len(body.data.polygons)} faces, size {dims.x:.2f}×{dims.y:.2f}×{dims.z:.2f}, fwd {tuple(round(v, 2) for v in fwd)}")
    result[name] = body

bpy.ops.wm.save_as_mainfile(filepath=OUT)
print("[people] saved", OUT)

if PREVIEW:
    # quick look: all variants in a row, studio light
    for i, (name, body) in enumerate(result.items()):
        body.location.x = i * 0.9
    cam_d = bpy.data.cameras.new("c")
    cam = bpy.data.objects.new("c", cam_d)
    scene.collection.objects.link(cam)
    scene.camera = cam
    n = len(result)
    cam.location = ((n - 1) * 0.45 + 1.6, -4.2, 1.6)
    tgt = bpy.data.objects.new("t", None)
    tgt.location = ((n - 1) * 0.45, 0, 0.8)
    scene.collection.objects.link(tgt)
    c = cam.constraints.new("TRACK_TO")
    c.target = tgt
    cam_d.lens = 35
    sun = bpy.data.objects.new("s", bpy.data.lights.new("s", "SUN"))
    sun.data.energy = 3
    sun.rotation_euler = (0.9, 0.2, 0.5)
    scene.collection.objects.link(sun)
    w = bpy.data.worlds.new("w")
    w.color = (0.6, 0.6, 0.62)
    scene.world = w
    scene.render.engine = "CYCLES"
    prefs = bpy.context.preferences.addons["cycles"].preferences
    prefs.compute_device_type = "OPTIX"
    prefs.get_devices()
    for d in prefs.devices:
        d.use = d.type == "OPTIX"
    scene.cycles.device = "GPU"
    scene.cycles.samples = 32
    scene.render.resolution_x, scene.render.resolution_y = 1600, 800
    scene.render.filepath = os.path.abspath(PREVIEW)
    bpy.ops.render.render(write_still=True)
    print("[people] preview", PREVIEW)
