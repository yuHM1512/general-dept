// "Realism pass": ambient occlusion, bloom on light tubes, glossy tile floor, interior depth haze.
// Shared by the Remotion video and the web viewer (quality can be lowered on weak PCs).
import * as THREE from "three";
import { useEffect, useMemo } from "react";
import { useFrame, useThree } from "@react-three/fiber";
import {
  BloomEffect,
  BrightnessContrastEffect,
  HueSaturationEffect,
  EffectComposer,
  Effect,
  EffectPass,
  RenderPass,
  SMAAEffect,
  TiltShiftEffect,
  KernelSize,
  ToneMappingEffect,
  ToneMappingMode,
  VignetteEffect,
} from "postprocessing";
import { Reflector } from "three/examples/jsm/objects/Reflector.js";
import { BUILDING } from "./layout";
import { GTAOEffectPass } from "./gtao";

const OVERLAY_LAYER = 1; // keep in sync with Scene.tsx

export type FxQuality = "high" | "low";

/**
 * HueSaturationEffect boosts saturation without clamping at 0: near-black tinted pixels (hair,
 * dark trousers) go negative, and the final linear→sRGB pow() turns them into NaN = white blobs.
 */
const clampEffect = () =>
  new Effect("ClampNonNegative", `void mainImage(const in vec4 inputColor, const in vec2 uv, out vec4 outputColor) {
    outputColor = vec4(max(inputColor.rgb, vec3(0.0)), inputColor.a);
  }`);

/** Screen-space post-processing stack (driven manually so it also works with Remotion's frameloop="never"). */
export function PostFX({ quality = "high", vignette = true, ao = 1, tiltShift = false }: { quality?: FxQuality; vignette?: boolean; ao?: number; tiltShift?: boolean }) {
  const gl = useThree((s) => s.gl);
  const scene = useThree((s) => s.scene);
  const camera = useThree((s) => s.camera);
  const size = useThree((s) => s.size);
  const high = quality === "high";
  const tilt = useMemo(
    () => (tiltShift ? new TiltShiftEffect({ offset: 0.05, focusArea: 0.5, feather: 0.36, kernelSize: KernelSize.MEDIUM }) : null),
    [tiltShift],
  );
  const composer = useMemo(() => {
    const c = new EffectComposer(gl, { frameBufferType: THREE.HalfFloatType });
    c.addPass(new RenderPass(scene, camera));
    // GTAO (three.js) on top of the baked contact decals; off in low quality (office PCs).
    if (high && ao > 0) c.addPass(new GTAOEffectPass(scene, camera, ao));
    const effects = [
      new BloomEffect({ mipmapBlur: true, luminanceThreshold: 1.6, luminanceSmoothing: 0.3, intensity: 0.9, radius: 0.55 }),
      new ToneMappingEffect({ mode: ToneMappingMode.AGX }),
      new BrightnessContrastEffect({ brightness: -0.02, contrast: 0.12 }),
      new HueSaturationEffect({ saturation: 0.16 }),
      clampEffect(),
      ...(vignette ? [new VignetteEffect({ offset: 0.28, darkness: 0.42 })] : []),
    ];
    if (tilt) c.addPass(new EffectPass(camera, tilt));
    c.addPass(new EffectPass(camera, ...effects));
    c.addPass(new EffectPass(camera, new SMAAEffect()));
    return c;
    // eslint-disable-next-line react-hooks/exhaustive-deps
  }, [gl, scene, camera, high, vignette, ao, tilt]);
  useEffect(() => {
    const prev = gl.toneMapping;
    gl.toneMapping = THREE.NoToneMapping;
    return () => {
      gl.toneMapping = prev;
      composer.dispose();
    };
  }, [gl, composer]);
  useEffect(() => composer.setSize(size.width, size.height), [composer, size.width, size.height]);
  useFrame((_, dt) => {
    // miniature look only from high up (diorama overview); none at eye level
    if (tilt) tilt.blendMode.opacity.value = THREE.MathUtils.smoothstep(camera.position.y, 28, 60);
    const v = new THREE.Vector2();
    gl.getSize(v);
    if (v.x !== composer.inputBuffer.width / gl.getPixelRatio()) composer.setSize(v.x, v.y);
    composer.render(dt);
    // Labels: drawn last, straight to the screen — no tone mapping, bloom or fog on the text.
    const auto = gl.autoClear;
    const bg = scene.background;
    gl.autoClear = false;
    scene.background = null; // a texture backdrop would be redrawn over the frame
    camera.layers.set(OVERLAY_LAYER);
    gl.render(scene, camera);
    camera.layers.set(0);
    scene.background = bg;
    gl.autoClear = auto;
  }, 1);
  return null;
}

const MIRROR_SHADER = {
  name: "GlossyFloor",
  uniforms: {
    color: { value: null },
    tDiffuse: { value: null },
    textureMatrix: { value: null },
    opacity: { value: 0.2 },
  },
  vertexShader: /* glsl */ `
    uniform mat4 textureMatrix;
    varying vec4 vUv;
    #include <common>
    #include <logdepthbuf_pars_vertex>
    void main() {
      vUv = textureMatrix * vec4(position, 1.0);
      gl_Position = projectionMatrix * modelViewMatrix * vec4(position, 1.0);
      #include <logdepthbuf_vertex>
    }`,
  fragmentShader: /* glsl */ `
    uniform sampler2D tDiffuse;
    uniform float opacity;
    varying vec4 vUv;
    #include <logdepthbuf_pars_fragment>
    void main() {
      #include <logdepthbuf_fragment>
      vec3 c = texture2DProj(tDiffuse, vUv).rgb;
      // only bright things (light tubes, white walls, TV) read as reflections on tiles
      float l = dot(c, vec3(0.299, 0.587, 0.114));
      gl_FragColor = vec4(c, opacity * smoothstep(0.9, 2.2, l));
    }`,
};

/** Low-opacity planar mirror just above the tiles → glossy floor like the photos. */
export function GlossyFloor({ opacity = 0.32, resolution = 0.5 }: { opacity?: number; resolution?: number }) {
  const size = useThree((s) => s.size);
  const dpr = useThree((s) => s.viewport.dpr);
  const mirror = useMemo(() => {
    const geo = new THREE.PlaneGeometry(BUILDING.w, BUILDING.d);
    const r = new Reflector(geo, {
      textureWidth: Math.round(size.width * dpr * resolution),
      textureHeight: Math.round(size.height * dpr * resolution),
      shader: MIRROR_SHADER,
      multisample: 0,
    });
    const m = r.material as THREE.ShaderMaterial;
    m.transparent = true;
    m.depthWrite = false;
    m.uniforms.opacity.value = opacity;
    r.rotation.x = -Math.PI / 2;
    r.position.set(BUILDING.x, 0.012, BUILDING.z);
    r.renderOrder = 1;
    return r;
  }, [size.width, size.height, dpr, resolution, opacity]);
  useEffect(() => () => mirror.dispose(), [mirror]);
  return <primitive object={mirror} />;
}

/** Fog tightens when the camera is inside the hall (depth haze like the photos), relaxes outside. */
export function DepthHaze({ diorama = false, floorY = 0 }: { diorama?: boolean; floorY?: number }) {
  const camera = useThree((s) => s.camera);
  const scene = useThree((s) => s.scene);
  const inside = new THREE.Color("#e3e1dc");
  const outside = new THREE.Color("#cdd6de");
  useFrame(() => {
    const fog = scene.fog as THREE.Fog | null;
    if (!fog) return;
    const p = camera.position;
    const b = BUILDING;
    const inPlan = Math.abs(p.x - b.x) < b.w / 2 + 2 && Math.abs(p.z - b.z) < b.d / 2 + 2;
    const inHall = inPlan && p.y > floorY - 0.5;
    const k = inHall ? THREE.MathUtils.smoothstep(p.y - floorY, 4.5, 9) : 1; // 0 inside → 1 outside
    fog.near = THREE.MathUtils.lerp(22, diorama ? 320 : 110, k);
    fog.far = THREE.MathUtils.lerp(190, diorama ? 1400 : 480, k);
    fog.color.copy(inside).lerp(outside, k);
  });
  return null;
}
