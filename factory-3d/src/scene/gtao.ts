// Ground-truth ambient occlusion (three.js GTAOPass, examples/jsm) inside the pmndrs
// `postprocessing` EffectComposer: contact darkening under tables, between machines, around
// workers and in room corners — the biggest "not a CG model" cue after lighting.
import * as THREE from "three";
import { Pass } from "postprocessing";
import { GTAOPass } from "three/examples/jsm/postprocessing/GTAOPass.js";

const OVERLAY_LAYER = 1; // keep in sync with Scene.tsx

export class GTAOEffectPass extends Pass {
  readonly gtao: GTAOPass;
  private hidden: THREE.Object3D[] = [];

  constructor(
    private aoScene: THREE.Scene,
    camera: THREE.Camera,
    /** AO buffer resolution relative to the screen (0.5 = half res, much cheaper). */
    private resolution = 1,
  ) {
    super("GTAOEffectPass");
    this.needsSwap = true;
    this.gtao = new GTAOPass(aoScene, camera, 1, 1);
    this.gtao.output = GTAOPass.OUTPUT.Default;
    this.gtao.blendIntensity = 1;
    // world units = metres: half-metre horizon search, thin-object tolerance for table legs/people
    this.gtao.updateGtaoMaterial({ radius: 0.6, distanceExponent: 1.4, thickness: 0.6, distanceFallOff: 1, scale: 1.8, samples: 16 });
    this.gtao.updatePdMaterial({ lumaPhi: 10, depthPhi: 2, normalPhi: 3, radius: 10, rings: 3, samples: 24 });
  }

  /**
   * The G-buffer is drawn with an override material, so faded roof/walls (opacity → 0), the floor
   * mirror and label sprites would wrongly occlude: hide them for that pass only.
   */
  private hideNonOccluders() {
    this.hidden.length = 0;
    this.aoScene.traverse((o) => {
      if (!o.visible) return;
      const m = (o as THREE.Mesh).material as THREE.Material | undefined;
      const skip =
        (o as THREE.Sprite).isSprite ||
        (o as unknown as { isReflector?: boolean }).isReflector ||
        (o.layers.mask & (1 << OVERLAY_LAYER)) !== 0 && !(o.layers.mask & 1) ||
        (m && !Array.isArray(m) && m.transparent && m.opacity < 0.6);
      if (skip) {
        o.visible = false;
        this.hidden.push(o);
      }
    });
  }

  override render(renderer: THREE.WebGLRenderer, inputBuffer: THREE.WebGLRenderTarget | null, outputBuffer: THREE.WebGLRenderTarget | null) {
    // GTAOPass draws its normal/depth G-buffer from the scene, then only full-screen quads
    this.hideNonOccluders();
    this.gtao.renderToScreen = this.renderToScreen;
    this.gtao.render(renderer, outputBuffer as THREE.WebGLRenderTarget, inputBuffer as THREE.WebGLRenderTarget, 0, false);
    for (const o of this.hidden) o.visible = true;
    this.hidden.length = 0;
  }

  override setSize(width: number, height: number) {
    this.gtao.setSize(Math.max(1, Math.round(width * this.resolution)), Math.max(1, Math.round(height * this.resolution)));
  }

  override dispose() {
    this.gtao.dispose();
    super.dispose();
  }
}
