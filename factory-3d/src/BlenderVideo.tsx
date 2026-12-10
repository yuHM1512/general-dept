// Blender (Cycles) version of the flythrough: the rendered PNG frames (out/blender/frames, served
// as the public dir) with the same zone labels and captions as the web video on top.
// npx remotion render XN2Blender out/xn2-blender.mp4 --public-dir=out/blender
import { AbsoluteFill, Img, staticFile, useCurrentFrame, useVideoConfig } from "remotion";
import { ThreeCanvas } from "@remotion/three";
import { CameraRig, Overlays } from "./scene/Scene";
import { overlayOpacity } from "./scene/timeline";
import { Captions } from "./overlays/Captions";

export const BLENDER_FPS = 30;

function Labels() {
  const frame = useCurrentFrame();
  const t = frame / BLENDER_FPS;
  const op = overlayOpacity(t);
  return (
    <>
      <CameraRig t={t} />
      {/* labels only: floor tints would need the scene depth to be occluded correctly */}
      <Overlays opacity={op} onTop={false} tints={false} />
    </>
  );
}

export function BlenderVideo() {
  const frame = useCurrentFrame();
  const { width, height } = useVideoConfig();
  return (
    <AbsoluteFill style={{ backgroundColor: "#000" }}>
      <Img src={staticFile(`frames/f_${String(frame).padStart(4, "0")}.png`)} style={{ width, height }} />
      <AbsoluteFill>
        <ThreeCanvas width={width} height={height} camera={{ fov: 50, near: 0.25, far: 1800 }} gl={{ alpha: true, antialias: true, preserveDrawingBuffer: true }}>
          <Labels />
        </ThreeCanvas>
      </AbsoluteFill>
      <Captions />
    </AbsoluteFill>
  );
}
