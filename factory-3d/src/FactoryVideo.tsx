import { AbsoluteFill, useCurrentFrame, useVideoConfig } from "remotion";
import { ThreeCanvas } from "@remotion/three";
import { CameraRig, FactoryWorld } from "./scene/Scene";
import { overlayOpacity, roofOpacity } from "./scene/timeline";
import { Captions } from "./overlays/Captions";

function VideoScene() {
  const frame = useCurrentFrame();
  const { fps } = useVideoConfig();
  const t = frame / fps;
  return (
    <>
      <CameraRig t={t} />
      <FactoryWorld t={t} roof={roofOpacity(t)} overlay={overlayOpacity(t)} />
    </>
  );
}

export function FactoryVideo() {
  const { width, height } = useVideoConfig();
  return (
    <AbsoluteFill style={{ backgroundColor: "#cdd6de" }}>
      <ThreeCanvas
        width={width}
        height={height}
        shadows
        camera={{ fov: 50, near: 0.25, far: 1800, position: [-98, 13, 82] }}
        gl={{ antialias: true, preserveDrawingBuffer: true }}
        onCreated={({ gl }) => {
          gl.toneMappingExposure = 0.85;
        }}
      >
        <VideoScene />
      </ThreeCanvas>
      <Captions />
    </AbsoluteFill>
  );
}
