// Close-up stills of one sewing station (material / model QA): npx remotion still XN2Closeup out/c.png --props='{"view":0}'
import { AbsoluteFill, useVideoConfig } from "remotion";
import { ThreeCanvas } from "@remotion/three";
import { useLayoutEffect } from "react";
import { useThree } from "@react-three/fiber";
import { FactoryWorld } from "./scene/Scene";
import { LANES, laneRail, laneStations, STATION_OFFSET } from "./scene/layout";

const VIEWS: [number, number, number, number, number, number][] = [
  // dx, y, dz from the station → look-at offset (dx, y, dz)
  [1.1, 1.45, 1.25, 0, 0.85, 0],
  [-0.2, 1.9, 2.6, 0.2, 0.8, -1.2],
];

function Cam({ view }: { view: number }) {
  const camera = useThree((s) => s.camera);
  useLayoutEffect(() => {
    const l = LANES[0];
    const { cx } = laneRail(l);
    const z = laneStations(l)[3];
    const x = cx + STATION_OFFSET;
    const [dx, y, dz, lx, ly, lz] = VIEWS[view % VIEWS.length];
    camera.position.set(x + dx, y, z + dz);
    camera.lookAt(x + lx, ly, z + lz);
    camera.updateMatrixWorld();
  }, [camera, view]);
  return null;
}

export function Closeup({ view = 0 }: { view?: number }) {
  const { width, height } = useVideoConfig();
  return (
    <AbsoluteFill style={{ backgroundColor: "#cdd6de" }}>
      <ThreeCanvas width={width} height={height} shadows camera={{ fov: 45, near: 0.05, far: 1800 }} gl={{ antialias: true, preserveDrawingBuffer: true }}
        onCreated={({ gl }) => { gl.toneMappingExposure = 0.85; }}>
        <Cam view={view} />
        <FactoryWorld t={26} roof={1} overlay={0}/>
      </ThreeCanvas>
    </AbsoluteFill>
  );
}
