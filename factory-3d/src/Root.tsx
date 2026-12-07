import { Composition } from "remotion";
import { FactoryVideo } from "./FactoryVideo";
import { DURATION_S, FPS } from "./scene/timeline";

export function RemotionRoot() {
  return (
    <Composition
      id="XN2Flythrough"
      component={FactoryVideo}
      durationInFrames={DURATION_S * FPS}
      fps={FPS}
      width={1920}
      height={1080}
    />
  );
}
