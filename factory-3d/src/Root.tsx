import { Composition } from "remotion";
import { FactoryVideo } from "./FactoryVideo";
import { Closeup } from "./Closeup";
import { BLENDER_FPS, BlenderVideo } from "./BlenderVideo";
import { DURATION_S, FPS } from "./scene/timeline";

export function RemotionRoot() {
  return (
    <>
    <Composition
      id="XN2Flythrough"
      component={FactoryVideo}
      durationInFrames={DURATION_S * FPS}
      fps={FPS}
      width={1920}
      height={1080}
    />
    <Composition id="XN2Blender" component={BlenderVideo} durationInFrames={DURATION_S * BLENDER_FPS} fps={BLENDER_FPS} width={1920} height={1080} />
    <Composition id="XN2Closeup" component={Closeup} durationInFrames={1} fps={FPS} width={1600} height={900} defaultProps={{ view: 0 }} />
    </>
  );
}
