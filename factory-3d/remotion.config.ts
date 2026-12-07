import { Config } from "@remotion/cli/config";

Config.setVideoImageFormat("jpeg");
Config.setJpegQuality(92);
// WebGL in headless Chrome: ANGLE is the most reliable backend on Windows.
Config.setChromiumOpenGlRenderer("angle");
Config.setEntryPoint("src/index.ts");
