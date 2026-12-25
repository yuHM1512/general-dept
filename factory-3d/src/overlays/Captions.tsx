import { AbsoluteFill, interpolate, useCurrentFrame, useVideoConfig } from "remotion";
import { KIND_COLORS, KIND_NAMES, type ZoneKind } from "../scene/layout";
import { CAPTIONS } from "../scene/timeline";

const FONT = "'Segoe UI', Inter, Arial, sans-serif";
const PRIMARY = "#002c50";

export function Captions() {
  const frame = useCurrentFrame();
  const { fps, width } = useVideoConfig();
  const t = frame / fps;
  const k = width / 1920; // scale with render size
  const active = CAPTIONS.find((c) => t >= c.from - 0.1 && t <= c.to + 0.1);
  const a = active
    ? interpolate(t, [active.from, active.from + 0.6, active.to - 0.6, active.to], [0, 1, 1, 0], {
        extrapolateLeft: "clamp",
        extrapolateRight: "clamp",
      })
    : 0;
  return (
    <AbsoluteFill style={{ fontFamily: FONT, pointerEvents: "none" }}>
      {/* soft vignette for a cinematic look */}
      <AbsoluteFill style={{ background: "radial-gradient(ellipse at center, rgba(0,0,0,0) 60%, rgba(0,0,0,0.28) 100%)" }} />
      <div
        style={{
          position: "absolute",
          top: 40 * k,
          right: 48 * k,
          color: "white",
          fontSize: 22 * k,
          fontWeight: 700,
          letterSpacing: 3 * k,
          textShadow: "0 2px 8px rgba(0,0,0,0.45)",
          opacity: 0.9,
        }}
      >
        XN2 · 3D LAYOUT
      </div>
      {active && (
        <div
          style={{
            position: "absolute",
            left: 64 * k,
            bottom: 72 * k,
            opacity: a,
            transform: `translateY(${(1 - a) * 16 * k}px)`,
          }}
        >
          <div
            style={{
              background: "rgba(249,249,250,0.92)",
              borderRadius: 12 * k,
              padding: `${18 * k}px ${28 * k}px`,
              borderLeft: `${8 * k}px solid ${PRIMARY}`,
              boxShadow: "0 10px 30px rgba(0,0,0,0.25)",
            }}
          >
            <div style={{ color: PRIMARY, fontSize: 40 * k, fontWeight: 800, lineHeight: 1.15 }}>{active.title}</div>
            <div style={{ color: "#3c4a57", fontSize: 24 * k, marginTop: 6 * k, fontWeight: 500 }}>{active.sub}</div>
          </div>
          {active.legend && (
            <div
              style={{
                display: "flex",
                gap: 18 * k,
                marginTop: 14 * k,
                background: "rgba(0,44,80,0.82)",
                borderRadius: 12 * k,
                padding: `${12 * k}px ${20 * k}px`,
              }}
            >
              {(Object.keys(KIND_COLORS) as ZoneKind[]).map((kind) => (
                <div key={kind} style={{ display: "flex", alignItems: "center", gap: 8 * k, color: "white", fontSize: 19 * k }}>
                  <span style={{ width: 16 * k, height: 16 * k, borderRadius: 4 * k, background: KIND_COLORS[kind] }} />
                  {KIND_NAMES[kind]}
                </div>
              ))}
            </div>
          )}
        </div>
      )}
    </AbsoluteFill>
  );
}
