/**
 * What WebGL this browser gives us, checked once on a throwaway canvas before Cesium starts.
 *
 * Cesium needs WebGL. Without a GPU the browser may still provide it through a software
 * rasterizer (SwiftShader in Chrome, WARP on Windows, llvmpipe in Firefox/Mesa); then the globe
 * works but every pixel is drawn on the CPU, so we switch to the low-detail profile.
 */
export interface RendererInfo {
  webgl: boolean;
  webgl2: boolean;
  /** Unmasked GPU/renderer string when the browser shares it. */
  renderer: string;
  software: boolean;
}

const SOFTWARE = /swiftshader|llvmpipe|softpipe|lavapipe|software|basic render|warp|mesa offscreen/i;

let cached: RendererInfo | null = null;

export function detectRenderer(): RendererInfo {
  if (cached) return cached;
  const canvas = document.createElement("canvas");
  let gl: WebGLRenderingContext | WebGL2RenderingContext | null = null;
  let webgl2 = false;
  try {
    gl = canvas.getContext("webgl2");
    webgl2 = !!gl;
    if (!gl) gl = (canvas.getContext("webgl") ?? canvas.getContext("experimental-webgl")) as WebGLRenderingContext | null;
  } catch {
    gl = null;
  }
  if (!gl) {
    cached = { webgl: false, webgl2: false, renderer: "none", software: false };
    return cached;
  }
  let renderer = String(gl.getParameter(gl.RENDERER) ?? "");
  const dbg = gl.getExtension("WEBGL_debug_renderer_info");
  if (dbg) renderer = String(gl.getParameter(dbg.UNMASKED_RENDERER_WEBGL) ?? renderer);
  gl.getExtension("WEBGL_lose_context")?.loseContext();
  cached = { webgl: true, webgl2, renderer, software: SOFTWARE.test(renderer) };
  return cached;
}
