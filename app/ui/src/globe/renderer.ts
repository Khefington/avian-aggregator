/**
 * What WebGL this browser offers, checked once on a hidden canvas before the globe starts.
 *
 * The globe needs WebGL. Without a graphics card, the browser may still offer it by drawing on the
 * CPU (SwiftShader in Chrome, WARP on Windows, llvmpipe in Firefox on Linux). The globe then works,
 * but every pixel is drawn by the CPU, so the low-detail level is used.
 */
export interface RendererInfo {
  webgl: boolean;
  webgl2: boolean;
  /** The graphics card or software renderer's name, when the browser shares it. */
  renderer: string;
  software: boolean;
}

const SOFTWARE = /swiftshader|llvmpipe|softpipe|lavapipe|software|basic render|warp|mesa offscreen/i;

let cached: RendererInfo | null = null;

/**
 * Checks what WebGL the browser offers and whether it is drawn by a graphics card or by the CPU.
 */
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
