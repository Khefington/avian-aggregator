/** Shown instead of the globe when the browser has no WebGL at all, with how to get it. */
export function NoWebGl() {
  return (
    <div className="globe-message" role="alert">
      <p><strong>This browser has no WebGL, so the 3D globe can't draw.</strong></p>
      <p>Cesium needs WebGL. Without a GPU, a browser can still provide it in software:</p>
      <ul>
        <li>Chrome / Edge on Linux: start with <code>--enable-unsafe-swiftshader</code>, or set the
          <code> EnableUnsafeSwiftShader</code> policy.</li>
        <li>Chrome / Edge on Windows: software WebGL (WARP) is used automatically; check
          <code> chrome://gpu</code> that WebGL isn't disabled.</li>
        <li>Firefox: uses Mesa llvmpipe when no GPU is present.</li>
      </ul>
      <p>The 2D map works everywhere.</p>
    </div>
  );
}
