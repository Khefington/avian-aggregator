/**
 * Shown instead of the globe when the browser has no WebGL at all, with how to turn it on, or the
 * option to draw the globe on the CPU.
 */
export function NoWebGl({ onUseCpu }: { onUseCpu?: () => void }) {
  return (
    <div className="globe-message" role="alert">
      <p><strong>This browser has no WebGL, so the 3D globe can't draw.</strong></p>
      <p>The WebGL globe needs it. Without a GPU, a browser can still provide it in software:</p>
      <ul>
        <li>Chrome / Edge on Linux: start with <code>--enable-unsafe-swiftshader</code>, or set the
          <code> EnableUnsafeSwiftShader</code> policy.</li>
        <li>Chrome / Edge on Windows: software WebGL (WARP) is used automatically; check
          <code> chrome://gpu</code> that WebGL isn't disabled.</li>
        <li>Firefox: uses Mesa llvmpipe when no GPU is present.</li>
      </ul>
      <p>Or draw the globe with the CPU instead (no WebGL needed; simpler, and slower to turn):</p>
      {onUseCpu && <p><button onClick={onUseCpu}>Use the CPU renderer</button></p>}
      <p>The 2D map works everywhere.</p>
    </div>
  );
}
