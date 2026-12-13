// Copies only the Cesium runtime files this app needs into public/cesium (served at /cesium/).
// No imagery, terrain, sky box, widgets or Cesium ion: just the geometry web workers, the data
// file entity geometry uses, the Earth-orientation tables and one credit image. Measured with the browser's network log; see README.
import { cpSync, mkdirSync, rmSync } from "node:fs";
import { dirname, join } from "node:path";
import { fileURLToPath } from "node:url";

const here = dirname(fileURLToPath(import.meta.url));
const src = join(here, "..", "node_modules", "@cesium", "engine", "Build");
const out = join(here, "..", "public", "cesium");
rmSync(out, { recursive: true, force: true });
mkdirSync(join(out, "Assets"), { recursive: true });
cpSync(join(src, "Workers"), join(out, "Workers"), { recursive: true });
cpSync(join(src, "Assets", "approximateTerrainHeights.json"), join(out, "Assets", "approximateTerrainHeights.json"));
// Earth-orientation table for the current date (requested once at start) and the credit logo.
cpSync(join(src, "Assets", "IAU2006_XYS"), join(out, "Assets", "IAU2006_XYS"), { recursive: true });
mkdirSync(join(out, "Assets", "Images"), { recursive: true });
cpSync(join(src, "Assets", "Images", "ion-credit.png"), join(out, "Assets", "Images", "ion-credit.png"));
console.log("Cesium runtime copied to public/cesium");
