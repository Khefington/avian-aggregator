// Must run before the first `cesium` import: tells Cesium where its workers and assets are served.
// Everything is bundled with the app (air-gapped); nothing is fetched from Cesium ion or the web.
(window as unknown as { CESIUM_BASE_URL: string }).CESIUM_BASE_URL = "/cesium/";
export {};
