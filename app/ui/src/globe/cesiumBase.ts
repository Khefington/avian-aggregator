// Must run before Cesium is first loaded: tells Cesium where its helper files are. Everything ships
// with the app (it works offline); nothing is fetched from the internet.
(window as unknown as { CESIUM_BASE_URL: string }).CESIUM_BASE_URL = "/cesium/";
export {};
