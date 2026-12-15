// Imported `with { type: "file" }`: Bun gives the path, in its virtual file
// system once compiled.
declare module "@jitl/quickjs-wasmfile-release-sync/wasm" {
  const path: string;
  export default path;
}
