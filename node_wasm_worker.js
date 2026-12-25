// Node.js driver for the browser WebAssembly worker (headless stand-in for a phone/browser joining /join).
// usage: node node_wasm_worker.js http://host:port <budgetMiB> <name>
const base = process.argv[2] || "http://127.0.0.1:7800";
const budgetMiB = Number(process.argv[3] || 64);
const name = process.argv[4] || "node-wasm-browser";
globalThis.self = globalThis;
self.postMessage = (m) => console.log(JSON.stringify(m));
self.onmessage = null;
(async () => {
  await import("./web/bg_worker.js");
  self.onmessage({ data: { base, name, os: "node-wasm", autoMax: false, budgetMiB } });
})();
