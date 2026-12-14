#!/usr/bin/env node
const { parseArgs } = require("node:util");
const { WsHub } = require("../src/ws");

const { values } = parseArgs({
  options: {
    port: { type: "string", short: "p", default: "8240" },
    help: { type: "boolean", short: "h", default: false }
  }
});

if (values.help) {
  console.log("Usage: nano-ws [options]\n\nOptions:\n  -p, --port <number>      WebSocket + HTTP control port (default: 8240)\n  -h, --help               Show this help message");
  process.exit(0);
}

const hub = new WsHub({ port: Number(values.port) });
hub.start().then((addr) => {
  console.log("nano-ws-hub listening on ws://127.0.0.1:" + addr.port + " (HTTP stats at /_ws/stats)");
});

process.on("SIGINT", async () => {
  await hub.stop();
  process.exit(0);
});
