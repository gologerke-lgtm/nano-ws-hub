const test = require("node:test");
const assert = require("node:assert/strict");
const { execFile } = require("node:child_process");
const { promisify } = require("node:util");
const { WsHub } = require("../src/ws");

const execFileAsync = promisify(execFile);

function nextMsg(ws) {
  return new Promise((resolve, reject) => {
    ws.addEventListener("message", (ev) => resolve(JSON.parse(ev.data)), { once: true });
    ws.addEventListener("error", reject, { once: true });
  });
}

test("WsHub upgrades native WebSocket clients, routes room pub/sub, and broadcasts via HTTP", async () => {
  const hub = new WsHub({ port: 0 });
  const addr = await hub.start();
  const wsUrl = "ws://127.0.0.1:" + addr.port;
  const httpUrl = "http://127.0.0.1:" + addr.port;

  const c1 = new WebSocket(wsUrl);
  const c2 = new WebSocket(wsUrl);

  const w1 = await nextMsg(c1);
  const w2 = await nextMsg(c2);
  assert.equal(w1.type, "welcome");
  assert.equal(w2.type, "welcome");

  const j1Promise = nextMsg(c1);
  c1.send(JSON.stringify({ action: "join", room: "alerts" }));
  assert.equal((await j1Promise).type, "joined");

  const eventPromise = nextMsg(c1);
  c2.send(JSON.stringify({ action: "publish", room: "alerts", data: { level: "warn" } }));
  const received = await eventPromise;
  assert.equal(received.room, "alerts");
  assert.deepEqual(received.data, { level: "warn" });

  const bcastPromise = nextMsg(c2);
  const httpRes = await fetch(httpUrl + "/broadcast", {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({ data: { notice: "maintenance" } })
  });
  assert.equal(httpRes.status, 200);
  assert.deepEqual((await bcastPromise).notice, "maintenance");

  c1.close();
  c2.close();
  await hub.stop();
});

test("CLI --help exits 0 and prints usage", async () => {
  const { stdout } = await execFileAsync(process.execPath, ["bin/cli.js", "--help"], { encoding: "utf8" });
  assert.match(stdout, /Usage: nano-ws/);
});
