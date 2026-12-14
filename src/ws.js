const http = require("node:http");
const crypto = require("node:crypto");
const { EventEmitter } = require("node:events");

const WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11";

function computeAcceptKey(secKey) {
  return crypto.createHash("sha1").update(String(secKey).trim() + WS_GUID).digest("base64");
}

function encodeFrame(opcode, payload = Buffer.alloc(0)) {
  const body = Buffer.isBuffer(payload) ? payload : Buffer.from(String(payload), "utf8");
  const len = body.length;
  let header;

  if (len < 126) {
    header = Buffer.alloc(2);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = len;
  } else if (len < 65536) {
    header = Buffer.alloc(4);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = 126;
    header.writeUInt16BE(len, 2);
  } else {
    header = Buffer.alloc(10);
    header[0] = 0x80 | (opcode & 0x0f);
    header[1] = 127;
    header.writeBigUInt64BE(BigInt(len), 2);
  }

  return Buffer.concat([header, body]);
}

function decodeFrames(buffer) {
  const frames = [];
  let offset = 0;

  while (offset + 2 <= buffer.length) {
    const firstByte = buffer[offset];
    const secondByte = buffer[offset + 1];
    const fin = (firstByte & 0x80) !== 0;
    const opcode = firstByte & 0x0f;
    const masked = (secondByte & 0x80) !== 0;
    let payloadLen = secondByte & 0x7f;
    let cursor = offset + 2;

    if (payloadLen === 126) {
      if (cursor + 2 > buffer.length) break;
      payloadLen = buffer.readUInt16BE(cursor);
      cursor += 2;
    } else if (payloadLen === 127) {
      if (cursor + 8 > buffer.length) break;
      payloadLen = Number(buffer.readBigUInt64BE(cursor));
      cursor += 8;
    }

    const maskLen = masked ? 4 : 0;
    if (cursor + maskLen + payloadLen > buffer.length) break;

    let maskKey = null;
    if (masked) {
      maskKey = buffer.subarray(cursor, cursor + 4);
      cursor += 4;
    }

    const rawPayload = buffer.subarray(cursor, cursor + payloadLen);
    const payload = Buffer.alloc(payloadLen);
    if (masked) {
      for (let i = 0; i < payloadLen; i += 1) {
        payload[i] = rawPayload[i] ^ maskKey[i & 3];
      }
    } else {
      rawPayload.copy(payload);
    }

    frames.push({ fin, opcode, payload });
    offset = cursor + payloadLen;
  }

  return { frames, remaining: buffer.subarray(offset) };
}

class WsClient extends EventEmitter {
  constructor(socket, id) {
    super();
    this.socket = socket;
    this.id = id;
    this.rooms = new Set();
    this.buffer = Buffer.alloc(0);
    this.closed = false;

    socket.on("data", (chunk) => this.#onData(chunk));
    socket.on("close", () => this.#onClose());
    socket.on("error", (err) => this.emit("error", err));
  }

  #onData(chunk) {
    this.buffer = Buffer.concat([this.buffer, chunk]);
    const { frames, remaining } = decodeFrames(this.buffer);
    this.buffer = remaining;

    for (const frame of frames) {
      if (frame.opcode === 0x8) {
        this.close();
        return;
      }
      if (frame.opcode === 0x9) {
        this.socket.write(encodeFrame(0xA, frame.payload)); // Pong
        continue;
      }
      if (frame.opcode === 0xA) {
        this.emit("pong", frame.payload);
        continue;
      }
      if (frame.opcode === 0x1) {
        this.emit("message", frame.payload.toString("utf8"));
      } else if (frame.opcode === 0x2) {
        this.emit("binary", frame.payload);
      }
    }
  }

  #onClose() {
    if (this.closed) return;
    this.closed = true;
    this.emit("close");
  }

  send(data) {
    if (this.closed || this.socket.destroyed) return false;
    const frame = Buffer.isBuffer(data)
      ? encodeFrame(0x2, data)
      : encodeFrame(0x1, typeof data === "string" ? data : JSON.stringify(data));
    this.socket.write(frame);
    return true;
  }

  ping() {
    if (!this.closed && !this.socket.destroyed) {
      this.socket.write(encodeFrame(0x9, Buffer.from("ping")));
    }
  }

  close(code = 1000) {
    if (this.closed) return;
    const buf = Buffer.alloc(2);
    buf.writeUInt16BE(code, 0);
    if (!this.socket.destroyed) {
      this.socket.write(encodeFrame(0x8, buf));
      this.socket.end();
    }
    this.#onClose();
  }
}

class WsHub {
  constructor(opts = {}) {
    this.port = Number(opts.port ?? 8240);
    this.clients = new Map();
    this.rooms = new Map();
    this.stats = {
      connections: 0,
      messagesReceived: 0,
      messagesBroadcast: 0
    };

    this.server = http.createServer((req, res) => this.#handleHttp(req, res));
    this.server.on("upgrade", (req, socket) => this.#handleUpgrade(req, socket));
  }

  joinRoom(client, room) {
    const name = String(room);
    if (!this.rooms.has(name)) this.rooms.set(name, new Set());
    this.rooms.get(name).add(client);
    client.rooms.add(name);
  }

  leaveRoom(client, room) {
    const name = String(room);
    const set = this.rooms.get(name);
    if (set) {
      set.delete(client);
      if (set.size === 0) this.rooms.delete(name);
    }
    client.rooms.delete(name);
  }

  broadcast(data, opts = {}) {
    const targets = opts.room ? (this.rooms.get(String(opts.room)) || []) : this.clients.values();
    let sent = 0;
    for (const client of targets) {
      if (opts.excludeId && client.id === opts.excludeId) continue;
      if (client.send(data)) sent += 1;
    }
    this.stats.messagesBroadcast += sent;
    return sent;
  }

  #handleUpgrade(req, socket) {
    const upgradeHeader = String(req.headers.upgrade || "").toLowerCase();
    const secKey = req.headers["sec-websocket-key"];
    if (upgradeHeader !== "websocket" || !secKey) {
      socket.write("HTTP/1.1 400 Bad Request\r\n\r\n");
      socket.destroy();
      return;
    }

    const accept = computeAcceptKey(secKey);
    socket.write(
      "HTTP/1.1 101 Switching Protocols\r\n" +
      "Upgrade: websocket\r\n" +
      "Connection: Upgrade\r\n" +
      "Sec-WebSocket-Accept: " + accept + "\r\n\r\n"
    );

    const id = crypto.randomUUID();
    const client = new WsClient(socket, id);
    this.clients.set(id, client);
    this.stats.connections += 1;

    client.send({ type: "welcome", id });

    client.on("message", (raw) => {
      this.stats.messagesReceived += 1;
      let parsed = null;
      try { parsed = JSON.parse(raw); } catch {}

      if (parsed && typeof parsed === "object") {
        if (parsed.action === "join" && parsed.room) {
          this.joinRoom(client, parsed.room);
          client.send({ type: "joined", room: parsed.room });
          return;
        }
        if (parsed.action === "leave" && parsed.room) {
          this.leaveRoom(client, parsed.room);
          client.send({ type: "left", room: parsed.room });
          return;
        }
        if (parsed.action === "publish" && parsed.room) {
          this.broadcast({ type: "event", room: parsed.room, from: client.id, data: parsed.data }, { room: parsed.room });
          return;
        }
      }

      this.broadcast({ type: "broadcast", from: client.id, data: parsed ?? raw });
    });

    client.on("close", () => {
      for (const r of Array.from(client.rooms)) {
        this.leaveRoom(client, r);
      }
      this.clients.delete(id);
    });
  }

  async #handleHttp(req, res) {
    if (req.url === "/_ws/stats" && req.method === "GET") {
      res.writeHead(200, { "content-type": "application/json" });
      res.end(JSON.stringify({
        activeClients: this.clients.size,
        activeRooms: this.rooms.size,
        stats: this.stats
      }, null, 2));
      return;
    }

    if (req.url === "/broadcast" && req.method === "POST") {
      const chunks = [];
      for await (const c of req) chunks.push(c);
      try {
        const body = JSON.parse(Buffer.concat(chunks).toString("utf8") || "{}");
        const delivered = this.broadcast(body.data ?? body, { room: body.room });
        res.writeHead(200, { "content-type": "application/json" });
        res.end(JSON.stringify({ delivered }));
      } catch (err) {
        res.writeHead(400, { "content-type": "application/json" });
        res.end(JSON.stringify({ error: err.message }));
      }
      return;
    }

    res.writeHead(404, { "content-type": "application/json" });
    res.end(JSON.stringify({ error: "Not found" }));
  }

  start() {
    return new Promise((resolve) => {
      this.server.listen(this.port, () => resolve(this.server.address()));
    });
  }

  stop() {
    for (const client of this.clients.values()) {
      client.close(1001);
    }
    this.clients.clear();
    this.rooms.clear();
    return new Promise((resolve) => {
      this.server.closeAllConnections?.();
      this.server.close(() => resolve());
    });
  }
}

module.exports = { WsHub, WsClient, encodeFrame, decodeFrames, computeAcceptKey };
