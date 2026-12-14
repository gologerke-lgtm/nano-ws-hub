# nano-ws-hub

Zero-dependency RFC 6455 WebSocket server and room pub/sub hub with HTTP broadcast and telemetry endpoints.

## Features
- Pure RFC 6455 Framing: Implements HTTP 101 handshake upgrades, masked client frame decoding, ping/pong keepalives, and close frames without external packages.
- Room Pub/Sub Engine: Clients can join, leave, and publish JSON events to isolated rooms.
- HTTP Bridge: Broadcast events to all clients or specific rooms via POST /broadcast and inspect live counts at GET /_ws/stats.

## Usage
Start the WebSocket hub with node bin/cli.js --port 8240 and run tests with npm test.
