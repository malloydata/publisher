#!/usr/bin/env bash
# Copyright (c) Credible Data Inc.
# SPDX-License-Identifier: MIT

# The plain image ships the dlt relay at the path a host's build runner names in sync.command. Assert the
# file is there and, inside the image, run it against an abstract socket held by a stand-in supervisor.
#
#   scripts/docker-smoke-relay.sh malloy-publisher:smoke-test

set -euo pipefail
cd "$(dirname "$0")/.."

IMAGE="${1:-malloy-publisher:smoke-test}"
RELAY=/publisher/packages/server/dist/dlt_relay.mjs

timeout 120 docker run --rm --entrypoint test "$IMAGE" -f "$RELAY" \
  || { echo "✗ $RELAY is not in the image"; exit 1; }
echo "✓ $RELAY is in the image"

timeout 300 docker run --rm --entrypoint bun "$IMAGE" -e '
import net from "net";
import { spawn } from "child_process";

const [relay] = process.argv.slice(1);
const socketName = "relay-smoke";
const request = JSON.stringify({ secrets: { token: "DLT_SECRET_0" } });
const fail = (why) => { console.log("✗ " + why); process.exit(1); };

let received = "";
let clientEnded = false;
let supervisor;
const server = net.createServer({ allowHalfOpen: true }, (socket) => {
  supervisor = socket;
  socket.setEncoding("utf8");
  socket.on("data", (chunk) => {
    received += chunk;
    if (received.split("\n").length === 3) socket.write("answer\n");
  });
  socket.on("end", () => { clientEnded = true; });
});
await new Promise((resolve) => server.listen("\0" + socketName, resolve));

const child = spawn("bun", [relay, "@" + socketName], {
  env: { PATH: process.env.PATH, DLT_SECRET_0: "s0", DLT_SECRET_1: "unlisted" },
  stdio: ["pipe", "pipe", "inherit"],
});
let output = "";
let closing = false;
// Once the answer is back the relay has read its stdin to EOF: only now may the supervisor close (fully, as the real one does), and the relay must not have closed first.
child.stdout.on("data", (chunk) => {
  output += chunk;
  if (output.includes("answer") && !closing) {
    closing = true;
    if (clientEnded) fail("the relay half-closed the socket");
    // The real supervisor closes fully once everything is reaped.
    supervisor.destroy();
  }
});
child.stdin.end(request + "\n");
const code = await new Promise((resolve) => child.once("exit", resolve));

const [env, line] = received.split("\n");
const frame = JSON.parse(env);
if (JSON.stringify(frame) !== JSON.stringify({ type: "env", v: 1, env: { DLT_SECRET_0: "s0" } })) fail("the env frame was " + env);
if (line !== request) fail("the request line was " + line);
if (output !== "answer\n") fail("stdout was " + JSON.stringify(output));
if (code !== 0) fail("the relay exited " + code);
console.log("✓ the relay sent only the listed secret and the request, carried the answer back and exited 0 when the supervisor closed");
process.exit(0);
' "$RELAY"
