// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Standalone: Publisher runs it as `dlt.command`, so it reads only its argv and the variables Publisher set, and its wire is in docs/external-pipelines.md §5.

import net from "node:net";

const SECRET_VARIABLE = /^DLT_SECRET_[0-9]+$/;

const fail = () => process.exit(1);
const socketName = process.argv[2] ?? fail();
// A leading `@` names an abstract socket, which is a NUL on the wire.
const socketPath = socketName.startsWith("@")
   ? `\0${socketName.slice(1)}`
   : socketName;

let requestSent = false;
let requestFlushed = false;
let cancelRequested = false;
let cancelSent = false;
let leaving = false;
let paused = false;

// The handler precedes the connection, which tells the supervisor the relay is running, so a cancel never finds the default action.
process.on("SIGTERM", () => {
   if (requestSent) cancel();
   else cancelRequested = true;
});

// Never half-closes: the end of its own side would read as the relay going away.
const socket = net.connect({ path: socketPath, allowHalfOpen: true });

function cancel(): void {
   if (cancelSent) return;
   cancelSent = true;
   socket.write(`${JSON.stringify({ type: "cancel", v: 1 })}\n`);
}

/** Exits once stdout has drained: process.exit drops what is still buffered for a slow reader. */
function leave(code: number): void {
   if (leaving) return;
   leaving = true;
   process.stdout.end(() => process.exit(code));
}

/** The supervisor's bytes go to stdout unchanged. While the reader is behind, the socket is paused, so what waits is in the kernel and not in this process. */
socket.on("data", (chunk: Buffer) => {
   if (leaving || process.stdout.write(chunk) || paused) return;
   paused = true;
   socket.pause();
   process.stdout.once("drain", () => {
      paused = false;
      socket.resume();
   });
});
// The exit code is for operators: 0 when the supervisor closed after taking the whole request, 1 for anything else (a refused connection, a reset, a close before the request was sent). Publisher reads the run's `finished` event, never this code.
socket.on("end", () => leave(requestFlushed ? 0 : 1));
socket.on("close", () => leave(1));
socket.on("error", () => leave(1));

/** The request is one line; it is sent whole so a cancel can never land inside it. */
function sendRequest(line: string): void {
   let secrets: unknown;
   try {
      secrets = (JSON.parse(line) as { secrets?: unknown }).secrets;
   } catch {
      return fail();
   }
   const env: Record<string, string> = {};
   for (const name of Object.values(secrets ?? {})) {
      if (typeof name !== "string" || !SECRET_VARIABLE.test(name)) continue;
      const value = process.env[name];
      if (value !== undefined) env[name] = value;
   }
   requestSent = true;
   socket.write(
      `${JSON.stringify({ type: "env", v: 1, env })}\n${line}\n`,
      () => {
         requestFlushed = true;
      },
   );
   if (cancelRequested) cancel();
}

let pending = "";
process.stdin.setEncoding("utf8");
process.stdin.on("data", (chunk: string) => {
   if (requestSent) return;
   pending += chunk;
   const newline = pending.indexOf("\n");
   if (newline >= 0) sendRequest(pending.slice(0, newline));
});
process.stdin.on("end", () => {
   if (requestSent) return;
   if (pending === "") return fail();
   sendRequest(pending);
});
