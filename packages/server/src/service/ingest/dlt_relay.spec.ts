// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, afterEach, beforeAll, describe, expect, it } from "bun:test";
import { spawn, type ChildProcess } from "child_process";
import fs from "fs";
import net from "net";
import os from "os";
import path from "path";

import { secretVariables } from "./child_protocol";

const RELAY = path.join(__dirname, "dlt_relay.ts");
const DOC = path.join(__dirname, "../../../../../docs/external-pipelines.md");

const CANCEL_FRAME = JSON.stringify({ type: "cancel", v: 1 });

/** The env frame holds exactly `env`. */
function expectEnv(line: string, env: Record<string, string>): void {
   expect(JSON.parse(line)).toEqual({ type: "env", v: 1, env });
}

let scratch: string;
const cleanups: Array<() => void> = [];

beforeAll(() => {
   scratch = fs.mkdtempSync(path.join(os.tmpdir(), "dlt-relay-"));
});
afterEach(() => {
   for (const cleanup of cleanups.splice(0)) cleanup();
});
afterAll(() => {
   fs.rmSync(scratch, { recursive: true, force: true });
});

/** A supervisor that records what the relay sends and lets a test answer or close it, as the real one does: a full `close()` after a flushed write. `abstract` binds `@name` rather than a file; `resetOnData` closes on the first bytes, with the rest of the request unread, which the kernel answers with a reset. */
async function fakeSupervisor(abstract = false, resetOnData = false) {
   const unique = `${process.pid}-${cleanups.length}-${Date.now()}`;
   const socketPath = abstract
      ? `@dlt-relay-spec-${unique}`
      : path.join(scratch, `${unique}.sock`);
   let connection: net.Socket | undefined;
   let received = "";
   let clientEnded = false;
   const waiters: Array<() => void> = [];
   const wake = () => {
      for (const waiter of waiters.splice(0)) waiter();
   };
   const server = net.createServer({ allowHalfOpen: true }, (socket) => {
      connection = socket;
      socket.setEncoding("utf8");
      socket.on("data", (chunk: string) => {
         received += chunk;
         if (resetOnData) socket.destroy();
         wake();
      });
      socket.on("end", () => {
         clientEnded = true;
         wake();
      });
      socket.on("error", () => undefined);
      wake();
   });
   await new Promise<void>((resolve) =>
      server.listen(
         abstract ? `\0${socketPath.slice(1)}` : socketPath,
         resolve,
      ),
   );
   cleanups.push(() => {
      connection?.destroy();
      server.close();
   });
   const until = async (done: () => boolean) => {
      while (!done())
         await new Promise<void>((resolve) => waiters.push(resolve));
   };
   const lines = () => received.split("\n").slice(0, -1);
   const close = (text: string) =>
      new Promise<void>((resolve) =>
         connection!.write(text, () => {
            connection!.destroy();
            resolve();
         }),
      );
   return {
      socketPath,
      lines,
      clientEnded: () => clientEnded,
      /** Resolves once `count` whole lines have arrived. */
      linesArrived: async (count: number) => {
         await until(() => lines().length >= count);
         return lines();
      },
      accepted: () => until(() => connection !== undefined),
      send: (text: string) => connection!.write(text),
      /** Resolves once `text` has been flushed to the kernel. */
      sendFlushed: (text: string) =>
         new Promise<void>((resolve) =>
            connection!.write(text, () => resolve()),
         ),
      /** Ends the run as the real supervisor does: a full close after what was sent has been flushed. */
      end: () => close(""),
      /** Sends `text`, flushes it to the kernel, then closes both directions. */
      sendAndClose: (text: string) => close(text),
      /** The same end, closed by a half-close. */
      halfClose: () => {
         connection!.end();
      },
      endedByClient: () => until(() => clientEnded),
   };
}

interface Relay {
   process: ChildProcess;
   stdout: () => string;
   exited: () => boolean;
   /** The exit code, or the signal's name. */
   exit: Promise<number | string | null>;
   stdoutArrived: (text: string) => Promise<void>;
   /** Resolves once at least `length` characters have reached stdout. */
   stdoutReached: (length: number) => Promise<void>;
}

function startRelay(args: string[], env: Record<string, string>): Relay {
   const child = spawn(process.execPath, [RELAY, ...args], {
      env: { PATH: process.env.PATH ?? "", ...env },
      stdio: ["pipe", "pipe", "ignore"],
   });
   let out = "";
   let done = false;
   const waiters: Array<() => void> = [];
   child.stdout!.setEncoding("utf8");
   child.stdout!.on("data", (chunk: string) => {
      out += chunk;
      for (const waiter of waiters.splice(0)) waiter();
   });
   child.stdin!.on("error", () => undefined);
   const exit = new Promise<number | string | null>((resolve) => {
      child.once("exit", (code, signal) => {
         done = true;
         resolve(code ?? signal);
      });
   });
   cleanups.push(() => child.kill("SIGKILL"));
   return {
      process: child,
      stdout: () => out,
      exited: () => done,
      exit,
      stdoutArrived: async (text) => {
         while (!out.includes(text))
            await new Promise<void>((resolve) => waiters.push(resolve));
      },
      stdoutReached: async (length) => {
         while (out.length < length)
            await new Promise<void>((resolve) => waiters.push(resolve));
      },
   };
}

const REQUEST = JSON.stringify({
   runId: "run-1",
   protocol: 2,
   // The names the host really sends, so a change of its prefix fails here.
   secrets: secretVariables({ token: "s0" }).names,
});

function send(relay: Relay, line: string, end = true) {
   relay.process.stdin!.write(`${line}\n`);
   if (end) relay.process.stdin!.end();
}

// The relay talks over Unix sockets, which Windows (where sync.command is refused) does not offer.
describe.skipIf(process.platform === "win32")("dlt_relay", () => {
   it("sends only the variables the request lists, then the request line verbatim", async () => {
      const supervisor = await fakeSupervisor();
      const request = JSON.stringify({
         secrets: {
            token: "DLT_SECRET_0",
            key: "AWS_ACCESS_KEY_ID",
            gone: "DLT_SECRET_7",
         },
      });
      const relay = startRelay([supervisor.socketPath], {
         DLT_SECRET_0: "s0",
         DLT_SECRET_1: "unlisted",
         AWS_ACCESS_KEY_ID: "aws",
         PUBLISHER_SECRET: "x",
      });
      send(relay, request);
      const lines = await supervisor.linesArrived(2);
      expectEnv(lines[0], { DLT_SECRET_0: "s0" });
      expect(lines[1]).toBe(request);
      supervisor.end();
      expect(await relay.exit).toBe(0);
   });

   it.skipIf(process.platform !== "linux")(
      "connects to an abstract socket named with a leading @",
      async () => {
         const supervisor = await fakeSupervisor(true);
         const relay = startRelay([supervisor.socketPath], {
            DLT_SECRET_0: "s0",
         });
         send(relay, REQUEST);
         const lines = await supervisor.linesArrived(2);
         expectEnv(lines[0], { DLT_SECRET_0: "s0" });
         expect(lines[1]).toBe(REQUEST);
         supervisor.end();
         expect(await relay.exit).toBe(0);
      },
   );

   it("carries the supervisor's bytes to stdout and exits 0 only after its EOF", async () => {
      const supervisor = await fakeSupervisor();
      const relay = startRelay([supervisor.socketPath], {});
      send(relay, REQUEST);
      await supervisor.linesArrived(2);
      supervisor.send('{"type":"started","version":2}\n');
      await relay.stdoutArrived("started");
      // Stdin is closed and the supervisor has answered: the relay still waits for the socket's EOF.
      expect(relay.exited()).toBe(false);
      supervisor.send('{"type":"finished","outcome":"done"}\n');
      supervisor.end();
      expect(await relay.exit).toBe(0);
      expect(relay.stdout()).toBe(
         '{"type":"started","version":2}\n{"type":"finished","outcome":"done"}\n',
      );
   });

   it("exits 0 when the supervisor half-closes instead", async () => {
      const supervisor = await fakeSupervisor();
      const relay = startRelay([supervisor.socketPath], {});
      send(relay, REQUEST);
      await supervisor.linesArrived(2);
      supervisor.send('{"type":"finished","outcome":"done"}\n');
      supervisor.halfClose();
      expect(await relay.exit).toBe(0);
      expect(relay.stdout()).toBe('{"type":"finished","outcome":"done"}\n');
   });

   it("delivers every line, finished included, when its reader is slow", async () => {
      const supervisor = await fakeSupervisor();
      const relay = startRelay([supervisor.socketPath], {});
      // Publisher reads one event at a time; here nothing is read until the supervisor is gone.
      relay.process.stdout!.pause();
      send(relay, REQUEST);
      await supervisor.linesArrived(2);
      const events = Array.from({ length: 20_000 }, (_, range) =>
         JSON.stringify({ type: "range_complete", range, pad: "x".repeat(80) }),
      );
      events.push('{"type":"finished","outcome":"done"}');
      const output = `${events.join("\n")}\n`;
      // The relay pauses the socket while its reader is behind, so the write completes only as the reader catches up.
      const closed = supervisor.sendAndClose(output);
      relay.process.stdout!.resume();
      await closed;
      expect(await relay.exit).toBe(0);
      expect(relay.stdout().length).toBe(output.length);
      expect(
         relay.stdout().endsWith('{"type":"finished","outcome":"done"}\n'),
      ).toBe(true);
   });

   it("exits 0 on the supervisor's close after the request, with its last bytes delivered", async () => {
      const supervisor = await fakeSupervisor();
      const relay = startRelay([supervisor.socketPath], {});
      send(relay, REQUEST);
      await supervisor.linesArrived(2);
      await supervisor.sendAndClose('{"type":"finished","outcome":"done"}\n');
      expect(await relay.exit).toBe(0);
      expect(relay.stdout()).toBe('{"type":"finished","outcome":"done"}\n');
   });

   it("forwards a line that looks like a done frame like any other", async () => {
      const supervisor = await fakeSupervisor();
      const relay = startRelay([supervisor.socketPath], {});
      send(relay, REQUEST);
      await supervisor.linesArrived(2);
      const lookalike = '{"type":"done","v":1}\n';
      await supervisor.sendAndClose(lookalike);
      expect(await relay.exit).toBe(0);
      expect(relay.stdout()).toBe(lookalike);
   });

   it("stops reading while its stdout reader is behind, so memory stays bounded", async () => {
      const supervisor = await fakeSupervisor();
      const relay = startRelay([supervisor.socketPath], {});
      relay.process.stdout!.pause();
      send(relay, REQUEST);
      await supervisor.linesArrived(2);
      const chunk = "x".repeat(1 << 20);
      const total = 192;
      let written = 0;
      const pump = (async () => {
         for (; written < total; ) {
            await supervisor.sendFlushed(chunk);
            written++;
         }
      })();
      // Nothing reads the relay's stdout: a relay that kept reading would take all of it into memory.
      await new Promise<void>((resolve) => setTimeout(resolve, 1500));
      expect(written).toBeLessThan(total);
      if (process.platform === "linux") {
         const status = fs.readFileSync(
            `/proc/${relay.process.pid}/status`,
            "utf8",
         );
         expect(Number(/VmRSS:\s+(\d+) kB/.exec(status)![1])).toBeLessThan(
            120 * 1024,
         );
      }
      relay.process.stdout!.resume();
      await pump;
      await supervisor.sendAndClose("");
      expect(await relay.exit).toBe(0);
      expect(relay.stdout().length).toBe(total << 20);
   });

   it("streams a line with no newline through at once, so memory stays bounded", async () => {
      const supervisor = await fakeSupervisor();
      const relay = startRelay([supervisor.socketPath], {});
      send(relay, REQUEST);
      await supervisor.linesArrived(2);
      const chunk = "x".repeat(1 << 20);
      const total = 32;
      // A child that prints without a newline: the relay must forward as it reads, not wait for one.
      for (let sent = 0; sent < total; sent++) {
         await supervisor.sendFlushed(chunk);
      }
      await relay.stdoutReached(total << 20);
      if (process.platform === "linux") {
         const status = fs.readFileSync(
            `/proc/${relay.process.pid}/status`,
            "utf8",
         );
         const peakKiB = Number(/VmHWM:\s+(\d+) kB/.exec(status)![1]);
         expect(peakKiB).toBeLessThan(160 * 1024);
      }
      await supervisor.sendAndClose("\n");
      expect(await relay.exit).toBe(0);
      expect(relay.stdout().length).toBe((total << 20) + 1);
   });

   it("never half-closes its side of the socket, though its stdin has ended", async () => {
      const supervisor = await fakeSupervisor();
      const relay = startRelay([supervisor.socketPath], {});
      send(relay, REQUEST);
      await supervisor.linesArrived(2);
      // A round trip after the request: the relay has read its stdin's EOF by now.
      supervisor.send("ping\n");
      await relay.stdoutArrived("ping");
      expect(supervisor.clientEnded()).toBe(false);
      expect(relay.exited()).toBe(false);
      supervisor.end();
      expect(await relay.exit).toBe(0);
   });

   it("writes one cancel frame on SIGTERM and keeps waiting for the EOF", async () => {
      const supervisor = await fakeSupervisor();
      const relay = startRelay([supervisor.socketPath], {});
      send(relay, REQUEST);
      await supervisor.linesArrived(2);
      relay.process.kill("SIGTERM");
      const lines = await supervisor.linesArrived(3);
      expect(lines[2]).toBe(CANCEL_FRAME);
      expect(relay.exited()).toBe(false);
      supervisor.send('{"type":"finished","outcome":"cancelled"}\n');
      supervisor.end();
      expect(await relay.exit).toBe(0);
      expect(relay.stdout()).toBe(
         '{"type":"finished","outcome":"cancelled"}\n',
      );
      expect(supervisor.lines()).toHaveLength(3);
   });

   it("sends the cancel frame once, however often it is signalled", async () => {
      const supervisor = await fakeSupervisor();
      const relay = startRelay([supervisor.socketPath], {});
      send(relay, REQUEST);
      await supervisor.linesArrived(2);
      relay.process.kill("SIGTERM");
      await supervisor.linesArrived(3);
      relay.process.kill("SIGTERM");
      // A round trip after the second signal: the relay has handled it by now.
      supervisor.send("ping\n");
      await relay.stdoutArrived("ping");
      expect(supervisor.lines()).toHaveLength(3);
      supervisor.end();
      expect(await relay.exit).toBe(0);
   });

   it("holds a cancel that arrives before the request until the request is sent", async () => {
      const supervisor = await fakeSupervisor();
      const relay = startRelay([supervisor.socketPath], {});
      await supervisor.accepted();
      relay.process.kill("SIGTERM");
      send(relay, REQUEST);
      const lines = await supervisor.linesArrived(3);
      expectEnv(lines[0], {});
      expect(lines.slice(1)).toEqual([REQUEST, CANCEL_FRAME]);
      supervisor.end();
      expect(await relay.exit).toBe(0);
   });

   it("sends a request whose last line has no newline with one", async () => {
      const supervisor = await fakeSupervisor();
      const relay = startRelay([supervisor.socketPath], {});
      relay.process.stdin!.end(REQUEST);
      const lines = await supervisor.linesArrived(2);
      expect(lines[1]).toBe(REQUEST);
      supervisor.end();
      expect(await relay.exit).toBe(0);
   });

   it("exits non-zero when the supervisor closes before it was sent the request", async () => {
      const supervisor = await fakeSupervisor();
      const relay = startRelay([supervisor.socketPath], {});
      await supervisor.accepted();
      supervisor.end();
      expect(await relay.exit).toBe(1);
   });

   it("exits non-zero when the connection is reset", async () => {
      // The supervisor closes with most of the request unread, which resets the connection.
      const supervisor = await fakeSupervisor(false, true);
      const request = JSON.stringify({
         secrets: { token: "DLT_SECRET_0" },
         pad: "x".repeat(4 << 20),
      });
      const relay = startRelay([supervisor.socketPath], {});
      send(relay, request);
      expect(await relay.exit).toBe(1);
   });

   it("exits non-zero when nothing listens on the socket", async () => {
      const relay = startRelay([path.join(scratch, "absent.sock")], {});
      send(relay, REQUEST);
      expect(await relay.exit).toBe(1);
   });

   it("exits non-zero, sending nothing, for a request that is missing or not JSON", async () => {
      for (const body of [undefined, "not json"]) {
         const supervisor = await fakeSupervisor();
         const relay = startRelay([supervisor.socketPath], {});
         if (body === undefined) relay.process.stdin!.end();
         else send(relay, body);
         expect(await relay.exit).toBe(1);
         expect(supervisor.lines()).toEqual([]);
      }
   });

   it("exits non-zero with no socket argument", async () => {
      const relay = startRelay([], {});
      send(relay, REQUEST);
      expect(await relay.exit).toBe(1);
   });

   it("documents the frames it writes, and no frame it does not", () => {
      const doc = fs.readFileSync(DOC, "utf8");
      expect(doc).toContain(CANCEL_FRAME);
      expect(doc).toContain(
         '{"type":"env","v":1,"env":{"DLT_SECRET_0":"<value>"}}',
      );
      expect(doc).not.toContain('"type":"done"');
      expect(doc).not.toContain("nonce");
   });
});
