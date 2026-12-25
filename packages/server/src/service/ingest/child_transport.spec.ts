// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
   spyOn,
} from "bun:test";
import fs from "fs";
import fsp from "fs/promises";
import os from "os";
import path from "path";
import { logger } from "../../logger";
import { settings } from "../../settings";
import { installSettings, dltFlags } from "../../test_helpers/settings_env";
import { mentions } from "../../test_helpers/log_lines";
import {
   CHILD_PROTOCOL,
   type RunEvent,
   type RunRequest,
} from "./child_protocol";
import {
   assertDltConfig,
   ChildRuns,
   killChildren,
   reopenChildRunsForTests,
   runChild,
   type ChildOutcome,
} from "./child_transport";
import { AS_OF, PROTOCOL, wholeStream } from "./testdata/child_support";
import {
   createRunDirs,
   claimStagedObject,
   emptyStaging,
   prepareWorkDir,
   StagedObjectError,
   WorkDirUnsafeError,
   type RunDirs,
} from "./work_dir";

const TESTDATA = path.join(__dirname, "testdata");
const fixture = (name: string) => path.join(TESTDATA, `${name}.ts`);

let scratch: string;
let restore: () => void = () => undefined;
const cleanups: Array<() => void> = [];

beforeAll(() => {
   scratch = fs.mkdtempSync(path.join(os.tmpdir(), "ingest-child-"));
});
// Shutdown in another spec file latches the process-wide gate closed.
beforeEach(() => reopenChildRunsForTests());
afterEach(() => {
   restore();
   restore = () => undefined;
   for (const cleanup of cleanups.splice(0)) cleanup();
});
afterAll(() => {
   fs.rmSync(scratch, { recursive: true, force: true });
});

const workDir = () => path.join(scratch, "work");

/** Installs `dlt.command`, one flag per element, and a work directory under the scratch one. */
function useCommand(...argv: string[]): void {
   restore = installSettings({
      argv: dltFlags({ command: argv, workDir: workDir() }),
   }).restore;
}

/** Installs a work directory and no command. */
function useNoCommand(): void {
   restore = installSettings({
      argv: dltFlags({ workDir: workDir() }),
   }).restore;
}

/** A real run's directories, as the caller of runChild makes them. */
async function dirsFor(): Promise<RunDirs> {
   return (await createRunDirs("run-1", 1))[0];
}
/** Runs `source` as the child's script, from a file: a flag splits its value on commas. */
let inlineScripts = 0;
function useScript(source: string): void {
   const file = path.join(scratch, `inline-${(inlineScripts += 1)}.js`);
   fs.writeFileSync(file, source);
   useCommand(process.execPath, file);
}
/** A run that did what it was asked: its one stream planned and complete. */
const WHOLE_RUN = [
   PROTOCOL,
   ...wholeStream("orders"),
   { type: "finished", outcome: "done" },
];
const ndjson = (events: readonly unknown[]) =>
   events.map((event) => `${JSON.stringify(event)}\n`).join("");
/** A child that reads its request, writes `events` after its first line, and exits. */
const useEvents = (events: readonly unknown[]) =>
   useScript(
      `require("fs").readFileSync(0); process.stdout.write(${JSON.stringify(ndjson([PROTOCOL, ...events]))});`,
   );
const useFixture = (name: string, ...args: string[]) =>
   useCommand(process.execPath, fixture(name), ...args);

function inputFor(overrides: Partial<RunRequest> = {}): RunRequest {
   return {
      runId: "run-1",
      asOf: AS_OF,
      protocol: CHILD_PROTOCOL,
      network: "any",
      source: "builtin:charges",
      settings: {},
      secrets: { api_key: "SEKRET-VALUE" },
      staging: { maxBytes: 1 << 30 },
      streams: [
         {
            name: "orders",
            type: [
               { name: "id", type: "number" },
               { name: "updated_at", type: "timestamp" },
            ],
            cursorType: "timestamp",
            boundary: null,
         },
      ],
      ...overrides,
   };
}

interface Run {
   outcome: ChildOutcome;
   events: RunEvent[];
   ms: number;
   dirs: RunDirs;
}

async function run(
   input: RunRequest = inputFor(),
   options: { signal?: AbortSignal; graceMs?: number } = {},
): Promise<Run> {
   const events: RunEvent[] = [];
   const started = Date.now();
   const dirs = await dirsFor();
   const outcome = await runChild(input, dirs, {
      signal: options.signal ?? new AbortController().signal,
      graceMs: options.graceMs,
      onEvent: async (event) => {
         events.push(event);
      },
   });
   return { outcome, events, ms: Date.now() - started, dirs };
}

function alive(pid: number): boolean {
   try {
      process.kill(pid, 0);
      return true;
   } catch {
      return false;
   }
}

/** A killed process lingers as a zombie until it is reaped, so give it a bounded while to be gone. */
async function expectDead(pid: string | number): Promise<void> {
   const deadline = Date.now() + 5_000;
   while (alive(Number(pid)) && Date.now() < deadline) await Bun.sleep(20);
   expect(alive(Number(pid))).toBe(false);
}

/** Waits for `file` to hold at least `lines` lines; the child writes it as it starts. */
async function lines(file: string, count = 1): Promise<string[]> {
   const deadline = Date.now() + 20_000;
   for (;;) {
      const text = fs.existsSync(file) ? fs.readFileSync(file, "utf8") : "";
      const found = text.split(/\r?\n/).filter(Boolean);
      if (found.length >= count) return found;
      if (Date.now() > deadline)
         throw new Error(`no ${count} lines in ${file}`);
      await Bun.sleep(25);
   }
}

const scratchFile = (name: string) => path.join(scratch, name);

describe("runChild over a command", () => {
   it("runs a good child: started, planned, range_complete, finished", async () => {
      useFixture("child_good");
      const { outcome, events } = await run();
      expect(outcome).toEqual({ kind: "done" });
      expect(events.map((event) => event.type)).toEqual([
         "planned",
         "range_complete",
         "finished",
      ]);
      expect(events[0]).toMatchObject({
         stream: "orders",
         cursor: "id",
         key: ["id"],
      });
      // The child's unknown field is dropped.
      expect(events[0]).not.toHaveProperty("future_field");
   });

   it("is unavailable when no dlt.command is set", async () => {
      useNoCommand();
      expect((await run()).outcome).toEqual({ kind: "unavailable" });
   });

   it("is unavailable for a missing executable, and no log line carries its argv", async () => {
      const spies = (["debug", "info", "warn", "error"] as const).map((level) =>
         spyOn(logger, level),
      );
      try {
         useCommand("/no/such/dir/ARGV-MARKER-bin", "--token=ARGV-MARKER-arg");
         const { outcome } = await run();
         expect(outcome).toEqual({ kind: "unavailable" });
         for (const spy of spies) {
            expect(mentions(spy.mock.calls as unknown[][], "ARGV-MARKER")).toBe(
               false,
            );
            expect(mentions(spy.mock.calls as unknown[][], "SEKRET")).toBe(
               false,
            );
         }
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
   });

   it("logs a child's non-zero exit or signal once, by code or signal name only, and a clean exit not at all", async () => {
      const warn = spyOn(logger, "warn");
      const logged = () =>
         (warn.mock.calls as unknown[][]).filter(
            ([message]) => message === "A sync's child did not exit cleanly",
         );
      try {
         for (const [script, detail] of [
            ["process.exit(3)", { code: 3 }],
            ["process.kill(process.pid, 'SIGKILL')", { signal: "SIGKILL" }],
            ["process.stdout.write('ARGV-MARKER secret text')", undefined],
         ] as const) {
            warn.mockClear();
            useScript(script);
            await run();
            if (detail === undefined) expect(logged()).toEqual([]);
            else
               expect(logged()).toEqual([
                  ["A sync's child did not exit cleanly", detail],
               ]);
            restore();
         }
      } finally {
         warn.mockRestore();
      }
   });

   it("is unavailable for a command that is no program: not executable, or in no format the system runs", async () => {
      for (const [name, mode] of [
         ["not-executable", 0o600],
         ["not-a-program", 0o700],
      ] as const) {
         const file = path.join(scratch, name);
         fs.writeFileSync(file, "\0\0 no program\n", { mode });
         useCommand(file);
         expect((await run()).outcome).toEqual({ kind: "unavailable" });
         restore();
      }
   });

   it("is lost when a child that started ends with no line, whatever its exit: nothing says the setup is bad", async () => {
      for (const script of [
         "",
         "process.exit(3)",
         "process.kill(process.pid, 'SIGKILL')",
         "process.stdout.write('no newline')",
      ]) {
         useScript(script);
         const { outcome, events } = await run();
         expect([script, outcome]).toEqual([script, { kind: "lost" }]);
         expect(events).toEqual([]);
         restore();
      }
   });

   it("is lost when the relay finds no supervisor, which may only not be up yet", async () => {
      useCommand(
         process.execPath,
         path.join(__dirname, "dlt_relay.ts"),
         scratchFile("no-supervisor.sock"),
      );
      expect((await run()).outcome).toEqual({ kind: "lost" });
   });

   it("is unavailable when the first line is not the protocol line", async () => {
      for (const mode of ["no-protocol", "bad-json-first"]) {
         useFixture("child_liar", mode);
         const { outcome, events } = await run();
         expect(outcome).toEqual({ kind: "unavailable" });
         expect(events).toEqual([]);
         restore();
      }
   });

   it("fails ingest-child-protocol-mismatch when the child names another protocol version", async () => {
      useFixture("child_liar", "wrong-protocol");
      const { outcome, events } = await run();
      expect(outcome).toEqual({
         kind: "failed",
         code: "ingest-child-protocol-mismatch",
      });
      expect(events).toEqual([]);
   });

   it("is lost when the child exits mid-range, with the events it sent", async () => {
      useFixture("child_mid_range");
      const { outcome, events } = await run();
      expect(outcome).toEqual({ kind: "lost" });
      expect(events.map((event) => event.type)).toEqual(["planned"]);
   });

   it("kills what an exited child left in its group, so a helper holding stdout cannot hang the run", async () => {
      const pids = scratchFile("orphan.pids");
      useFixture("child_orphan", `--pids=${pids}`);
      const { outcome } = await run(inputFor(), { graceMs: 60_000 });
      expect(outcome).toEqual({ kind: "lost" });
      const [helper] = await lines(pids);
      await expectDead(helper);
   });

   it("ends a child that reports `done` and stays, with its stdout open: the run keeps its outcome and the child is killed", async () => {
      const pids = scratchFile("stays.pids");
      useScript(
         `require("fs").writeFileSync(${JSON.stringify(pids)}, process.pid + "\\n"); process.stdout.write(${JSON.stringify(ndjson(WHOLE_RUN))}); setInterval(() => undefined, 1 << 30);`,
      );
      const controller = new AbortController();
      const running = run(inputFor(), {
         signal: controller.signal,
         graceMs: 400,
      });
      const [pid] = await lines(pids);
      const result = await Promise.race([
         running,
         Bun.sleep(4_000).then(() => "hung" as const),
      ]);
      controller.abort();
      expect(result).not.toBe("hung");
      expect((result as Run).outcome).toEqual({ kind: "done" });
      await expectDead(pid);
   });

   describe("a helper in another session that holds the child's stdout", () => {
      /** Outcome, or "hung" if the run is still pending after `ms`. */
      async function settle(
         running: Promise<Run>,
         ms: number,
      ): Promise<Run | "hung"> {
         return Promise.race([
            running,
            Bun.sleep(ms).then(() => "hung" as const),
         ]);
      }
      const killHelper = (pids: string) => () => {
         for (const pid of fs
            .readFileSync(pids, "utf8")
            .split(/\r?\n/)
            .filter(Boolean)) {
            try {
               process.kill(Number(pid), "SIGKILL");
            } catch {
               // Already gone.
            }
         }
      };

      it("does not hang the run after done", async () => {
         const pids = scratchFile("setsid-done.pids");
         useFixture("child_setsid", `--pids=${pids}`, "--mode=done");
         cleanups.push(killHelper(pids));
         const result = await settle(run(inputFor(), { graceMs: 400 }), 8_000);
         expect(result).not.toBe("hung");
         expect((result as Run).outcome).toEqual({ kind: "done" });
      });

      it("does not hang the run after the child exits without a `finished` line", async () => {
         const pids = scratchFile("setsid-lost.pids");
         useFixture("child_setsid", `--pids=${pids}`, "--mode=lost");
         cleanups.push(killHelper(pids));
         const result = await settle(run(inputFor(), { graceMs: 400 }), 4_000);
         expect(result).not.toBe("hung");
         expect((result as Run).outcome).toEqual({ kind: "lost" });
      });

      it("does not hang the run after a cancel", async () => {
         const pids = scratchFile("setsid-idle.pids");
         useFixture("child_setsid", `--pids=${pids}`, "--mode=idle");
         cleanups.push(killHelper(pids));
         const controller = new AbortController();
         const running = run(inputFor(), {
            signal: controller.signal,
            graceMs: 400,
         });
         await lines(pids);
         await Bun.sleep(300);
         controller.abort();
         const result = await settle(running, 8_000);
         expect(result).not.toBe("hung");
         expect((result as Run).outcome.kind).toBe("lost");
      });
   });

   it("ends a child that sends a line over 1 MiB: lost, and the child is killed", async () => {
      const pids = scratchFile("line.pids");
      useFixture("child_flooder", `--pids=${pids}`, "--shape=line");
      const { outcome } = await run();
      expect(outcome).toEqual({ kind: "lost" });
      const [pid] = await lines(pids);
      await expectDead(pid);
   });

   it("ends a child that floods with no newline: lost, and the child is killed", async () => {
      const pids = scratchFile("flood.pids");
      useFixture("child_flooder", `--pids=${pids}`);
      const { outcome } = await run();
      expect(outcome).toEqual({ kind: "lost" });
      const [pid] = await lines(pids);
      await expectDead(pid);
   });

   it("fails a line that is not one JSON object with a known type pipeline-protocol-error, and a bad code lost; a planned that breaks the protocol, an undeclared cursor, key or stream: ingest-plan-rejected", async () => {
      for (const [mode, expected] of [
         ["unknown-event", { kind: "failed", code: "pipeline-protocol-error" }],
         ["bad-json", { kind: "failed", code: "pipeline-protocol-error" }],
         ["no-type", { kind: "failed", code: "pipeline-protocol-error" }],
         ["bad-code", { kind: "lost" }],
         ["message-on-stream-failed", { kind: "lost" }],
         ["message-on-finished", { kind: "lost" }],
         [
            "message-on-planned",
            { kind: "failed", code: "ingest-plan-rejected", stream: "orders" },
         ],
         ["bad-code-failed", { kind: "lost" }],
         [
            "undeclared-cursor",
            { kind: "failed", code: "ingest-plan-rejected", stream: "orders" },
         ],
         [
            "undeclared-key",
            { kind: "failed", code: "ingest-plan-rejected", stream: "orders" },
         ],
         ["unknown-stream", { kind: "failed", code: "ingest-plan-rejected" }],
      ] as const) {
         useFixture("child_liar", mode);
         const { outcome, events } = await run();
         expect([mode, outcome]).toEqual([mode, expected]);
         expect(events).toEqual([]);
         restore();
      }
   });

   it("ignores unknown fields", async () => {
      useFixture("child_liar", "extra-fields");
      const { outcome, events } = await run();
      expect(outcome).toEqual({ kind: "done" });
      expect(events).toEqual([
         {
            type: "planned",
            stream: "orders",
            mode: "merge",
            cursor: "updated_at",
            key: ["id"],
            ranges: [
               {
                  range: 0,
                  from: null,
                  to: AS_OF,
               },
            ],
         },
         {
            type: "range_complete",
            stream: "orders",
            range: 0,
            from: null,
            to: AS_OF,
            objects: [],
         },
         { type: "finished", outcome: "done" },
      ]);
   });

   it("maps a child's codes onto ingest-* codes with the host's own message", async () => {
      useFixture("child_liar", "mapped-codes");
      const { outcome, events } = await run();
      expect(outcome).toEqual({
         kind: "failed",
         code: "ingest-stream-unknown",
      });
      expect(events.map((event) => event.type)).toEqual([
         "stream_failed",
         "stream_failed",
         "stream_failed",
         "finished",
      ]);
      expect(events.map((event) => (event as { code?: string }).code)).toEqual([
         "ingest-credential-rejected",
         "ingest-source-error",
         "ingest-type-mismatch",
         "ingest-stream-unknown",
      ]);
      const text = JSON.stringify(events);
      for (const leaked of ["alice", "bob", "secret-value", "free text"]) {
         expect(text).not.toContain(leaked);
      }
   });

   it("drops a final line with no newline, so a child that never finished it is lost", async () => {
      useFixture("child_liar", "no-final-newline");
      const { outcome, events } = await run();
      expect(outcome).toEqual({ kind: "lost" });
      expect(events).toEqual([]);
   });

   it("keeps the lines a child sent before it exited however long onEvent takes", async () => {
      useFixture("child_paced");
      const events: string[] = [];
      const outcome = await runChild(inputFor(), await dirsFor(), {
         signal: new AbortController().signal,
         graceMs: 500,
         onEvent: async (event) => {
            events.push(event.type);
            // Longer than the grace, with the child already gone and `done` buffered.
            if (event.type === "planned") await Bun.sleep(1_500);
         },
      });
      expect(outcome).toEqual({ kind: "done" });
      expect(events).toEqual(["planned", "range_complete", "finished"]);
   });

   it("neither forwards nor judges what follows the terminal event", async () => {
      const warn = spyOn(logger, "warn");
      try {
         useFixture("child_liar", "after-done");
         const { outcome, events } = await run();
         expect(outcome).toEqual({ kind: "done" });
         expect(events.map((event) => event.type)).toEqual([
            "planned",
            "range_complete",
            "finished",
         ]);
         expect(warn).not.toHaveBeenCalled();
      } finally {
         warn.mockRestore();
      }
   });

   it("hands the child only the allowlisted environment, and its input on one line", async () => {
      const out = scratchFile("env.json");
      useScript(
         `const l=require("fs");let b="";process.stdin.on("data",d=>{b+=d;if(b.includes("\\n")){l.writeFileSync(${JSON.stringify(out)},JSON.stringify({env:process.env,input:b}));process.stdout.write(${JSON.stringify(ndjson(WHOLE_RUN))});}});`,
      );
      const allowed = {
         PATH: process.env.PATH ?? "/usr/bin",
         HOME: "/home/fixture",
         LANG: "C.UTF-8",
         LC_ALL: "C.UTF-8",
         TMPDIR: scratch,
         UV_CACHE_DIR: "/cache/uv",
         XDG_CACHE_HOME: "/cache/xdg",
         HTTP_PROXY: "http://proxy.example:1",
         HTTPS_PROXY: "http://proxy.example:2",
         NO_PROXY: "internal.example",
         SSL_CERT_FILE: "/certs/one.pem",
         REQUESTS_CA_BUNDLE: "/certs/all.pem",
      };
      const set: Record<string, string> = {
         ...allowed,
         PUBLISHER_TEST_LEAK: "leaked",
         // A source the child imports must come from a package it is installed in, never from a directory Publisher's own environment names.
         PYTHONPATH: "/ops/sources",
      };
      const previous = Object.keys(set).map(
         (name) => [name, process.env[name]] as const,
      );
      Object.assign(process.env, set);
      let dirs: RunDirs;
      try {
         const done = await run();
         expect(done.outcome).toEqual({ kind: "done" });
         dirs = done.dirs;
      } finally {
         for (const [name, value] of previous) {
            if (value === undefined) delete process.env[name];
            else process.env[name] = value;
         }
      }
      const seen = JSON.parse(fs.readFileSync(out, "utf8"));
      expect(seen.env).toEqual({ ...allowed, DLT_SECRET_0: "SEKRET-VALUE" });
      expect(seen.input.indexOf("\n")).toBe(seen.input.length - 1);
      expect(JSON.parse(seen.input)).toMatchObject({
         runId: "run-1",
         protocol: 3,
         secrets: { api_key: "DLT_SECRET_0" },
         staging: { dir: dirs.staging, maxBytes: 1 << 30 },
      });
   });

   it("writes the request as one line and closes stdin, so the child sees EOF at once", async () => {
      const dump = scratchFile("eof.json");
      useFixture("child_env", `--dump=${dump}`);
      expect((await run()).outcome).toEqual({ kind: "done" });
      expect(JSON.parse(fs.readFileSync(dump, "utf8")).eof).toBe(true);
   });

   it("sets each secret in the child's environment under a reserved name the request carries, and never puts a value on stdin", async () => {
      const dump = scratchFile("secrets.json");
      useFixture("child_env", `--dump=${dump}`);
      const { outcome } = await run(
         inputFor({ secrets: { token: "TOK-1", api_key: "SEKRET-VALUE" } }),
      );
      expect(outcome).toEqual({ kind: "done" });
      const seen = JSON.parse(fs.readFileSync(dump, "utf8"));
      expect(JSON.parse(seen.line).secrets).toEqual({
         api_key: "DLT_SECRET_0",
         token: "DLT_SECRET_1",
      });
      expect(seen.env.DLT_SECRET_0).toBe("SEKRET-VALUE");
      expect(seen.env.DLT_SECRET_1).toBe("TOK-1");
      expect(seen.line).not.toContain("SEKRET-VALUE");
      expect(seen.line).not.toContain("TOK-1");
   });

   it("hands a secret named like a cloud credential to the child only as a numbered variable, and keeps the host's own out", async () => {
      const dump = scratchFile("aws-named.json");
      useFixture("child_env", `--dump=${dump}`);
      const hostValue = process.env.AWS_ACCESS_KEY_ID;
      process.env.AWS_ACCESS_KEY_ID = "HOST-AKIA-VALUE";
      try {
         const { outcome } = await run(
            inputFor({ secrets: { AWS_ACCESS_KEY_ID: "SYNC-AKIA-VALUE" } }),
         );
         expect(outcome).toEqual({ kind: "done" });
      } finally {
         if (hostValue === undefined) delete process.env.AWS_ACCESS_KEY_ID;
         else process.env.AWS_ACCESS_KEY_ID = hostValue;
      }
      const seen = JSON.parse(fs.readFileSync(dump, "utf8"));
      expect(seen.env.AWS_ACCESS_KEY_ID).toBeUndefined();
      expect(seen.env.DLT_SECRET_0).toBe("SYNC-AKIA-VALUE");
      expect(JSON.parse(seen.line).secrets).toEqual({
         AWS_ACCESS_KEY_ID: "DLT_SECRET_0",
      });
      expect(seen.line).not.toContain("SYNC-AKIA-VALUE");
      expect(seen.line).not.toContain("HOST-AKIA-VALUE");
   });

   it("fails an old child, which speaks protocol 1 and would take a secret's name for its value, as unavailable and never as a rejected credential", async () => {
      useFixture("child_legacy");
      const { outcome, events } = await run();
      expect(outcome).toEqual({ kind: "unavailable" });
      expect(events).toEqual([]);
   });

   it.each(["any", "public"] as const)(
      "tells the child the request's network, %s",
      async (network) => {
         const out = scratchFile(`network-${network}.json`);
         useScript(
            `const l=require("fs");let b="";process.stdin.on("data",d=>{b+=d;if(b.includes("\\n")){l.writeFileSync(${JSON.stringify(out)},b);process.stdout.write(${JSON.stringify(ndjson(WHOLE_RUN))});}});`,
         );
         const { outcome } = await run(inputFor({ network }));
         expect(outcome).toEqual({ kind: "done" });
         expect(JSON.parse(fs.readFileSync(out, "utf8")).network).toBe(network);
      },
   );

   it("keeps a child's detail out of every event and writes it, redacted, to the debug log only", async () => {
      const debug = spyOn(logger, "debug");
      try {
         useFixture("child_liar", "mapped-codes");
         const { events } = await run(
            inputFor({ secrets: { api_key: "free text" } }),
         );
         const text = JSON.stringify(events);
         for (const leaked of ["alice", "bob", "secret-value", "free text"]) {
            expect(text).not.toContain(leaked);
         }
         const logged = JSON.stringify(debug.mock.calls);
         expect(logged).toContain("alice@example.com");
         expect(logged).not.toContain("free text");
      } finally {
         debug.mockRestore();
      }
   });

   it("loses a run whose event holds a secret value the host set in a field the grammar accepts, and forwards none of it", async () => {
      useFixture("child_liar", "secret-in-field");
      const { outcome, events } = await run();
      expect(outcome).toEqual({ kind: "lost" });
      expect(JSON.stringify(events)).not.toContain("SEKRET-VALUE");
   });

   it.each([
      [
         "a username beside a password, which the staging path holds",
         { type: "http_basic" },
         { username: "work", password: "SEKRET-VALUE" },
      ],
      [
         "a clientId that a bound's digits hold",
         { type: "oauth2_client_credentials" },
         { clientId: "2024", clientSecret: "SEKRET-VALUE" },
      ],
   ] as const)(
      "takes a name for no secret: %s",
      async (_what, auth, secrets) => {
         useFixture("child_good");
         const { outcome, events } = await run(
            inputFor({
               credential: { hosts: ["api.example.com"], auth },
               secrets,
            }),
         );
         const [complete] = events.filter((e) => e.type === "range_complete");
         expect(complete.objects[0].path).toContain("/work/");
         expect(outcome).toEqual({ kind: "done" });
      },
   );

   it.each([
      ["with no password", { username: "work" }],
      ["beside an empty one", { username: "work", password: "" }],
   ] as const)(
      "takes a username %s for the secret it is",
      async (_what, secrets) => {
         useFixture("child_good");
         const { outcome } = await run(
            inputFor({
               credential: {
                  hosts: ["api.example.com"],
                  auth: { type: "http_basic" },
               },
               secrets,
            }),
         );
         expect(outcome).toEqual({ kind: "lost" });
      },
   );

   it("never logs a secret on any path", async () => {
      const spies = (["debug", "info", "warn", "error"] as const).map((level) =>
         spyOn(logger, level),
      );
      try {
         for (const mode of [
            "mapped-codes",
            "bad-code",
            "no-protocol",
            "secret-in-field",
         ]) {
            useFixture("child_liar", mode);
            await run();
            restore();
         }
         for (const spy of spies) {
            expect(mentions(spy.mock.calls as unknown[][], "SEKRET")).toBe(
               false,
            );
         }
      } finally {
         for (const spy of spies) spy.mockRestore();
      }
   });
});

describe("what a child that reports done must have done", () => {
   const DAYS = [1, 2, 3, 4].map((day) => `2024-01-0${day}T00:00:00Z`);
   const range = (at: number, over: Record<string, unknown> = {}) => ({
      range: at,
      from: at === 0 ? null : DAYS[at],
      to: DAYS[at + 1],
      ...over,
   });
   const plan = (...ranges: unknown[]) => ({
      ...wholeStream("orders")[0],
      ranges,
   });
   const complete = (of: Record<string, unknown>) => ({
      type: "range_complete",
      stream: "orders",
      objects: [],
      ...of,
   });
   const failed = {
      type: "stream_failed",
      stream: "orders",
      range: 1,
      code: "source-error",
   };
   const done = { type: "finished", outcome: "done" };
   /** A request whose `asOf` is where the first plan ends, so a case is refused only for what it names. */
   const askedFor = (events: ReadonlyArray<object>) => {
      const plan = events.find((event) => "ranges" in event) as
         | { ranges: Array<{ to: string }> }
         | undefined;
      return inputFor({ asOf: plan?.ranges.at(-1)?.to ?? AS_OF });
   };

   it.each([
      ["nothing was planned", [], []],
      ["nothing was sent", [plan(range(0))], ["planned"]],
      [
         "the last range is missing",
         [plan(range(0), range(1)), complete(range(0))],
         ["planned", "range_complete"],
      ],
      [
         "a range was skipped",
         [plan(range(0), range(1)), complete(range(1)), complete(range(0))],
         ["planned"],
      ],
      [
         "a range nobody planned is complete",
         [plan(range(0)), complete(range(0)), complete(range(1))],
         ["planned", "range_complete"],
      ],
      ["a range is complete before its plan", [complete(range(0))], []],
      [
         "a range is complete over other bounds",
         [plan(range(0)), complete(range(0, { to: DAYS[2] }))],
         ["planned"],
      ],
      [
         "a range is complete from another start",
         [plan(range(0)), complete(range(0, { from: DAYS[0] }))],
         ["planned"],
      ],
      [
         "a range is complete under another number",
         [plan(range(0)), complete({ ...range(0), range: 1 })],
         ["planned"],
      ],
      [
         "a range is complete twice",
         [plan(range(0), range(1)), complete(range(0)), complete(range(0))],
         ["planned", "range_complete"],
      ],
      [
         "a stream goes on after it failed",
         [plan(range(0), range(1)), failed, complete(range(0))],
         ["planned", "stream_failed"],
      ],
   ] as const)(
      "is lost, and forwards nothing from there on, when %s",
      async (_what, events, forwarded) => {
         useEvents([...events, done]);
         const got = await run(askedFor(events));
         expect(got.outcome).toEqual({ kind: "lost" });
         expect(got.events.map((event) => event.type)).toEqual([...forwarded]);
      },
   );

   it.each([
      [
         "a stream is planned twice",
         [plan(range(0)), complete(range(0)), plan(range(0))],
         ["planned", "range_complete"],
      ],
      [
         "a range ends before it starts",
         [
            plan(
               range(0, { to: DAYS[2] }),
               range(1, { from: DAYS[2], to: DAYS[1] }),
            ),
         ],
         [],
      ],
      ["a plan leaves a gap", [plan(range(0), { ...range(2), range: 1 })], []],
      [
         "a plan's ranges are misnumbered",
         [plan(range(0), { ...range(1), range: 5 })],
         [],
      ],
   ] as const)(
      "is ingest-plan-rejected for its stream, and forwards nothing from there on, when %s",
      async (_what, events, forwarded) => {
         useEvents([...events, done]);
         const got = await run(askedFor(events));
         expect(got.outcome).toEqual({
            kind: "failed",
            code: "ingest-plan-rejected",
            stream: "orders",
         });
         expect(got.events.map((event) => event.type)).toEqual([...forwarded]);
      },
   );

   it.each([
      [
         "every planned range complete, in order",
         [plan(range(0), range(1)), complete(range(0)), complete(range(1))],
      ],
      ["an empty plan: nothing to pull", [plan()]],
      [
         "a range that starts where it ends",
         [
            plan(range(0), range(1, { to: DAYS[1] })),
            complete(range(0)),
            complete(range(1, { to: DAYS[1] })),
         ],
      ],
      [
         "a range that ends at asOf, with no lower bound",
         [
            plan(range(0, { from: null, to: "2024-06-01T00:00:00Z" })),
            complete(range(0, { from: null, to: "2024-06-01T00:00:00Z" })),
         ],
      ],
      [
         "a stream that failed with ranges left",
         [plan(range(0), range(1)), complete(range(0)), failed],
      ],
      ["a stream that failed before its plan", [{ ...failed, range: null }]],
   ] as const)("is done with %s", async (_what, events) => {
      useEvents([...events, done]);
      expect((await run(askedFor(events))).outcome).toEqual({ kind: "done" });
   });

   it.each([
      ["after", "2024-06-01T00:00:01Z"],
      ["before", "2024-05-31T23:59:59Z"],
   ])(
      "is ingest-plan-rejected when the plan ends %s asOf",
      async (_what, to) => {
         useEvents([plan(range(0, { to })), complete(range(0, { to })), done]);
         const got = await run();
         expect(got.outcome).toMatchObject({ code: "ingest-plan-rejected" });
         expect(got.events).toEqual([]);
      },
   );

   it("holds a number cursor's bounds, in unix seconds, to asOf", async () => {
      const [stream] = inputFor().streams;
      const input = inputFor({
         streams: [{ ...stream, cursorType: "number" }],
      });
      const end = Date.parse(input.asOf) / 1000;
      for (const [to, kind] of [
         [end, "done"],
         [end + 1, "failed"],
      ] as const) {
         useEvents([
            plan(range(0, { from: null, to })),
            complete({ range: 0, from: null, to }),
            done,
         ]);
         expect((await run(input)).outcome.kind).toBe(kind);
         restore();
      }
   });
});

describe("cancel", () => {
   it("signals SIGTERM on abort, and a child that exits on it is not killed", async () => {
      const eof = scratchFile("cancel.eof");
      const trace = scratchFile("cancel.trace");
      useFixture("child_hold", `--eof=${eof}`, `--trace=${trace}`);
      const controller = new AbortController();
      const running = run(inputFor(), {
         signal: controller.signal,
         graceMs: 5_000,
      });
      // The child traces after it sent its protocol line; let the host read it.
      await lines(trace);
      await Bun.sleep(200);
      controller.abort();
      const { outcome, ms } = await running;
      expect(outcome).toEqual({ kind: "lost" });
      expect(fs.readFileSync(eof, "utf8")).toBe("sigterm");
      expect(ms).toBeLessThan(5_000);
   });

   it("settles a cancelled run as cancelled when the child reports it", async () => {
      const trace = scratchFile("cancels.trace");
      useFixture("child_cancels", `--trace=${trace}`);
      const controller = new AbortController();
      const running = run(inputFor(), {
         signal: controller.signal,
         graceMs: 5_000,
      });
      await lines(trace);
      await Bun.sleep(200);
      controller.abort();
      const { outcome, events, ms } = await running;
      expect(outcome).toEqual({ kind: "cancelled" });
      expect(events).toEqual([{ type: "finished", outcome: "cancelled" }]);
      expect(ms).toBeLessThan(5_000);
   });

   it("kills a child that ignores SIGTERM, with its process group, after the grace", async () => {
      const pids = scratchFile("ignores.pids");
      useFixture("child_ignores_term", `--pids=${pids}`);
      const controller = new AbortController();
      const running = run(inputFor(), {
         signal: controller.signal,
         graceMs: 400,
      });
      const [child, helper] = await lines(pids, 2);
      expect(alive(Number(child))).toBe(true);
      await Bun.sleep(300);
      const aborted = Date.now();
      controller.abort();
      const { outcome } = await running;
      expect(Date.now() - aborted).toBeGreaterThanOrEqual(350);
      expect(outcome.kind).toBe("lost");
      await expectDead(child);
      await expectDead(helper);
   });

   it("ends a child that never sends its protocol line", async () => {
      const pids = scratchFile("silent.pids");
      useFixture("child_silent", `--pids=${pids}`);
      const controller = new AbortController();
      const running = run(inputFor(), {
         signal: controller.signal,
         graceMs: 5_000,
      });
      const [pid] = await lines(pids);
      controller.abort();
      const { outcome, ms } = await running;
      expect(outcome).toEqual({ kind: "cancelled" });
      expect(ms).toBeLessThan(5_000);
      await expectDead(pid);
   });

   it("is cancelled without spawning when already aborted", async () => {
      const trace = scratchFile("already.trace");
      useFixture("child_good", `--trace=${trace}`);
      const controller = new AbortController();
      controller.abort();
      const { outcome } = await run(inputFor(), { signal: controller.signal });
      expect(outcome).toEqual({ kind: "cancelled" });
      expect(fs.existsSync(trace)).toBe(false);
   });

   it("rejects with the error onEvent threw, one about the work directory included, and frees the gate", async () => {
      useFixture("child_good");
      for (const failure of [
         new Error("the handler broke"),
         new WorkDirUnsafeError("a claim found two file systems"),
      ]) {
         await expect(
            runChild(inputFor(), await dirsFor(), {
               signal: new AbortController().signal,
               graceMs: 400,
               onEvent: async () => {
                  throw failure;
               },
            }),
         ).rejects.toBe(failure);
      }
      expect((await run()).outcome).toEqual({ kind: "done" });
   });
});

// The host resolved the run's directories before the child started, and claims only under those.
describe("a child that swaps a staging path after it started", () => {
   for (const [what, swap] of [
      ["out/ for a link", "fs.renameSync(out, out + '-old'); link(out);"],
      [
         "the run's own directory for a link",
         "fs.renameSync(dir, dir + '-old'); fs.symlinkSync(elsewhere, dir);",
      ],
      [
         "a directory in out/ for a link",
         "fs.mkdirSync(out + '/rows'); fs.rmdirSync(out + '/rows'); link(out + '/rows');",
      ],
      [
         "the staged file for a link",
         "fs.writeFileSync(out + '/part.parquet', 'x'); fs.unlinkSync(out + '/part.parquet'); fs.symlinkSync(elsewhere + '/out/part.parquet', out + '/part.parquet');",
      ],
   ]) {
      it(`has its file refused: ${what}`, async () => {
         const elsewhere = fs.mkdtempSync(path.join(scratch, "elsewhere-"));
         const target = path.join(elsewhere, "out", "part.parquet");
         fs.mkdirSync(path.dirname(target));
         fs.writeFileSync(target, "not the child's");
         const inRows = what.startsWith("a directory");
         useScript(`
            const fs = require("fs");
            const emit = (event) => fs.writeSync(1, JSON.stringify(event) + "\\n");
            emit({ type: "started", version: ${CHILD_PROTOCOL} });
            const dir = JSON.parse(fs.readFileSync(0, "utf8")).staging.dir;
            const elsewhere = ${JSON.stringify(elsewhere)};
            const out = dir + "/out";
            const link = (at) => fs.symlinkSync(elsewhere + "/out", at);
            ${swap}
            emit(${JSON.stringify(wholeStream("orders")[0])});
            emit({
               type: "range_complete", stream: "orders", range: 0,
               from: null, to: ${JSON.stringify(AS_OF)},
               objects: [{ path: out + ${JSON.stringify(inRows ? "/rows/part.parquet" : "/part.parquet")}, rows: 1, bytes: 1 }],
            });
            emit({ type: "finished", outcome: "done" });
         `);
         const dirs = await dirsFor();
         const claims: unknown[] = [];
         await runChild(inputFor(), dirs, {
            signal: new AbortController().signal,
            onEvent: async (event) => {
               if (event.type !== "range_complete") return;
               claims.push(
                  await claimStagedObject(event.objects[0].path, dirs, {
                     maxBytes: 1 << 30,
                  }).catch((error: unknown) => error),
               );
            },
         });
         expect(claims).toHaveLength(1);
         expect(claims[0]).toBeInstanceOf(StagedObjectError);
         expect(fs.readdirSync(dirs.host)).toEqual([]);
         expect(fs.readFileSync(target, "utf8")).toBe("not the child's");
         await prepareWorkDir(Promise.resolve(true));
      });
   }
});

describe("one child at a time", () => {
   it("makes a second runChild wait for the first", async () => {
      const trace = scratchFile("gate.trace");
      useFixture("child_good", `--trace=${trace}`, "--delay=400");
      const [first, second] = await Promise.all([run(), run()]);
      expect(first.outcome).toEqual({ kind: "done" });
      expect(second.outcome).toEqual({ kind: "done" });
      const kinds = (await lines(trace, 4)).map((entry) => entry.split(" ")[0]);
      // Never two starts before an end.
      expect(kinds).toEqual(["start", "end", "start", "end"]);
   });

   it("starts the next child only after the first's events are all handled: a claim is never deferred past the gate", async () => {
      const trace = scratchFile("claims.trace");
      useFixture("child_good", `--trace=${trace}`);
      const log: string[] = [];
      const claimsSlowly = async (name: string) =>
         runChild(inputFor(), await dirsFor(), {
            signal: new AbortController().signal,
            onEvent: async (event) => {
               log.push(`${name} ${event.type}`);
               await Bun.sleep(150);
               log.push(`${name} ${event.type} handled`);
               if (event.type === "finished") {
                  // What the other child's start would show in the trace by now.
                  log.push(
                     `${name} traced ${
                        fs
                           .readFileSync(trace, "utf8")
                           .split(/\r?\n/)
                           .filter((l) => l.startsWith("start")).length
                     }`,
                  );
               }
            },
         });
      const [first, second] = await Promise.all([
         claimsSlowly("a"),
         claimsSlowly("b"),
      ]);
      expect([first.kind, second.kind]).toEqual(["done", "done"]);
      // Each saw only its own child started when it handled its last event: the other's start waited for it.
      expect(
         log.filter((l) => l.includes("traced")).map((l) => l.split(" ")[2]),
      ).toEqual(["1", "2"]);
   });

   it("empties the run's staging once the child is gone and its events are handled, and makes dlt/ and out/ again", async () => {
      useFixture("child_good");
      const dirs = await dirsFor();
      let during: string[] = [];
      const outcome = await runChild(inputFor(), dirs, {
         signal: new AbortController().signal,
         onEvent: async (event) => {
            if (event.type !== "planned") return;
            fs.writeFileSync(path.join(dirs.out, "a.parquet"), "x");
            fs.writeFileSync(path.join(dirs.staging, "stray"), "y");
            during = fs.readdirSync(dirs.out);
         },
      });
      expect(outcome).toEqual({ kind: "done" });
      expect(during).toEqual(["a.parquet"]);
      expect(fs.readdirSync(dirs.staging).sort()).toEqual(["dlt", "out"]);
      expect(fs.readdirSync(dirs.out)).toEqual([]);
   });

   it("has emptied a run's staging before the next child's first event: the emptying is in the gate", async () => {
      useFixture("child_good", "--delay=100");
      const first = await dirsFor();
      let seen: string[] | undefined;
      const [a, b] = await Promise.all([
         runChild(inputFor(), first, {
            signal: new AbortController().signal,
            onEvent: async (event) => {
               if (event.type === "finished") {
                  fs.writeFileSync(path.join(first.out, "left.parquet"), "x");
               }
            },
         }),
         runChild(inputFor(), await dirsFor(), {
            signal: new AbortController().signal,
            onEvent: async () => {
               seen ??= fs.readdirSync(first.out);
            },
         }),
      ]);
      expect([a.kind, b.kind]).toEqual(["done", "done"]);
      expect(seen).toEqual([]);
   });

   it("keeps the outcome of a run whose staging cannot be emptied, refuses the next in the gate with no child, and runs again once a retry clears it", async () => {
      const trace = scratchFile("closed.trace");
      useFixture("child_good", `--trace=${trace}`);
      const starts = () =>
         fs
            .readFileSync(trace, "utf8")
            .split(/\r?\n/)
            .filter((l) => l.startsWith("start")).length;
      const stuck = await dirsFor();
      const locked = path.join(stuck.out, "locked");
      fs.mkdirSync(locked);
      fs.writeFileSync(path.join(locked, "f"), "x");
      fs.chmodSync(locked, 0o500);
      const send = (dirs: RunDirs) =>
         runChild(inputFor(), dirs, {
            signal: new AbortController().signal,
            onEvent: async () => undefined,
         });
      try {
         expect(await send(stuck)).toEqual({ kind: "done" });
         // Retryable: what the first child left may be cleared by then.
         expect(await send(await dirsFor())).toEqual({
            kind: "failed",
            code: "ingest-staging-unreadable",
         });
         expect(starts()).toBe(1);
      } finally {
         fs.chmodSync(locked, 0o700);
      }
      expect((await run()).outcome).toEqual({ kind: "done" });
      expect(starts()).toBe(2);
      expect(fs.readdirSync(stuck.out)).toEqual([]);
   });

   it("is unavailable, logged with its code and with no child, while the work directory is not safe", async () => {
      const trace = scratchFile("unsafe.trace");
      useFixture("child_good", `--trace=${trace}`);
      const dirs = await dirsFor();
      const host = path.dirname(dirs.host);
      const warn = spyOn(logger, "warn");
      const send = () =>
         runChild(inputFor(), dirs, {
            signal: new AbortController().signal,
            onEvent: async () => undefined,
         });
      fs.chmodSync(host, 0o755);
      try {
         await prepareWorkDir(Promise.resolve(true));
         warn.mockClear();
         expect(await send()).toEqual({ kind: "unavailable" });
         expect(
            warn.mock.calls.some((args) =>
               mentions(args, "ingest-child-unavailable"),
            ),
         ).toBe(true);
         expect(fs.existsSync(trace)).toBe(false);
      } finally {
         warn.mockRestore();
         fs.chmodSync(host, 0o700);
      }
      expect(await send()).toEqual({ kind: "done" });
   });

   it("lets the server's timers run while a child writes without a pause, so a cancel stops it", async () => {
      useScript(`
         const fs = require("fs");
         fs.readFileSync(0);
         fs.writeSync(1, ${JSON.stringify(ndjson([PROTOCOL]))});
         const flood = Buffer.from('{"type":"progress"}\\n'.repeat(3000));
         for (;;) {
            try { fs.writeSync(1, flood); }
            catch (error) { if (error.code !== "EAGAIN") process.exit(0); }
         }
      `);
      const cancel = new AbortController();
      const started = Date.now();
      setTimeout(() => cancel.abort(), 300);
      const dirs = await dirsFor();
      let events = 0;
      const outcome = await runChild(inputFor(), dirs, {
         signal: cancel.signal,
         graceMs: 200,
         onEvent: async () => {
            events += 1;
            // Ends the test, not the server, if timers never run.
            if (Date.now() - started > 8000) throw new Error("starved");
         },
      });
      expect(outcome).toEqual({ kind: "lost" });
      expect(events).toBeGreaterThan(3000);
   }, 20_000);

   it("reports a second `started` as a broken protocol, with the reason and none of the child's text", async () => {
      const warn = spyOn(logger, "warn");
      try {
         useEvents([PROTOCOL]);
         expect((await run()).outcome).toEqual({ kind: "lost" });
         expect(
            warn.mock.calls.some((args) =>
               mentions(args, "sent `started` twice"),
            ),
         ).toBe(true);
      } finally {
         warn.mockRestore();
      }
   });

   it("empties staging when the caller's onEvent throws, and rethrows it", async () => {
      useFixture("child_good");
      const dirs = await dirsFor();
      fs.writeFileSync(path.join(dirs.out, "left.parquet"), "x");
      const boom = new Error("the caller's own");
      await expect(
         runChild(inputFor(), dirs, {
            signal: new AbortController().signal,
            onEvent: async () => {
               throw boom;
            },
         }),
      ).rejects.toBe(boom);
      expect(fs.readdirSync(dirs.out)).toEqual([]);
   });

   it.skipIf(process.platform === "win32")(
      "survives a spawn with no descriptors left: the run is lost, not a bad setup, and the server stays up",
      async () => {
         const script = path.join(scratch, "no-descriptors.ts");
         fs.writeFileSync(
            script,
            `
            import fs from "fs";
            const { installSettings, dltFlags } = await import(${JSON.stringify(path.join(__dirname, "../../test_helpers/settings_env"))});
            const { runChild } = await import(${JSON.stringify(path.join(__dirname, "child_transport"))});
            const { createRunDirs } = await import(${JSON.stringify(path.join(__dirname, "work_dir"))});
            // Not at the top level, where Bun prints an uncaught error and carries on.
            async function main() {
            installSettings({ argv: dltFlags({ command: ["/bin/true"], workDir: process.argv[2] }) });
            const run = async () => {
               const [dirs] = await createRunDirs("run-1", 1);
               return () => runChild(${JSON.stringify(inputFor())}, dirs, {
                  signal: new AbortController().signal,
                  onEvent: async () => undefined,
               }).then((o) => o.kind, (e) => e.code);
            };
            const [first, second] = [await run(), await run()];
            const held = [];
            try { for (;;) held.push(fs.openSync("/dev/null", "r")); } catch {}
            for (let i = 0; i < Number(process.argv[3]); i += 1) fs.closeSync(held.pop());
            const starved = await first();
            for (const fd of held) fs.closeSync(fd);
            // A child that says nothing is \`lost\` too, but only if the work directory opened again.
            fs.writeSync(1, "RESULT " + starved + " " + (await second()) + "\\n");
            process.exit(0);
            }
            void main();
            `,
         );
         for (const free of [0, 3, 4]) {
            const child = Bun.spawnSync({
               cmd: [
                  "sh",
                  "-c",
                  'ulimit -n 256; exec "$0" "$@"',
                  process.execPath,
                  script,
                  path.join(scratch, `no-descriptors-${free}`),
                  String(free),
               ],
               env: { ...process.env, NODE_ENV: "test" },
            });
            expect([
               child.exitCode,
               /RESULT .*/.exec(child.stdout.toString())?.[0],
            ]).toEqual([0, "RESULT lost lost"]);
         }
      },
      60_000,
   );

   it("frees the gate of a child that closes stdout and stays alive: lost, and the child is killed after the grace", async () => {
      const pids = scratchFile("closes-stdout.pids");
      useCommand("sh", path.join(TESTDATA, "child_closes_stdout.sh"), pids);
      const { outcome, ms } = await run(inputFor(), { graceMs: 2_000 });
      expect(outcome).toEqual({ kind: "lost" });
      // One grace, not two: the grace is armed when the output ends, not after a further wait.
      expect(ms).toBeGreaterThanOrEqual(1_900);
      expect(ms).toBeLessThan(3_500);
      const [pid] = await lines(pids);
      await expectDead(pid);
      useFixture("child_good");
      expect((await run()).outcome).toEqual({ kind: "done" });
   });

   it("empties the run's staging when no command is set, and when the child cannot start", async () => {
      const options = {
         signal: new AbortController().signal,
         onEvent: async () => undefined,
      };
      const emptied = async () => {
         const dirs = await dirsFor();
         fs.writeFileSync(path.join(dirs.out, "left.parquet"), "x");
         return dirs;
      };
      useNoCommand();
      const none = await emptied();
      expect((await runChild(inputFor(), none, options)).kind).toBe(
         "unavailable",
      );
      expect(fs.readdirSync(none.out)).toEqual([]);
      restore();
      useCommand(path.join(scratch, "no-such-program"));
      const missing = await emptied();
      expect(await runChild(inputFor(), missing, options)).toEqual({
         kind: "unavailable",
      });
      expect(fs.readdirSync(missing.out)).toEqual([]);
   });

   describe("killChildren", () => {
      afterEach(() => reopenChildRunsForTests());

      it("kills the live child and turns every waiting and later run away, so no child starts during shutdown", async () => {
         const trace = scratchFile("shutdown.trace");
         useFixture("child_hold", `--trace=${trace}`);
         const holding = run(inputFor(), { graceMs: 5_000 });
         await lines(trace);
         const waiting = run(inputFor(), { graceMs: 5_000 });
         await Bun.sleep(100);
         killChildren();
         expect((await waiting).outcome).toEqual({ kind: "lost" });
         expect((await holding).outcome).toEqual({ kind: "lost" });
         expect((await run()).outcome).toEqual({ kind: "lost" });
         expect(
            fs
               .readFileSync(trace, "utf8")
               .split(/\r?\n/)
               .filter((l) => l.startsWith("start")),
         ).toHaveLength(1);
      });

      it.each([
         ["shutdown", "lost"],
         ["cancel", "cancelled"],
      ] as const)(
         "starts no child when a %s comes while a failed cleanup is retried",
         async (what, kind) => {
            const trace = scratchFile(`retry-${what}.trace`);
            useFixture("child_good", `--trace=${trace}`);
            const stuck = await dirsFor();
            const locked = path.join(stuck.out, "locked");
            fs.mkdirSync(locked);
            fs.writeFileSync(path.join(locked, "f"), "x");
            fs.chmodSync(locked, 0o500);
            await emptyStaging(stuck).catch(() => undefined);
            fs.chmodSync(locked, 0o700);
            const cancel = new AbortController();
            const warn = spyOn(logger, "warn");
            const unlink = fsp.unlink;
            const during = spyOn(fsp, "unlink").mockImplementationOnce(
               async (target) => {
                  if (what === "cancel") cancel.abort();
                  else killChildren();
                  await unlink(target);
               },
            );
            try {
               expect(
                  (await run(inputFor(), { signal: cancel.signal })).outcome,
               ).toEqual({ kind });
               expect(during).toHaveBeenCalled();
               // A cancelled child dies before it can write its trace; its exit is what shows it started.
               expect(warn).not.toHaveBeenCalled();
            } finally {
               warn.mockRestore();
               during.mockRestore();
            }
            expect(fs.existsSync(trace)).toBe(false);
         },
      );

      it("admits runs again once reopened", async () => {
         useFixture("child_good");
         killChildren();
         expect((await run()).outcome).toEqual({ kind: "lost" });
         reopenChildRunsForTests();
         expect((await run()).outcome).toEqual({ kind: "done" });
      });
   });

   it("hands the gate straight on when a waiter that gave up would have been next", async () => {
      const gate = new ChildRuns();
      const holder = new AbortController();
      const release = await gate.acquire(holder.signal);
      const quitter = new AbortController();
      const quitting = gate.acquire(quitter.signal);
      const patient = gate.acquire(new AbortController().signal);
      quitter.abort();
      expect(await quitting).toBeUndefined();
      let admitted = false;
      void patient.then(() => (admitted = true));
      await Bun.sleep(20);
      expect(admitted).toBe(false);
      release?.();
      const next = await patient;
      expect(next).toBeDefined();
      next?.();
   });

   it("lets a waiting run go when its signal aborts", async () => {
      const trace = scratchFile("waiter.trace");
      useFixture("child_hold", `--trace=${trace}`);
      const holder = new AbortController();
      const holding = run(inputFor(), {
         signal: holder.signal,
         graceMs: 2_000,
      });
      await lines(trace);
      const waiter = new AbortController();
      const waiting = run(inputFor(), { signal: waiter.signal });
      await Bun.sleep(100);
      waiter.abort();
      expect((await waiting).outcome).toEqual({ kind: "cancelled" });
      holder.abort();
      await holding;
   });
});

describe("assertDltConfig", () => {
   it("accepts no command, and a command anywhere with process groups", () => {
      restore = installSettings({}).restore;
      expect(() => assertDltConfig("win32")).not.toThrow();
      restore();
      useCommand("uv", "run");
      expect(() => assertDltConfig("linux")).not.toThrow();
      expect(() => assertDltConfig("darwin")).not.toThrow();
   });

   it("fails startup on win32 when a command is set, naming the platform", () => {
      useCommand("uv", "run");
      expect(() => assertDltConfig("win32")).toThrow(/win32/);
   });

   it("defaults dlt.workDir under the server root's publisher_data, as main_server resolves root", () => {
      restore = installSettings({}).restore;
      expect(settings.get("dlt.workDir")).toBe(
         path.join(path.resolve("."), "publisher_data", ".dlt"),
      );
      restore();
      restore = installSettings({ argv: ["--root", "elsewhere"] }).restore;
      expect(settings.get("dlt.workDir")).toBe(
         path.resolve("elsewhere", "publisher_data", ".dlt"),
      );
   });
});
