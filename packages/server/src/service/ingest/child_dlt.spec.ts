// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The host's real transport (child_transport.ts) against the real dlt child (skills/dlt-sync/scripts/dlt_sync.py sync).

import {
   afterAll,
   afterEach,
   beforeAll,
   beforeEach,
   describe,
   expect,
   it,
} from "bun:test";
import { spawnSync } from "child_process";
import fs from "fs";
import os from "os";
import path from "path";
import { installSettings, dltFlags } from "../../test_helpers/settings_env";
import {
   CHILD_PROTOCOL,
   type RunEvent,
   type RunInput,
   type RunRequest,
} from "./child_protocol";
import {
   reopenChildRunsForTests,
   runChild,
   type ChildOutcome,
} from "./child_transport";
import { createRunDirs } from "./work_dir";

const SCRIPT = path.resolve(
   __dirname,
   "../../../../../skills/dlt-sync/scripts/dlt_sync.py",
);

// An empty input makes the child say `protocol` and leave, which it does only once uv has made the script's environment (dlt and pyarrow at their pins).
function childAvailable(): boolean {
   // The host's child needs process groups, which win32 lacks (assertSyncConfig refuses it too).
   if (process.platform === "win32") return false;
   const probe = spawnSync("uv", ["run", SCRIPT, "sync"], {
      input: "",
      encoding: "utf8",
      timeout: 120_000,
   });
   const started =
      !probe.error &&
      probe.status === 0 &&
      probe.stdout.startsWith('{"type":"started","version":3}');
   if (!started) {
      // CI's dlt child contract job sets this: a child that cannot start there is a failure, not a skip.
      if (process.env.DLT_CONTRACT_REQUIRED === "1") {
         throw new Error("`uv run` could not start the dlt child");
      }
      console.warn(
         "child_dlt.spec.ts is skipped: `uv run` could not start the dlt child",
      );
   }
   return started;
}

const PRODUCTS = "sku,price\nsku_0,1.5\nsku_1,2.5\nsku_2,3.5\n";
const BASE = Date.UTC(2000, 0, 2);
const DAY = 86_400_000;
/** Twelve orders, one every five days. */
const ORDERS = Array.from({ length: 12 }, (_, i) => ({
   id: i + 1,
   updated_at: new Date(BASE + i * 5 * DAY).toISOString(),
}));

/** An https server on loopback, since the built-in sources take no other scheme; the child trusts its certificate through `REQUESTS_CA_BUNDLE`. */
function serve(cert: string, key: string): ReturnType<typeof Bun.serve> {
   return Bun.serve({
      hostname: "127.0.0.1",
      port: 0,
      tls: { cert: Bun.file(cert), key: Bun.file(key) },
      fetch(request) {
         const { pathname, searchParams } = new URL(request.url);
         if (pathname === "/products.csv") {
            return new Response(PRODUCTS, {
               headers: { "Content-Type": "text/csv" },
            });
         }
         if (pathname !== "/api/orders")
            return new Response("", { status: 404 });
         if (request.headers.get("Authorization") !== `Bearer ${TOKEN}`) {
            return new Response("", { status: 401 });
         }
         const at = (name: string, absent: number) =>
            searchParams.has(name)
               ? Date.parse(searchParams.get(name)!)
               : absent;
         const [since, until] = [at("since", -Infinity), at("until", Infinity)];
         return Response.json({
            data: ORDERS.filter((order) => {
               const time = Date.parse(order.updated_at);
               return time >= since && time < until;
            }),
         });
      },
   });
}

const TOKEN = "SEKRET-TOKEN-VALUE";

let scratch: string;
let cert: string;
let server: ReturnType<typeof Bun.serve>;
let restore: () => void = () => undefined;

function startServer(): void {
   scratch = fs.mkdtempSync(path.join(os.tmpdir(), "ingest-dlt-"));
   cert = path.join(scratch, "cert.pem");
   const key = path.join(scratch, "key.pem");
   const made = spawnSync(
      "openssl",
      [
         ...["req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1"],
         ...["-keyout", key, "-out", cert, "-subj", "/CN=127.0.0.1"],
         ...["-addext", "subjectAltName=IP:127.0.0.1"],
      ],
      { encoding: "utf8" },
   );
   if (made.status !== 0) throw new Error(`openssl failed: ${made.stderr}`);
   server = serve(cert, key);
}
const stream = (name: string, fields: Array<[string, string]>) => ({
   name,
   type: fields.map(([field, type]) => ({
      name: field,
      type: type as RunInput["streams"][number]["type"][number]["type"],
   })),
   cursorType: null,
   boundary: null,
});

const products = (): Partial<RunRequest> => ({
   source: "builtin:url",
   settings: { url: `https://127.0.0.1:${server.port}/products.csv` },
   streams: [
      stream("file", [
         ["sku", "string"],
         ["price", "number"],
      ]),
   ],
});
const orders = (token = TOKEN): Partial<RunRequest> => ({
   source: "builtin:rest_api",
   settings: {
      base_url: `https://127.0.0.1:${server.port}/api`,
      path: "orders",
      data_selector: "data",
      paginator: { type: "single_page" },
      primary_key: ["id"],
      cursor: "updated_at",
      cursor_param: "since",
      cursor_end_param: "until",
   },
   credential: {
      hosts: [`127.0.0.1:${server.port}`],
      auth: { type: "bearer" },
   },
   secrets: { token },
   streams: [
      stream("rows", [
         ["id", "number"],
         ["updated_at", "timestamptz"],
      ]),
   ],
});

function inputFor(overrides: Partial<RunRequest>): RunRequest {
   return {
      runId: "run-1",
      asOf: "2000-03-01T00:00:00Z",
      protocol: CHILD_PROTOCOL,
      network: "any",
      source: "builtin:url",
      settings: {},
      secrets: {},
      staging: { maxBytes: 1 << 30 },
      streams: [],
      ...overrides,
   };
}

/** What the host saw of a staged object while the child's event was handled: the run's staging is emptied once the run is over. */
interface Staged {
   path: string;
   bytes: number;
   dir: string;
}

async function run(
   input: RunRequest,
): Promise<{ outcome: ChildOutcome; events: RunEvent[]; staged: Staged[] }> {
   restore = installSettings({
      argv: dltFlags({
         command: [
            "env",
            `REQUESTS_CA_BUNDLE=${cert}`,
            "uv",
            "run",
            SCRIPT,
            "sync",
         ],
         workDir: path.join(scratch, "work"),
      }),
   }).restore;
   // The host makes the run's directories, as it does for a real run.
   const [dirs] = await createRunDirs("run-1", ["orders"]);
   const events: RunEvent[] = [];
   const staged: Staged[] = [];
   const outcome = await runChild(input, dirs, {
      signal: new AbortController().signal,
      onEvent: async (event) => {
         events.push(event);
         if (event.type !== "range_complete") return;
         for (const object of event.objects) {
            staged.push({
               path: object.path,
               bytes: fs.statSync(object.path).size,
               dir: dirs.out,
            });
         }
      },
   });
   return { outcome, events, staged };
}

describe.skipIf(!childAvailable())("the host against the dlt child", () => {
   beforeAll(startServer);
   // Shutdown in another spec file latches the process-wide gate closed.
   beforeEach(() => reopenChildRunsForTests());
   afterEach(() => {
      restore();
      restore = () => undefined;
   });
   afterAll(async () => {
      await server.stop(true);
      fs.rmSync(scratch, { recursive: true, force: true });
   });

   const completesOf = (events: RunEvent[]) =>
      events.filter(
         (event): event is Extract<RunEvent, { type: "range_complete" }> =>
            event.type === "range_complete",
      );
   const rowsOf = (events: RunEvent[]) =>
      completesOf(events)
         .flatMap((complete) => complete.objects)
         .reduce((sum, object) => sum + object.rows, 0);

   it("agrees on a pull with a cursor: ranges from no lower bound, each one's objects absolute files in staging/out with the bytes the child reported", async () => {
      const { outcome, events, staged } = await run(inputFor(orders()));
      expect(outcome).toEqual({ kind: "done" });
      const [plan] = events;
      expect(plan).toMatchObject({
         type: "planned",
         stream: "rows",
         mode: "merge",
         cursor: "updated_at",
         key: ["id"],
      });
      const ranges = plan.type === "planned" ? plan.ranges : [];
      expect(ranges).toHaveLength(8);
      expect(ranges[0].from).toBeNull();
      expect(ranges[7].to).toBe("2000-03-01T00:00:00Z");
      const completes = completesOf(events);
      expect(
         completes.map(({ range, from, to }) => ({ range, from, to })),
      ).toEqual(ranges);
      const objects = completes.flatMap((complete) => complete.objects);
      expect(objects.length).toBeGreaterThan(0);
      expect(staged.map((seen) => seen.path)).toEqual(
         objects.map((object) => object.path),
      );
      for (const [index, object] of objects.entries()) {
         expect(path.isAbsolute(object.path)).toBe(true);
         expect(path.dirname(object.path)).toBe(staged[index].dir);
         expect(staged[index].bytes).toBe(object.bytes);
      }
      expect(rowsOf(events)).toBe(12);
      // The run is over: its staging is emptied for the next child.
      expect(fs.readdirSync(path.dirname(staged[0].dir)).sort()).toEqual([
         "dlt",
         "out",
      ]);
      expect(fs.readdirSync(staged[0].dir)).toEqual([]);
   });

   it("agrees on a replace: one range with no lower bound", async () => {
      const { outcome, events } = await run(inputFor(products()));
      expect(outcome).toEqual({ kind: "done" });
      expect(events[0]).toMatchObject({
         type: "planned",
         stream: "file",
         mode: "replace",
         cursor: null,
         key: null,
         ranges: [{ range: 0, from: null }],
      });
      expect(rowsOf(events)).toBe(3);
   });

   it("maps the child's codes to the host's: an unknown stream, a refused credential, and a source that is not a built-in", async () => {
      const unknown = await run(
         inputFor({
            ...products(),
            streams: [stream("ghost", [["id", "number"]])],
         }),
      );
      expect(unknown.outcome).toEqual({ kind: "done" });
      expect(unknown.events[0]).toEqual({
         type: "stream_failed",
         stream: "ghost",
         range: null,
         code: "ingest-stream-unknown",
         message: "The source has no such stream.",
      });
      restore();
      const refused = await run(inputFor(orders("ANOTHER-TOKEN-VALUE")));
      expect(refused.outcome).toEqual({ kind: "done" });
      expect(refused.events.at(-2)).toMatchObject({
         type: "stream_failed",
         code: "ingest-credential-rejected",
      });
      restore();
      const lacking = await run(
         inputFor({ ...products(), source: "builtin:ghost" }),
      );
      expect(lacking.outcome).toEqual({
         kind: "failed",
         code: "ingest-source-error",
      });
   });
});
