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
import { installSettings, syncFlags } from "../../test_helpers/settings_env";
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

const SHOP = `
from datetime import datetime, timedelta, timezone

import dlt

BASE = datetime(2000, 1, 2, tzinfo=timezone.utc)


@dlt.source(name="shop")
def shop(count: int = 12):
    @dlt.resource(name="orders", write_disposition="merge", primary_key="id")
    def orders(updated_at=dlt.sources.incremental("updated_at", initial_value=BASE)):
        for i in range(count):
            yield {"id": i + 1, "updated_at": BASE + timedelta(days=i * 5)}

    @dlt.resource(name="products", write_disposition="replace")
    def products():
        for i in range(3):
            yield {"sku": f"sku_{i}", "price": 1.5 + i}

    return orders, products
`;

/** `shop` as an operator's installed package, laid out as an installer leaves it, by the builder the child's own tests use. */
function installShop(site: string): void {
   const done = spawnSync(
      "python3",
      [
         "-c",
         "import sys\nfrom pathlib import Path\nfrom source_mocks.installed import install\ninstall(Path(sys.argv[1]), 'shop_dlt', '1', {'shop': sys.argv[2]}, {'shop_mod': sys.stdin.read()})",
         site,
         "shop_mod:shop",
      ],
      { cwd: path.dirname(SCRIPT), input: SHOP, encoding: "utf8" },
   );
   if (done.status !== 0) throw new Error(`install failed: ${done.stderr}`);
}

let scratch: string;
let restore: () => void = () => undefined;

beforeAll(() => {
   scratch = fs.mkdtempSync(path.join(os.tmpdir(), "ingest-dlt-"));
   installShop(path.join(scratch, "site"));
});
// Shutdown in another spec file latches the process-wide gate closed.
beforeEach(() => reopenChildRunsForTests());
afterEach(() => {
   restore();
   restore = () => undefined;
});
afterAll(() => {
   fs.rmSync(scratch, { recursive: true, force: true });
});

const stream = (name: string, fields: Array<[string, string]>) => ({
   name,
   type: fields.map(([field, type]) => ({
      name: field,
      type: type as RunInput["streams"][number]["type"][number]["type"],
   })),
   cursorType: null,
   boundary: null,
});

const orders = (over: object = {}) => ({
   ...stream("orders", [
      ["id", "number"],
      ["updated_at", "timestamptz"],
   ]),
   ...over,
});
const products = () =>
   stream("products", [
      ["sku", "string"],
      ["price", "number"],
   ]);

function inputFor(overrides: Partial<RunRequest> = {}): RunRequest {
   return {
      runId: "run-1",
      asOf: "2000-03-01T00:00:00Z",
      protocol: CHILD_PROTOCOL,
      network: "any",
      planOnly: false,
      source: "builtin:shop",
      settings: {},
      secrets: {},
      staging: { dir: "", maxBytes: 1 << 30 },
      streams: [orders(), products()],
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
      // The child finds the source through its own `PYTHONPATH`, which Publisher's environment allowlist never carries.
      argv: syncFlags({
         command: [
            "env",
            `PYTHONPATH=${path.join(scratch, "site")}`,
            "uv",
            "run",
            SCRIPT,
            "sync",
         ],
         workDir: path.join(scratch, "work"),
      }),
   }).restore;
   // The host makes the run's directories, as it does for a real run.
   const [dirs] = await createRunDirs("run-1", ["shop"]);
   const events: RunEvent[] = [];
   const staged: Staged[] = [];
   const outcome = await runChild(
      { ...input, staging: { ...input.staging, dir: dirs.staging } },
      dirs,
      {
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
      },
   );
   return { outcome, events, staged };
}

describe.skipIf(!childAvailable())("the host against the dlt child", () => {
   it("agrees on a plan-only run: planned for each stream, done, nothing staged", async () => {
      const { outcome, events } = await run(inputFor({ planOnly: true }));
      expect(outcome).toEqual({ kind: "done" });
      expect(events.map((event) => event.type)).toEqual([
         "planned",
         "planned",
         "finished",
      ]);
      const [first, second] = events;
      expect(first).toMatchObject({
         stream: "orders",
         mode: "merge",
         cursor: "updated_at",
         key: ["id"],
      });
      expect(first.type === "planned" && first.ranges).toHaveLength(8);
      expect(first.type === "planned" && first.codeVersion).toMatch(
         /^[0-9a-f]{64}$/,
      );
      expect(second).toMatchObject({
         stream: "products",
         mode: "replace",
         cursor: null,
         key: null,
      });
   });

   it("agrees on a pull: each range's objects are absolute files in staging/out with the bytes the child reported", async () => {
      const { outcome, events, staged } = await run(inputFor());
      expect(outcome).toEqual({ kind: "done" });
      const completes = events.filter(
         (event): event is Extract<RunEvent, { type: "range_complete" }> =>
            event.type === "range_complete",
      );
      expect(completes.filter((c) => c.stream === "orders")).toHaveLength(8);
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
      const rows = (name: string) =>
         completes
            .filter((c) => c.stream === name)
            .flatMap((c) => c.objects)
            .reduce((sum, object) => sum + object.rows, 0);
      expect(rows("orders")).toBe(12);
      expect(rows("products")).toBe(3);
      // The run is over: its staging is emptied for the next child.
      expect(fs.readdirSync(path.dirname(staged[0].dir)).sort()).toEqual([
         "dlt",
         "out",
      ]);
      expect(fs.readdirSync(staged[0].dir)).toEqual([]);
   });

   it("maps the child's codes to the host's: an unknown stream, a source the runner lacks, and a source that is not a built-in", async () => {
      const unknown = await run(
         inputFor({ streams: [stream("ghost", [["id", "number"]])] }),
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
      const lacking = await run(inputFor({ source: "builtin:ghost" }));
      expect(lacking.outcome).toEqual({
         kind: "failed",
         code: "ingest-source-unavailable",
      });
      restore();
      const file = await run(inputFor({ source: "shop.py:shop" }));
      expect(file.outcome).toEqual({
         kind: "failed",
         code: "ingest-config-rejected",
      });
   });
});
