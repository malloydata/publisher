// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `freshness.fallback="refuse"` on a real server, over REST and MCP: a source,
 * a persisted view and a named query whose table can never be built answer 409
 * `SOURCE_REFUSED` (`load-table-unbuilt`) with no retry advised, and never run
 * live; the package's warnings and its materialization summary say so before a
 * query does; the access record says the query was refused. Under `live`, and
 * for what declares nothing, every query is answered as before. Under simulated
 * materialization a planned table answers, and one that can never be built is
 * refused all the same. A source with no table of its own that refines a stored one
 * is refused while that one's table is not there, and answered from it once it is; a
 * refused rollup over a live source holds the queries that aggregate its measure.
 */

import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import {
   afterAll,
   beforeAll,
   describe,
   expect,
   it,
   setDefaultTimeout,
} from "bun:test";
import {
   pollUntil,
   singlePackageConfig,
   spawnServer,
   type SpawnedServer,
   writeSourcePackage,
} from "../../harness/spawn_server";

setDefaultTimeout(240_000);

const ENV = "e";
const PKG = "held";

/**
 * `by_role`, `views -> mine` and `mine_q` read a given in what they would
 * store, so no table can hold them. `stored` is planned, and built by nothing
 * here.
 */
const model = (fallback: "refuse" | "live") => {
   const keys = `freshness.window="1h" freshness.fallback="${fallback}"`;
   return `##! experimental.givens
given: role :: string is 'a'
source: raw is duckdb.table("raw.csv")
#(materialize) ${keys}
source: by_role is raw -> { where: category = $role; group_by: category; aggregate: n is count() }
source: views is raw extend {
   measure: n is count()
   #(materialize) ${keys}
   view: mine is { where: category = $role; group_by: category; aggregate: t is amount.sum() }
}
#(materialize) ${keys}
query: mine_q is raw -> { where: category = $role; group_by: category; aggregate: m is amount.max() }
#(materialize) ${keys}
source: stored is raw extend { primary_key: id; measure: n is count() }
#(materialize) ${keys}
source: refined is stored extend { dimension: is_mine is category = $role; where: is_mine }
source: rolled is raw extend {
   where: id < 100 and now > @2020
   measure: n is count()
   #(rollup) grain=[category] ${keys}
   measure: total is amount.sum()
}
source: plain is raw extend { measure: n is count() }
`;
};

const RAW = "id,category,amount\n1,a,1\n2,a,2\n3,b,4\n";

/** `far` reaches `stored` through a file that `far.malloy` does not import. */
const THROUGH_FILES = {
   "near.malloy": `import "m.malloy"
source: near is stored extend { where: id > 1 }
`,
   "far.malloy": `import "near.malloy"
source: far is near extend { where: id < 3 }
`,
};
const FAR = "run: far -> { aggregate: n }";

/** Each query that calls what can never be built, and its live rows. */
const NEVER_BUILT: [query: string, rows: unknown][] = [
   ["run: by_role -> { group_by: category, n }", [{ category: "a", n: 2 }]],
   ["run: views -> mine", [{ category: "a", t: 3 }]],
   ["run: mine_q", [{ category: "a", m: 2 }]],
   ["run: rolled -> { aggregate: total }", [{ total: 7 }]],
];
const REFINED = "run: refined -> { aggregate: n }";
const STORED = "run: stored -> { aggregate: n }";
/** What declares nothing, and a query on `views` that its view does not cover. */
const UNDECLARED = [
   "run: plain -> { aggregate: n }",
   "run: views -> { aggregate: n }",
   "run: rolled -> { aggregate: n }",
];

interface ErrorBody {
   code?: number;
   reason?: string;
   retry?: string;
   message?: string;
   finding?: { code?: string; why?: string };
}
interface Answer {
   status: number;
   rows?: unknown;
   servedBy?: { kind?: string; mode?: string; measuredOn?: string };
   error?: ErrorBody;
}
interface Warning {
   code?: string;
   model?: string;
   message?: string;
   subject?: string;
   reason?: string;
   neverLive?: boolean | null;
}
interface SummaryItem {
   name?: string;
   state?: string;
   reason?: string;
   serves?: string;
   message?: string;
}
type ToolResult = {
   isError?: boolean;
   content?: { resource?: { text: string } }[];
};

/** One server over one package, with an MCP client connected to it. */
function served(fallback: "refuse" | "live", env: Record<string, string> = {}) {
   let server: SpawnedServer;
   let pkg: { dir: string; cleanup: () => void };
   let mcp: Client;

   beforeAll(async () => {
      pkg = writeSourcePackage(PKG, {
         "m.malloy": model(fallback),
         "raw.csv": RAW,
         ...THROUGH_FILES,
      });
      server = await spawnServer({
         config: singlePackageConfig(ENV, { name: PKG, location: pkg.dir }),
         env,
      });
      await server.waitUntilServing(200_000);
      mcp = new Client({ name: "refuse-holds-test", version: "1.0" });
      await mcp.connect(
         new StreamableHTTPClientTransport(
            new URL(`http://127.0.0.1:${server.mcpPort}/mcp`),
         ),
      );
   });

   afterAll(async () => {
      await mcp?.close().catch(() => undefined);
      await server?.stop();
      pkg?.cleanup();
   });

   const api = () =>
      `${server.baseUrl}/api/v0/environments/${ENV}/packages/${PKG}`;
   const tool = async (name: string, args: Record<string, unknown>) => {
      const result = (await mcp.callTool({
         name,
         arguments: { environmentName: ENV, packageName: PKG, ...args },
      })) as ToolResult;
      const text = result.content?.find((c) => c.resource)?.resource?.text;
      return {
         isError: result.isError === true,
         body: JSON.parse(text ?? "{}") as Record<string, unknown>,
      };
   };

   return {
      async rest(query: string, file = "m.malloy"): Promise<Answer> {
         const res = await fetch(`${api()}/models/${file}/query`, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ query, compactJson: true }),
         });
         const body = (await res.json()) as Record<string, unknown>;
         return res.status === 200
            ? {
                 status: 200,
                 rows: JSON.parse(String(body.result)),
                 servedBy: (body.path as { servedBy?: Answer["servedBy"] })
                    ?.servedBy,
              }
            : { status: res.status, error: body as ErrorBody };
      },
      async mcp(query: string, modelPath = "m.malloy"): Promise<Answer> {
         const { isError, body } = await tool("execute_query", {
            modelPath,
            query,
         });
         if (!isError) return { status: 200, rows: body.rows };
         return {
            status: 409,
            error: {
               reason: body.reason as string,
               retry: body.retry as string,
               message: body.error as string,
               finding: (body.details as { finding?: ErrorBody["finding"] })
                  ?.finding,
            },
         };
      },
      async warnings(
         isAsked = (code: string) => code.endsWith("-not-built"),
      ): Promise<Warning[]> {
         const body = (await (await fetch(api())).json()) as {
            warnings?: Warning[];
         };
         return (body.warnings ?? []).filter((w) => isAsked(w.code ?? ""));
      },
      async reloadSummary(): Promise<SummaryItem[]> {
         const { isError, body } = await tool("reload_package", {});
         expect(isError).toBe(false);
         return (
            (body.materializationSummary as { items?: SummaryItem[] })?.items ??
            []
         );
      },
      /** One run of the package's build, to its end: how it ended. */
      async build(): Promise<string | undefined> {
         const at = `${api()}/materializations`;
         const res = await fetch(at, {
            method: "POST",
            headers: { "content-type": "application/json" },
            body: "{}",
         });
         const { id } = (await res.json()) as { id?: string };
         let status: string | undefined;
         await pollUntil(async () => {
            const run = await (await fetch(`${at}/${id}`)).json();
            ({ status } = run as { status?: string });
            return ["MANIFEST_FILE_READY", "FAILED", "CANCELLED"].includes(
               status ?? "",
            );
         }, 120_000);
         return status;
      },
      accessRecords: (): Record<string, unknown>[] =>
         server
            .output()
            .split("\n")
            .flatMap((line) => {
               const at = line.indexOf("Access record {");
               return at < 0
                  ? []
                  : [JSON.parse(line.slice(at + "Access record ".length))];
            }),
   };
}

const isThroughFiles = (code: string) =>
   code === "freshness-refuse-through-files";

const NOT_BUILT = [
   ["materialize-not-built", "by_role", "reads_given"],
   ["materialize-not-built", "refined", "reads_given"],
   ["materialize-view-not-built", "views -> mine", "reads_given"],
   ["materialize-query-not-built", "mine_q", "reads_given"],
   ["rollup-not-built", "rolled.total", "current_time"],
];

describe("a published version that declares refuse", () => {
   const s = served("refuse");

   it("warns that each table that can never be built is never live", async () => {
      expect(
         (await s.warnings()).map((w) => [
            w.code,
            w.subject,
            w.reason,
            w.neverLive,
         ]),
      ).toEqual(NOT_BUILT.map((w) => [...w, true]));
   });

   it("says in the summary that a reload returns that their queries are refused", async () => {
      const items = (await s.reloadSummary()).filter(
         (i) => i.state === "refused",
      );
      expect(items).toHaveLength(NOT_BUILT.length);
      for (const item of items) {
         expect(item.message).toStartWith(
            "Refused (409 SOURCE_REFUSED, load-table-unbuilt): ",
         );
      }
   });

   for (const [query] of NEVER_BUILT) {
      it(`refuses ${query} on REST and MCP, and advises no retry`, async () => {
         const rest = await s.rest(query);
         expect(rest.status).toBe(409);
         expect(rest.error).toMatchObject({
            code: 409,
            reason: "SOURCE_REFUSED",
            retry: "none",
            finding: { code: "load-table-unbuilt" },
         });
         expect(rest.error?.finding?.why).toMatch(
            /no build is planned for it \((reads_given|current_time)\)/,
         );
         const mcp = await s.mcp(query);
         expect(mcp.status).toBe(409);
         expect(mcp.error).toMatchObject({
            reason: "SOURCE_REFUSED",
            retry: "none",
         });
         expect(mcp.error?.message).toBe(rest.error?.message);
      });
   }

   it("refuses a planned table that is not built yet, and advises a retry, as before", async () => {
      for (const answer of [await s.rest(STORED), await s.mcp(STORED)]) {
         expect(answer.error).toMatchObject({
            reason: "SOURCE_REFUSED",
            retry: "same_target",
         });
      }
      expect((await s.rest(STORED)).error?.finding?.code).toBe(
         "load-table-unbuilt",
      );
   });

   it("refuses a refinement of that table with it, and advises a retry", async () => {
      for (const answer of [await s.rest(REFINED), await s.mcp(REFINED)]) {
         expect(answer.error).toMatchObject({
            reason: "SOURCE_REFUSED",
            retry: "same_target",
         });
      }
   });

   it("refuses a source that reaches it through files, warns of it, and names neither to who cannot see it", async () => {
      const rest = await s.rest(FAR, "far.malloy");
      expect(rest.error).toMatchObject({
         code: 409,
         reason: "SOURCE_REFUSED",
         retry: "same_target",
         finding: { code: "load-table-unbuilt" },
      });
      const mcp = await s.mcp(FAR, "far.malloy");
      expect(mcp.error?.message).toBe(rest.error?.message);
      const warnings = await s.warnings(isThroughFiles);
      expect(warnings.map((w) => [w.model, w.subject])).toEqual([
         ["far.malloy", "near"],
      ]);
      expect(warnings[0].message).toContain("`near` and `far` are");
      for (const text of [rest.error, ...warnings].map((of) =>
         JSON.stringify(of),
      )) {
         expect(text).not.toMatch(/[`" ]stored[`"]|m\.malloy/);
      }
   });

   it("answers live what declares nothing, and a query that the view does not cover", async () => {
      for (const query of UNDECLARED) {
         const rest = await s.rest(query);
         expect(rest).toMatchObject({
            status: 200,
            rows: [{ n: 3 }],
            servedBy: { kind: "live" },
         });
         expect((await s.mcp(query)).rows).toEqual([{ n: 3 }]);
      }
   });

   it("writes an access record of each refusal: an error, 409, source_refused, and nothing answered", async () => {
      await s.rest(NEVER_BUILT[0]![0]);
      const refused = s
         .accessRecords()
         .filter((r) => r.errorCode === "source_refused");
      expect(refused.length).toBeGreaterThan(0);
      for (const record of refused) {
         expect(record).toMatchObject({
            event: "access",
            outcome: "error",
            status: 409,
            package: PKG,
         });
         expect(["m.malloy", "far.malloy"]).toContain(String(record.modelPath));
         expect(record).not.toHaveProperty("servedFrom");
         expect(record).not.toHaveProperty("rowCount");
      }
   });

   it("after a build, answers the refinement from the stored source's table with its own filter, and still refuses the rest", async () => {
      expect(await s.build()).toBe("MANIFEST_FILE_READY");
      expect(await s.rest(REFINED)).toMatchObject({
         status: 200,
         rows: [{ n: 2 }],
         servedBy: { kind: "materialized" },
      });
      expect((await s.mcp(REFINED)).rows).toEqual([{ n: 2 }]);
      expect(await s.rest(FAR, "far.malloy")).toMatchObject({
         status: 200,
         rows: [{ n: 1 }],
         servedBy: { kind: "materialized" },
      });
      // The warning says what can happen, and not only what does now.
      expect(await s.warnings(isThroughFiles)).toHaveLength(1);
      for (const [query] of NEVER_BUILT) {
         expect((await s.rest(query)).status).toBe(409);
      }
   });
});

describe("a published version that declares live", () => {
   const s = served("live");

   it("warns that each table that can never be built may be answered live", async () => {
      expect(
         (await s.warnings()).map((w) => [
            w.code,
            w.subject,
            w.reason,
            w.neverLive,
         ]),
      ).toEqual(NOT_BUILT.map((w) => [...w, false]));
   });

   it("answers through files live, with no warning", async () => {
      expect(await s.rest(FAR, "far.malloy")).toMatchObject({
         status: 200,
         rows: [{ n: 1 }],
         servedBy: { kind: "live" },
      });
      expect(await s.warnings(isThroughFiles)).toEqual([]);
   });

   it("answers every query live on REST and MCP, as before", async () => {
      for (const [query, rows] of [
         ...NEVER_BUILT,
         [STORED, [{ n: 3 }]] as const,
         ...UNDECLARED.map((q) => [q, [{ n: 3 }]] as const),
      ]) {
         expect(await s.rest(query)).toMatchObject({
            status: 200,
            rows,
            servedBy: { kind: "live" },
         });
         expect((await s.mcp(query)).rows).toEqual(rows);
      }
   });
});

describe("a watched package that declares refuse, under simulated materialization", () => {
   const s = served("refuse", {
      PUBLISHER_MATERIALIZE_SIMULATE: "true",
      PUBLISHER_WATCH_ENVIRONMENTS: ENV,
   });

   it("refuses what can never be built, on REST and MCP", async () => {
      for (const [query] of NEVER_BUILT) {
         for (const answer of [await s.rest(query), await s.mcp(query)]) {
            expect(answer.status).toBe(409);
            expect(answer.error).toMatchObject({
               reason: "SOURCE_REFUSED",
               retry: "none",
            });
         }
      }
   });

   it("answers a planned table from its simulated table, measured on live", async () => {
      expect(await s.rest(STORED)).toMatchObject({
         status: 200,
         rows: [{ n: 3 }],
         servedBy: {
            kind: "materialized",
            mode: "simulated",
            measuredOn: "live",
         },
      });
      expect(await s.rest(FAR, "far.malloy")).toMatchObject({
         status: 200,
         rows: [{ n: 1 }],
         servedBy: { mode: "simulated" },
      });
      expect((await s.warnings(isThroughFiles)).map((w) => w.subject)).toEqual([
         "near",
      ]);
   });

   it("answers live what declares nothing", async () => {
      for (const query of UNDECLARED) {
         expect(await s.rest(query)).toMatchObject({
            status: 200,
            rows: [{ n: 3 }],
            servedBy: { kind: "live" },
         });
      }
   });
});
