// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The real acceptance: scaffold a package, boot an actual Publisher server against
 * the generated config, and confirm it serves the package, compiles the model,
 * answers a query, and exposes the MCP tools. A config that "looks right" can
 * silently serve nothing, so this verifies by executing, not by reading files.
 *
 * Prerequisites: the server bin (bun run build, or build:server-deploy for the
 * web app too) and the skills package (bun run build:skills) must be built. Run
 * with `bun run test:e2e`.
 */
import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import { spawn, type ChildProcess } from "node:child_process";
import * as fs from "node:fs";
import * as net from "node:net";
import * as os from "node:os";
import * as path from "node:path";
import { fileURLToPath } from "node:url";
import { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { StreamableHTTPClientTransport } from "@modelcontextprotocol/sdk/client/streamableHttp.js";
import { scaffold } from "../../src/scaffold";

const here = path.dirname(fileURLToPath(import.meta.url));
const packageRoot = path.resolve(here, "..", "..");
const serverBin = path.resolve(
   packageRoot,
   "..",
   "server",
   "dist",
   "server.mjs",
);

let tmp: string;
let server: ChildProcess;
let serverLog = "";
let publisherPort = 0;
let mcpPort = 0;

/** The address the generated start script binds, passed to the server below. */
const BIND_HOST = "127.0.0.1";

const api = () => `http://localhost:${publisherPort}/api/v0`;
const pkgBase = () => `${api()}/environments/default/packages/sales`;

/**
 * The first non-internal IPv4 address of this machine: the address a laptop on
 * the same wifi, or another container on the same network, would use. Undefined
 * on a machine with no network interface at all.
 */
function lanAddress(): string | undefined {
   for (const infos of Object.values(os.networkInterfaces())) {
      for (const info of infos ?? []) {
         if (info.family === "IPv4" && !info.internal) {
            return info.address;
         }
      }
   }
   return undefined;
}

/** Whether a TCP connection to this address and port is accepted. */
function accepts(
   host: string,
   port: number,
   timeoutMs = 5000,
): Promise<boolean> {
   return new Promise((resolve) => {
      const socket = net.connect({ host, port });
      const finish = (accepted: boolean) => {
         socket.destroy();
         resolve(accepted);
      };
      socket.setTimeout(timeoutMs);
      socket.on("connect", () => finish(true));
      socket.on("timeout", () => finish(false));
      socket.on("error", () => finish(false));
   });
}

/** Every port {@link freePort} has handed out in this process. */
const handedOut = new Set<number>();

/**
 * A free port, never one already handed out in this process: each is released
 * before it is returned, so the OS could hand the REST port out again as the
 * MCP port.
 */
async function freePort(): Promise<number> {
   for (let attempt = 0; attempt < 100; attempt++) {
      const port = await new Promise<number>((resolve, reject) => {
         const srv = net.createServer();
         srv.on("error", reject);
         srv.listen(0, () => {
            const address = srv.address();
            const port =
               typeof address === "object" && address ? address.port : 0;
            srv.close(() => resolve(port));
         });
      });
      if (port && !handedOut.has(port)) {
         handedOut.add(port);
         return port;
      }
   }
   throw new Error("no free port this process has not already handed out");
}

/**
 * Read a response body as JSON, but surface the server's own diagnosis when the
 * request failed. Calling `res.json()` unconditionally turns a 500 whose body
 * explains exactly what is wrong with the generated config into an opaque parse
 * error, which is the failure mode this suite exists to prevent.
 */
async function readJson<T>(res: Response, what: string): Promise<T> {
   const text = await res.text();
   if (!res.ok) {
      throw new Error(
         `${what} failed with ${res.status} ${res.statusText}: ${text}`,
      );
   }
   try {
      return JSON.parse(text) as T;
   } catch {
      throw new Error(`${what} returned a non-JSON body: ${text}`);
   }
}

async function getJson<T>(url: string): Promise<T> {
   return readJson<T>(await fetch(url), `GET ${url}`);
}

async function postJson<T>(url: string, body: unknown): Promise<T> {
   const res = await fetch(url, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify(body),
   });
   return readJson<T>(res, `POST ${url}`);
}

async function waitForServing(timeoutMs: number): Promise<void> {
   const deadline = Date.now() + timeoutMs;
   while (Date.now() < deadline) {
      try {
         const res = await fetch(`${api()}/status`);
         if (res.ok) {
            const body = (await res.json()) as { operationalState?: string };
            if (body.operationalState === "serving") {
               return;
            }
         }
      } catch {
         // Server not accepting connections yet.
      }
      await new Promise((resolve) => setTimeout(resolve, 500));
   }
   throw new Error(
      `Server did not report serving within ${timeoutMs}ms. Log:\n${serverLog}`,
   );
}

beforeAll(async () => {
   if (!fs.existsSync(serverBin)) {
      throw new Error(
         `Server bin not found at ${serverBin}. Run "bun run build" from the ` +
            `repo root before the e2e test.`,
      );
   }

   tmp = fs.mkdtempSync(path.join(os.tmpdir(), "cmp-e2e-"));
   scaffold({ name: "sales", cwd: tmp, host: "claude-code", force: false });
   // A second package seeded from a real spreadsheet, registered in the same
   // config before the server boots: the only place the --data xlsx path is
   // proven by execution (DuckDB's excel extension reads it at compile time).
   // This server build does not bake the excel extension (that ships with the
   // server-side xlsx PR); DuckDB autoinstalls it from extensions.duckdb.org on
   // first read, so this test needs network. It runs Linux-only in CI, where
   // the CDN is reachable, and mirrors how a real npx user's first xlsx query
   // works. Once the server bake lands, the read is served from the disk cache.
   scaffold({
      name: "budget",
      cwd: tmp,
      host: "claude-code",
      force: false,
      dataFile: path.join(here, "..", "fixtures", "budget.xlsx"),
   });
   // And one from Parquet, which the READMEs and AGENTS.md advertise for
   // --data. Nothing else executes that path: the unit specs only check the
   // generated text.
   scaffold({
      name: "orders",
      cwd: tmp,
      host: "claude-code",
      force: false,
      dataFile: path.join(here, "..", "fixtures", "orders.parquet"),
   });

   publisherPort = await freePort();
   mcpPort = await freePort();

   server = spawn(
      "node",
      [
         serverBin,
         "--server_root",
         ".",
         "--config",
         "./publisher.config.json",
         "--port",
         String(publisherPort),
         "--mcp_port",
         String(mcpPort),
         // The flag the generated start script carries, and the only thing
         // between this data and the rest of the network: Publisher's own
         // default is 0.0.0.0, and neither the REST API nor the MCP endpoint
         // authenticates anything. Without it this suite served an
         // unauthenticated read of the scaffolded workspace on every interface
         // of every machine that ran it, laptops and CI runners alike, and
         // nothing anywhere ever executed the flag the security story rests on:
         // the unit specs only check that the generated string contains it.
         "--host",
         BIND_HOST,
         "--watch-env",
         "default",
         // The generated start simulates materialization beside watch mode;
         // the server refuses simulation it cannot honour, so serving at all
         // proves the scaffolded workspace boots with it on.
         "--materialize-simulate",
      ],
      {
         cwd: tmp,
         env: { ...process.env, NODE_ENV: "production" },
         stdio: "pipe",
      },
   );
   server.stdout?.on("data", (chunk) => (serverLog += chunk));
   server.stderr?.on("data", (chunk) => (serverLog += chunk));

   await waitForServing(150000);
});

afterAll(() => {
   if (server && server.exitCode === null) {
      server.kill("SIGKILL");
   }
   if (tmp) {
      fs.rmSync(tmp, { recursive: true, force: true });
   }
});

describe("generated project serves against a real server", () => {
   test("the server is serving and has the scaffolded package mounted", async () => {
      const status = await getJson<{ operationalState: string }>(
         `${api()}/status`,
      );
      expect(status.operationalState).toBe("serving");

      // A package the server refused to load is simply missing from this list
      // while the status stays "serving" and the reason goes only to the server
      // log, so the package list is the assertion that catches a config the
      // server accepted but could not mount.
      const packages = await getJson<{ name: string }[]>(
         `${api()}/environments/default/packages`,
      );
      const names = packages.map((p) => p.name);
      if (!names.includes("sales")) {
         throw new Error(
            `Server is serving but did not mount "sales". Packages: ` +
               `${JSON.stringify(names)}. Log:\n${serverLog}`,
         );
      }
   });

   test("the generated boot runs with simulated materialization on", () => {
      const start = JSON.parse(
         fs.readFileSync(path.join(tmp, "package.json"), "utf8"),
      ).scripts.start as string;
      expect(start.split(/\s+/)).toContain("--materialize-simulate");
      // The server's own settings line, so this reads what it applied.
      expect(serverLog).toContain(
         "materialize.simulate=true from --materialize-simulate",
      );
   });

   test("a #(materialize) source in the seeded package is simulated", async () => {
      const model = path.join(tmp, "sales", "sales.malloy");
      const original = fs.readFileSync(model, "utf8");
      try {
         fs.writeFileSync(
            model,
            `${original}\n#(materialize)\nsource: sales_by_category is sales -> {\n` +
               `  group_by: category\n  aggregate: total_amount\n}\n`,
         );
         await getJson(`${pkgBase()}?reload=true`);
         const status = await getJson<{
            materializationSummary?: {
               mode?: string;
               counts?: { built?: number };
            };
         }>(`${pkgBase()}/status`);
         // Simulated: counted built, with no table written.
         expect(status.materializationSummary?.mode).toBe("simulated");
         expect(status.materializationSummary?.counts?.built).toBe(1);
      } finally {
         fs.writeFileSync(model, original);
         await getJson(`${pkgBase()}?reload=true`);
      }
   });

   test("the package lists its surface, and only its surface", async () => {
      const models = await getJson<{ path: string; error?: string }[]>(
         `${pkgBase()}/models`,
      );
      const model = models.find((m) => m.path === "index.malloy");
      expect(model).toBeDefined();
      expect(model?.error).toBeUndefined();
      // sales.malloy is a building block now, so it compiles and is imported
      // but is not listed. A scaffolded package is curated from first boot.
      expect(models.map((m) => m.path)).not.toContain("sales.malloy");
   });

   test("the starter model compiles with all its views", async () => {
      const model = await getJson<{
         sources: { name: string; views?: { name: string }[] }[];
      }>(`${pkgBase()}/models/index.malloy`);
      const views = model.sources.flatMap((s) =>
         (s.views ?? []).map((v) => v.name),
      );
      expect(views).toEqual(
         expect.arrayContaining([
            "by_category",
            "by_region",
            "sales_by_month",
            "overview",
         ]),
      );
   });

   test("querying the overview view returns the expected totals", async () => {
      const response = await postJson<{ result: string }>(
         `${pkgBase()}/models/index.malloy/query`,
         { sourceName: "sales", queryName: "overview" },
      );
      const result = JSON.parse(response.result) as {
         data: { array_value: { record_value: { number_value: number }[] }[] };
      };
      const rows = result.data.array_value;
      expect(rows).toHaveLength(1);
      // record_count over the 10-row sample CSV.
      expect(rows[0].record_value[0].number_value).toBe(10);
   });

   test("the time view breaks revenue into four months", async () => {
      const response = await postJson<{ result: string }>(
         `${pkgBase()}/models/index.malloy/query`,
         { sourceName: "sales", queryName: "sales_by_month" },
      );
      const result = JSON.parse(response.result) as {
         data: { array_value: unknown[] };
      };
      expect(result.data.array_value).toHaveLength(4);
   });

   test("an xlsx-seeded package mounts, compiles, and answers a query", async () => {
      const packages = await getJson<{ name: string }[]>(
         `${api()}/environments/default/packages`,
      );
      const names = packages.map((p) => p.name);
      if (!names.includes("budget")) {
         throw new Error(
            `Server is serving but did not mount the xlsx-seeded "budget". ` +
               `Packages: ${JSON.stringify(names)}. Log:\n${serverLog}`,
         );
      }

      const models = await getJson<{ path: string; error?: string }[]>(
         `${api()}/environments/default/packages/budget/models`,
      );
      const model = models.find((m) => m.path === "index.malloy");
      expect(model).toBeDefined();
      expect(model?.error).toBeUndefined();

      const response = await postJson<{ result: string }>(
         `${api()}/environments/default/packages/budget/models/index.malloy/query`,
         { sourceName: "budget", queryName: "overview" },
      );
      const result = JSON.parse(response.result) as {
         data: { array_value: { record_value: { number_value: number }[] }[] };
      };
      const rows = result.data.array_value;
      expect(rows).toHaveLength(1);
      // record_count over the 3-row fixture spreadsheet.
      expect(rows[0].record_value[0].number_value).toBe(3);
   });

   test("a parquet-seeded package mounts, compiles, and answers a query", async () => {
      const packages = await getJson<{ name: string }[]>(
         `${api()}/environments/default/packages`,
      );
      const names = packages.map((p) => p.name);
      if (!names.includes("orders")) {
         throw new Error(
            `Server is serving but did not mount the parquet-seeded "orders". ` +
               `Packages: ${JSON.stringify(names)}. Log:\n${serverLog}`,
         );
      }

      const models = await getJson<{ path: string; error?: string }[]>(
         `${api()}/environments/default/packages/orders/models`,
      );
      const model = models.find((m) => m.path === "index.malloy");
      expect(model).toBeDefined();
      expect(model?.error).toBeUndefined();

      const response = await postJson<{ result: string }>(
         `${api()}/environments/default/packages/orders/models/index.malloy/query`,
         { sourceName: "orders", queryName: "overview" },
      );
      const result = JSON.parse(response.result) as {
         data: { array_value: { record_value: { number_value: number }[] }[] };
      };
      const rows = result.data.array_value;
      expect(rows).toHaveLength(1);
      // record_count over the 4-row fixture file.
      expect(rows[0].record_value[0].number_value).toBe(4);
   });

   test("the probe the xlsx model's comment describes compiles in index.malloy", async () => {
      // Follows STEP 1 of the generated comment against the real compiler: the
      // probe source goes into index.malloy and its name joins the export line
      // already there. A second export statement naming the source again fails
      // with "'budget' already appears in an export statement".
      const pkgDir = path.join(tmp, "budget");
      const model = fs.readFileSync(path.join(pkgDir, "budget.malloy"), "utf8");
      const snippet = model
         .slice(model.indexOf("STEP 1"), model.indexOf("Two reasons"))
         .split("\n")
         .filter((line) => line.startsWith("//   "))
         .map((line) => line.slice("//   ".length).replace(/\s+--.*$/, ""));
      const exportLine = snippet.find((line) => line.startsWith("export {"));
      expect(exportLine).toBe("export { budget, budget_probe }");
      const probe = snippet.filter((line) => line !== exportLine).join("\n");

      const index = fs.readFileSync(path.join(pkgDir, "index.malloy"), "utf8");
      expect(index).toContain("export { budget }");
      const edited = index.replace(
         "export { budget }",
         `${probe}\n\n${exportLine}`,
      );
      const compile = (source: string) =>
         postJson<{
            status: string;
            problems: { severity: string; message: string }[];
         }>(
            `${api()}/environments/default/packages/budget/models/index.malloy/compile`,
            { source, scope: "file" },
         );
      const res = await compile(edited);
      expect(res.problems.filter((p) => p.severity === "error")).toEqual([]);
      expect(res.status).toBe("success");

      // Why the comment says to edit that line: appending the snippet as a
      // second export statement does not compile.
      const appended = await compile(`${index}\n${probe}\n\n${exportLine}\n`);
      expect(appended.status).toBe("error");
      expect(appended.problems.map((p) => p.message)).toContain(
         "'budget' already appears in an export statement",
      );
   });

   test("the query the generated briefing prints is one the server answers", async () => {
      // The briefing is what an agent reads first. If its example curl names a
      // path the boundary refuses, every new user's first request 404s -- so
      // the assertion is not "the briefing mentions index.malloy" but "run the
      // path it printed and get rows".
      const briefing = fs.readFileSync(path.join(tmp, "AGENTS.md"), "utf8");
      const printed = briefing.match(
         /curl -s -X POST \S+\/models\/(\S+?)\/query/,
      );
      expect(printed).not.toBeNull();
      const modelPath = printed![1];

      const response = await postJson<{ result: string }>(
         `${pkgBase()}/models/${modelPath}/query`,
         { sourceName: "sales", queryName: "overview" },
      );
      const result = JSON.parse(response.result) as {
         data: { array_value: unknown[] };
      };
      expect(result.data.array_value).toHaveLength(1);
   });

   test("the MCP endpoint lists the malloy tools", async () => {
      const client = new Client({ name: "cmp-e2e", version: "0.0.0" });
      const transport = new StreamableHTTPClientTransport(
         new URL(`http://localhost:${mcpPort}/mcp`),
      );
      await client.connect(transport);
      const { tools } = await client.listTools();
      await client.close();
      expect(tools.map((t) => t.name).sort()).toEqual([
         "compile_model",
         "execute_query",
         "get_context",
         "get_skill",
         "get_skill_set",
         "get_status",
         "get_workflow",
         "list_packages",
         "list_reports",
         "reload_package",
         "report_api",
         "search_database_schema",
         "search_malloy_docs",
         "show_report",
      ]);
   });
});

/**
 * The generated workspace's whole security story is one flag, `--host 127.0.0.1`,
 * on a server with no authentication in front of either the REST API or the MCP
 * endpoint. Every other spec in this repository checks that flag by looking for
 * the substring in a string this tool generated; these are the only ones that
 * boot a server with it and ask the network what happened. If the server ever
 * renames or drops the flag, every string check stays green while every generated
 * workspace serves the LAN.
 */
describe("the bind address is the one the generated workspace promises", () => {
   test("both ports answer on the loopback address", async () => {
      const status = await fetch(
         `http://${BIND_HOST}:${publisherPort}/api/v0/status`,
      );
      expect(status.ok).toBe(true);
      expect(await accepts(BIND_HOST, mcpPort)).toBe(true);
   });

   test("the URLs the scaffold hands out reach it", async () => {
      // AGENTS.md, the CLI's next steps, and the .mcp.json this run wrote all
      // name localhost, so a bind address those cannot resolve to would be a
      // workspace that documents an endpoint it does not serve.
      const mcp = JSON.parse(
         fs.readFileSync(path.join(tmp, ".mcp.json"), "utf8"),
      ) as { mcpServers: { malloy: { url: string } } };
      const url = new URL(mcp.mcpServers.malloy.url);
      expect(await accepts(url.hostname, mcpPort)).toBe(true);
      expect((await fetch(`${api()}/status`)).ok).toBe(true);
   });

   const lan = lanAddress();
   const lanTest = lan === undefined ? test.skip : test;

   lanTest(
      `neither port answers on this machine's LAN address (${lan})`,
      async () => {
         // Both listeners take the same flag, and the MCP one is the easier to
         // forget: it is a second express app with its own listen() call.
         expect(await accepts(lan as string, publisherPort)).toBe(false);
         expect(await accepts(lan as string, mcpPort)).toBe(false);
      },
   );
});

/**
 * The joined `--host=<address>` form, executed rather than reasoned about.
 *
 * The tool used to accept `--host=127.0.0.1` in an existing start script as a
 * loopback bind, adopt the script as `npm start`, suppress the exposure warning,
 * and write "this workspace is reachable from this machine only" into AGENTS.md.
 * Publisher's own parser reads `--host` and its address as two separate
 * arguments, so the joined form matches no branch, is dropped without a word,
 * and the bind falls back to `PUBLISHER_HOST || "0.0.0.0"`. Every unit spec on
 * the subject compares one string against another and would stay green either
 * way; this is the one place that boots a server with the flag and asks the
 * network what it did.
 *
 * The workspace booted here is deliberately setup-only, with no package in it,
 * because a passing run means an unauthenticated server really is answering on
 * this machine's LAN address for as long as it takes to assert that. It is
 * killed immediately afterwards.
 *
 * If this ever fails, the server has started honouring the joined form, and
 * scaffold.ts's parser should be brought back into line with it rather than the
 * other way round.
 */
describe("Publisher's own parser drops --host=<address>", () => {
   const lan = lanAddress();
   let joinedTmp: string;
   let joined: ChildProcess | undefined;
   let joinedPort = 0;
   let joinedMcpPort = 0;
   let joinedLog = "";

   beforeAll(async () => {
      if (lan === undefined) {
         return;
      }
      joinedTmp = fs.mkdtempSync(path.join(os.tmpdir(), "cmp-e2e-host-"));
      // No package: nothing of anyone's is served while this runs.
      scaffold({
         name: undefined,
         cwd: joinedTmp,
         host: "claude-code",
         force: false,
      });
      joinedPort = await freePort();
      joinedMcpPort = await freePort();
      joined = spawn(
         "node",
         [
            serverBin,
            "--server_root",
            ".",
            "--config",
            "./publisher.config.json",
            "--port",
            String(joinedPort),
            "--mcp_port",
            String(joinedMcpPort),
            `--host=${BIND_HOST}`,
            "--watch-env",
            "default",
         ],
         {
            cwd: joinedTmp,
            env: { ...process.env, NODE_ENV: "production" },
            stdio: "pipe",
         },
      );
      joined.stdout?.on("data", (chunk) => (joinedLog += chunk));
      joined.stderr?.on("data", (chunk) => (joinedLog += chunk));

      const deadline = Date.now() + 150000;
      while (Date.now() < deadline) {
         if (await accepts("127.0.0.1", joinedPort, 1000)) {
            return;
         }
         await new Promise((resolve) => setTimeout(resolve, 500));
      }
      throw new Error(
         `Server with --host=${BIND_HOST} never accepted a connection. Log:\n` +
            joinedLog,
      );
   });

   afterAll(() => {
      if (joined && joined.exitCode === null) {
         joined.kill("SIGKILL");
      }
      if (joinedTmp) {
         fs.rmSync(joinedTmp, { recursive: true, force: true });
      }
   });

   const lanTest = lan === undefined ? test.skip : test;

   lanTest(
      `--host=${BIND_HOST} still serves this machine's LAN address (${lan})`,
      async () => {
         const reachable = await accepts(lan as string, joinedPort);
         if (!reachable) {
            throw new Error(
               `Publisher now honours --host=<address>. scaffold.ts declines a ` +
                  `start script carrying that form on the grounds that it does ` +
                  `not, so bring the two back into line. Log:\n${joinedLog}`,
            );
         }
         // The MCP listener no longer follows PUBLISHER_HOST into a wide bind:
         // it reads MCP_HOST first and defaults to loopback, so a dropped
         // `--host=` leaves it closed while REST above is still exposed. That
         // asymmetry is the point -- the REST reachability above is what makes
         // the joined form unsafe to adopt, and MCP being shut is the fix for
         // the half of it that used to be the easier one to forget.
         expect(await accepts(lan as string, joinedMcpPort)).toBe(false);
      },
   );

   lanTest(
      "so a start script carrying that form is not adopted as npm start",
      () => {
         // The same string the server was just booted with, in the place the
         // tool reads it from. This is the assertion the observation above
         // exists to justify: it fails if the tool ever calls the joined form
         // loopback again.
         const dir = fs.mkdtempSync(path.join(os.tmpdir(), "cmp-e2e-adopt-"));
         try {
            fs.writeFileSync(
               path.join(dir, "package.json"),
               JSON.stringify({
                  name: "someone-elses-app",
                  scripts: {
                     start:
                        `npx -y @malloy-publisher/server --server_root . ` +
                        `--config ./publisher.config.json --host=${BIND_HOST} ` +
                        `--watch-env default`,
                  },
               }) + "\n",
            );
            const result = scaffold({
               name: "sales",
               cwd: dir,
               host: "claude-code",
               force: false,
            });
            expect(result.hasStartScript).toBe(false);
            expect(result.declinedStartScript).toBeDefined();
            expect(
               fs.readFileSync(path.join(dir, "AGENTS.md"), "utf8"),
            ).not.toContain("npm start");
         } finally {
            fs.rmSync(dir, { recursive: true, force: true });
         }
      },
   );
});

/**
 * The ports the generated workspace documents, executed rather than compared.
 *
 * Every other check on this subject reads one generated string against another,
 * and that is exactly how the defect survived: PUBLISHER_PORT and MCP_PORT were
 * constants copied onto the result and interpolated into AGENTS.md, .mcp.json
 * and the CLI's curls, while the code that decides whether to adopt this
 * directory's `start` script read only the server name, the shell
 * metacharacters, the runner tokens and --host. A start script booting Publisher
 * on 4100/4140 was adopted as `npm start` and documented as serving 4000/4040,
 * and every string check agreed with itself.
 *
 * So this boots the command AGENTS.md hands the reader, and asks the URLs in the
 * same file whether they reach it. The command is translated to this checkout's
 * server bin (npx would go to the network for a version that is not this one);
 * every flag after the package name is passed through untouched, because those
 * flags are the thing under test.
 *
 * Nothing here assumes which fix landed. If the script is declined, AGENTS.md
 * documents the explicit boot with the default ports and this boots that; if it
 * is adopted, AGENTS.md documents the script's own ports and this boots those.
 * The failure is a documented URL that does not reach the documented boot.
 */
describe("the documented URLs reach the documented boot", () => {
   let portsTmp: string;
   let child: ChildProcess | undefined;
   let childLog = "";
   let statusUrl: string | undefined;
   let packagesUrl: string | undefined;
   let mcpUrl: string | undefined;
   /**
    * Set when the boot AGENTS.md names is on a port something else already
    * holds. Two Publishers answer /api/v0/status identically, so a run in that
    * state cannot tell this server from a stranger's, and the honest answer is
    * to say so rather than to pass or fail on someone else's process.
    */
   let unusable: string | undefined;

   /** The fenced boot commands of a generated AGENTS.md, in file order. */
   function bootCommandsIn(markdown: string): string[] {
      return [...markdown.matchAll(/```[a-z]*\r?\n([\s\S]*?)```/g)]
         .flatMap((match) => match[1].split("\n"))
         .map((line) => line.trim())
         .filter(
            (line) =>
               line.startsWith("npm ") ||
               line.includes("@malloy-publisher/server"),
         );
   }

   beforeAll(async () => {
      portsTmp = fs.mkdtempSync(path.join(os.tmpdir(), "cmp-e2e-ports-"));
      const restPort = await freePort();
      const mcpPortForScript = await freePort();
      // A start script this tool did not write, of the shape its own AGENTS.md
      // tells the reader to write when the default ports are taken.
      fs.writeFileSync(
         path.join(portsTmp, "package.json"),
         JSON.stringify(
            {
               name: "someone-elses-app",
               scripts: {
                  start:
                     `npx -y @malloy-publisher/server --server_root . ` +
                     `--config ./publisher.config.json --host ${BIND_HOST} ` +
                     `--port ${restPort} --mcp_port ${mcpPortForScript} ` +
                     `--watch-env default`,
               },
            },
            null,
            2,
         ) + "\n",
      );
      scaffold({
         name: "sales",
         cwd: portsTmp,
         host: "claude-code",
         force: false,
      });

      const agents = fs.readFileSync(path.join(portsTmp, "AGENTS.md"), "utf8");
      statusUrl = /http:\/\/localhost:\d+\/api\/v0\/status/.exec(agents)?.[0];
      packagesUrl =
         /http:\/\/localhost:\d+\/api\/v0\/environments\/\S+?\/packages/.exec(
            agents,
         )?.[0];
      mcpUrl = (
         JSON.parse(
            fs.readFileSync(path.join(portsTmp, ".mcp.json"), "utf8"),
         ) as {
            mcpServers: { malloy: { url: string } };
         }
      ).mcpServers.malloy.url;
      if (statusUrl === undefined || packagesUrl === undefined) {
         throw new Error(`AGENTS.md documents no REST URLs:\n${agents}`);
      }

      // The boot the file hands the reader, resolved through this workspace's
      // own package.json where it is an npm script.
      const command = bootCommandsIn(agents)[0];
      const pkg = JSON.parse(
         fs.readFileSync(path.join(portsTmp, "package.json"), "utf8"),
      ) as { scripts?: Record<string, string> };
      const resolved = command?.startsWith("npm start")
         ? pkg.scripts?.start
         : command;
      if (resolved === undefined) {
         throw new Error(
            `AGENTS.md hands the reader "${command}", which this workspace ` +
               `cannot run`,
         );
      }

      const tokens = resolved.split(/\s+/).filter(Boolean);
      const index = tokens.findIndex((token) =>
         token.includes("@malloy-publisher/server"),
      );
      const args = tokens.slice(index + 1);
      const documentedPort = Number(new URL(statusUrl).port);
      if (await accepts("127.0.0.1", documentedPort, 1000)) {
         unusable =
            `Something is already listening on ${documentedPort}, the port ` +
            `AGENTS.md documents. Two Publishers answer /api/v0/status the ` +
            `same way, so this run cannot tell them apart. Stop it and rerun.`;
         return;
      }

      child = spawn("node", [serverBin, ...args], {
         cwd: portsTmp,
         env: { ...process.env, NODE_ENV: "production" },
         stdio: "pipe",
      });
      child.stdout?.on("data", (chunk) => (childLog += chunk));
      child.stderr?.on("data", (chunk) => (childLog += chunk));

      const deadline = Date.now() + 150000;
      while (Date.now() < deadline) {
         try {
            const res = await fetch(statusUrl);
            if (res.ok) {
               const body = (await res.json()) as {
                  operationalState?: string;
               };
               if (body.operationalState === "serving") {
                  return;
               }
            }
         } catch {
            // Not accepting connections yet.
         }
         await new Promise((resolve) => setTimeout(resolve, 500));
      }
      throw new Error(
         `The boot AGENTS.md documents ("${resolved}") never answered the ` +
            `status URL the same file documents (${statusUrl}) within 150s. ` +
            `Log:\n${childLog}`,
      );
   });

   afterAll(() => {
      if (child && child.exitCode === null) {
         child.kill("SIGKILL");
      }
      if (portsTmp) {
         fs.rmSync(portsTmp, { recursive: true, force: true });
      }
   });

   test("the package list the workspace documents holds the scaffolded package", async () => {
      if (unusable !== undefined) {
         throw new Error(unusable);
      }
      // Not just a 200: AGENTS.md tells an agent to read the package list before
      // trusting the server, because any Publisher on this port answers the
      // status the same way. The same check, run against the same URL.
      const packages = await getJson<{ name?: string }[]>(
         packagesUrl as string,
      );
      expect(packages.map((entry) => entry.name)).toContain("sales");
   });

   test("the MCP url this run wrote accepts a connection", async () => {
      if (unusable !== undefined) {
         throw new Error(unusable);
      }
      const url = new URL(mcpUrl as string);
      expect(await accepts(url.hostname, Number(url.port))).toBe(true);
   });
});
