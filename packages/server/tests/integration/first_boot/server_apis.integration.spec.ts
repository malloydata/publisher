// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `role` and `adminApiEnabled` through the real entry point: with the admin API
 * off an admin setting refuses to start, with `role: admin` only the admin
 * listener starts, with no main API, no MCP and no watch mode, and a config that
 * declares environments refuses to start; with `role: build` the main API
 * answers the routes a host drives and refuses the rest, with no MCP; and the
 * deprecated `servingApiEnabled` runs as `role: admin` when it is false, in each
 * form, refuses to start when it disagrees with `role`, and only warns when it
 * is true.
 */

import { afterEach, describe, expect, it } from "bun:test";
import {
   existsSync,
   mkdtempSync,
   readdirSync,
   rmSync,
   writeFileSync,
} from "fs";
import { tmpdir } from "os";
import { join } from "path";
import {
   getFreePort as freePort,
   pollUntil,
   statusWithHost,
} from "../../harness/spawn_server";

const SERVER_ENTRY = join(import.meta.dir, "../../../src/boot/server.ts");

async function answers(url: string): Promise<number | null> {
   try {
      return (await fetch(url)).status;
   } catch {
      return null;
   }
}

async function adminReady(port: number): Promise<void> {
   const ready = await pollUntil(
      async () =>
         (await answers(`http://127.0.0.1:${port}/health/readiness`)) === 200,
      30_000,
      250,
   );
   if (!ready) throw new Error("admin never became ready");
}

describe("role and adminApiEnabled", () => {
   const cleanups: Array<() => void | Promise<void>> = [];
   afterEach(async () => {
      while (cleanups.length) await cleanups.pop()!();
   });

   async function boot(
      env: Record<string, string>,
      configText?: string,
      options: { args?: string[]; cwd?: string } = {},
   ) {
      const root = mkdtempSync(join(tmpdir(), "publisher-apis-"));
      if (configText !== undefined) {
         writeFileSync(join(root, "publisher.config.json"), configText);
      }
      const ports = { main: await freePort(), mcp: await freePort() };
      const child = Bun.spawn(["bun", SERVER_ENTRY, ...(options.args ?? [])], {
         cwd: options.cwd,
         env: {
            ...process.env,
            PUBLISHER_ROOT: root,
            PUBLISHER_PORT: String(ports.main),
            PUBLISHER_MCP_PORT: String(ports.mcp),
            PUBLISHER_MCP_CONFIG_FILE_ENABLED: "false",
            ...env,
         },
         stdout: "pipe",
         stderr: "pipe",
      });
      cleanups.push(async () => {
         child.kill();
         // Windows refuses to remove a directory a live process still holds.
         await child.exited;
         rmSync(root, { recursive: true, force: true });
      });
      return { child, ports, root };
   }

   async function untilReady(url: string, what: string) {
      const deadline = Date.now() + 30_000;
      while ((await answers(url)) !== 200) {
         if (Date.now() > deadline)
            throw new Error(`${what} never became ready`);
         await Bun.sleep(250);
      }
   }

   // A refusal in server.ts reaches stderr; one after the logger loads is logged
   // as an uncaught exception, to stdout.
   async function exitOf(child: Bun.Subprocess<"ignore", "pipe", "pipe">) {
      const code = await child.exited;
      const out = await new Response(child.stdout).text();
      const err = await new Response(child.stderr).text();
      return { code, output: err + out };
   }

   it("refuses to start with the admin API off and its port set", async () => {
      const { child } = await boot(
         { PUBLISHER_ADMIN_PORT: String(await freePort()) },
         JSON.stringify({ adminApiEnabled: false, environments: [] }),
      );
      const { code, output } = await exitOf(child);
      expect(code).not.toBe(0);
      expect(output).toContain(
         "adminApiEnabled is false, but PUBLISHER_ADMIN_PORT is set.",
      );
   });

   it("with role admin, serves only the admin listener", async () => {
      const port = await freePort();
      const { ports } = await boot(
         { PUBLISHER_ADMIN_PORT: String(port) },
         JSON.stringify({ role: "admin" }),
      );
      const admin = `http://127.0.0.1:${port}`;
      await adminReady(port);
      // No catalog database is configured, so the catalog routes say so.
      expect(await answers(`${admin}/api/v0/catalogs`)).toBe(503);
      // No environments to watch, so no watch-mode resource.
      expect(await answers(`${admin}/api/v0/watch-mode`)).toBe(404);
      expect(await answers(`http://127.0.0.1:${ports.main}/health`)).toBeNull();
      expect(await answers(`http://127.0.0.1:${ports.mcp}/mcp`)).toBeNull();
   });

   it("with role admin, answers the Hosts of admin.allowedHosts and refuses another", async () => {
      const port = await freePort();
      await boot(
         {
            PUBLISHER_ADMIN_PORT: String(port),
            PUBLISHER_ADMIN_ALLOWED_HOSTS: "publisher-admin",
         },
         JSON.stringify({ role: "admin" }),
      );
      await adminReady(port);
      // No catalog database is configured, so a route that is reached answers 503.
      expect(await statusWithHost(port, "publisher-admin")).toBe(503);
      expect(await statusWithHost(port, "other")).toBe(403);
   });

   it("with role admin, refuses a config that declares environments", async () => {
      const { child } = await boot(
         { PUBLISHER_ADMIN_PORT: String(await freePort()) },
         JSON.stringify({
            role: "admin",
            environments: [{ name: "sales", packages: [] }],
         }),
      );
      const { code, output } = await exitOf(child);
      expect(code).not.toBe(0);
      expect(output).toContain(
         "role is admin, so no environments are loaded, but the config declares some.",
      );
   });

   it("with role admin, refuses to start without the admin port", async () => {
      const { child } = await boot({}, JSON.stringify({ role: "admin" }));
      const { code, output } = await exitOf(child);
      expect(code).not.toBe(0);
      expect(output).toContain("PUBLISHER_ADMIN_PORT is required.");
   });

   it("takes the role from the variable, over a file that leaves it serving", async () => {
      const port = await freePort();
      const { ports } = await boot(
         {
            PUBLISHER_ADMIN_PORT: String(port),
            PUBLISHER_ROLE: "admin",
         },
         JSON.stringify({ role: "serve" }),
      );
      await adminReady(port);
      expect(await answers(`http://127.0.0.1:${ports.main}/health`)).toBeNull();
   });

   it("with role build, answers the routes a host drives, refuses the rest, and serves no MCP or Console", async () => {
      const { ports } = await boot({ PUBLISHER_ROLE: "build" });
      const main = `http://127.0.0.1:${ports.main}`;
      const deadline = Date.now() + 30_000;
      while ((await answers(`${main}/health/readiness`)) !== 200) {
         if (Date.now() > deadline)
            throw new Error("build process never became ready");
         await Bun.sleep(250);
      }
      expect(await answers(`${main}/api/v0/status`)).toBe(200);
      // A listed route reaches its handler (here a 404 for a missing environment).
      expect(
         await answers(`${main}/api/v0/environments/x/packages/y/build-plan`),
      ).not.toBe(403);
      // Every other route of the main API, the Console among them, is refused.
      for (const url of [
         `${main}/api/v0/environments`,
         `${main}/api/v0/environments/x`,
         `${main}/api/v0/environments/x/packages/y/status`,
         `${main}/api/v0/environments/x/packages/y/models/m.malloy/query`,
         `${main}/`,
         `${main}/index.html`,
      ]) {
         const res = await fetch(url, {
            method: url.endsWith("/query") ? "POST" : "GET",
            headers: { "content-type": "application/json" },
            body: url.endsWith("/query") ? "{}" : undefined,
         });
         expect(res.status, url).toBe(403);
         expect((await res.json()).reason, url).toBe("ROLE_NOT_SERVING");
      }
      expect(await answers(`http://127.0.0.1:${ports.mcp}/mcp`)).toBeNull();
   });

   it("with role build, writes no .mcp.json, where role serve does", async () => {
      // A directory of its own: the file is written to the working directory.
      const cwds = [
         mkdtempSync(join(tmpdir(), "publisher-mcpjson-")),
         mkdtempSync(join(tmpdir(), "publisher-mcpjson-")),
      ];
      cleanups.push(() =>
         cwds.forEach((dir) => rmSync(dir, { recursive: true, force: true })),
      );
      const enabled = { PUBLISHER_MCP_CONFIG_FILE_ENABLED: "true" };
      const served = await boot(enabled, undefined, { cwd: cwds[0] });
      await untilReady(
         `http://127.0.0.1:${served.ports.main}/health/readiness`,
         "serve",
      );
      // Written once REST has bound; the control proves the setup can write it.
      const deadline = Date.now() + 30_000;
      while (!existsSync(join(cwds[0], ".mcp.json"))) {
         if (Date.now() > deadline) throw new Error("serve wrote no .mcp.json");
         await Bun.sleep(100);
      }
      const buildHost = await boot(
         { ...enabled, PUBLISHER_ROLE: "build" },
         undefined,
         {
            cwd: cwds[1],
         },
      );
      await untilReady(
         `http://127.0.0.1:${buildHost.ports.main}/health/readiness`,
         "build",
      );
      expect(existsSync(join(cwds[1], ".mcp.json"))).toBe(false);
   });

   describe("the deprecated servingApiEnabled", () => {
      for (const [form, env, configText, args] of [
         ["a config key", {}, JSON.stringify({ servingApiEnabled: false }), []],
         [
            "PUBLISHER_SERVING_API_ENABLED",
            { PUBLISHER_SERVING_API_ENABLED: "false" },
            undefined,
            [],
         ],
         [
            "--no-serving-api-enabled",
            {},
            undefined,
            ["--no-serving-api-enabled"],
         ],
      ] as const) {
         it(`runs as role admin, with a warning naming role, given false as ${form}`, async () => {
            const port = await freePort();
            const { child, ports } = await boot(
               { ...env, PUBLISHER_ADMIN_PORT: String(port) },
               configText,
               { args: [...args] },
            );
            await adminReady(port);
            expect(
               await answers(`http://127.0.0.1:${ports.main}/health`),
            ).toBeNull();
            child.kill();
            await child.exited;
            const err = await new Response(child.stderr).text();
            const out = await new Response(child.stdout).text();
            expect(err + out).toContain("is deprecated:");
            expect(err + out).toContain("(role)");
         });
      }

      it("fails startup naming both when it disagrees with role, and opens nothing", async () => {
         const { child, root } = await boot(
            {
               PUBLISHER_ADMIN_PORT: String(await freePort()),
               PUBLISHER_SERVING_API_ENABLED: "false",
               PUBLISHER_ROLE: "serve",
            },
            undefined,
         );
         const { code, output } = await exitOf(child);
         expect(code).not.toBe(0);
         expect(output).toContain("PUBLISHER_SERVING_API_ENABLED");
         expect(output).toContain("PUBLISHER_ROLE");
         expect(output).toContain("PUBLISHER_INIT_FAILED");
         // Refused before the logger or storage loads: nothing is in the root.
         expect(readdirSync(root)).toEqual([]);
      });

      it("warns and boots given true, as a copy of the old example config carried it", async () => {
         const { child, ports } = await boot(
            {},
            JSON.stringify({ servingApiEnabled: true }),
         );
         await untilReady(
            `http://127.0.0.1:${ports.main}/health/readiness`,
            "server",
         );
         expect(
            await answers(`http://127.0.0.1:${ports.mcp}/mcp`),
         ).not.toBeNull();
         child.kill();
         await child.exited;
         const err = await new Response(child.stderr).text();
         const out = await new Response(child.stdout).text();
         expect(err + out).toContain(
            "is ignored: servingApiEnabled is deprecated, replaced by `role`",
         );
      });
   });

   it("refuses a flag that is not a boolean", async () => {
      const { child } = await boot(
         {},
         JSON.stringify({ adminApiEnabled: "no", environments: [] }),
      );
      const { code, output } = await exitOf(child);
      expect(code).not.toBe(0);
      expect(output).toContain("adminApiEnabled from ");
      expect(output).toContain(
         'expected true or false as a JSON boolean, or a ${VAR} reference to one, got "no"',
      );
   });
});
