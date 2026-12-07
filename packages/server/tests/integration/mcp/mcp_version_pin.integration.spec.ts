// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * get_context and execute_query answer from the version a call names, and
 * from `latest` when it names none. Three versions of one package are
 * published: each model answers with its own number and has a field only it
 * declares, so what a tool returns proves which version's model it read.
 * 0.5.0 is archived, 1.0.0 is an older version in service, and 2.0.0 is
 * `latest`.
 */

import type { Client } from "@modelcontextprotocol/sdk/client/index.js";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   cleanupE2ETestEnvironment,
   setupE2ETestEnvironment,
   type McpE2ETestEnvironment,
} from "../../harness/mcp_test_setup";
import {
   deleteLeftoverEnvironment,
   startRestE2E,
   type RestE2EEnv,
} from "../../harness/rest_e2e";

const ENV_NAME = "mcp-version-pin-env";
const PKG = "pinned";

let mcpEnv: McpE2ETestEnvironment | undefined;
let rest: (RestE2EEnv & { stop(): Promise<void> }) | undefined;
let mcp: Client;
let root = "";

function writePackage(dir: string, version: string, answer: number): string {
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify({ name: PKG, version }),
   );
   fs.writeFileSync(
      path.join(dir, "model.malloy"),
      `source: numbers is duckdb.sql("SELECT ${answer} AS answer") extend {\n` +
         `  dimension: only_in_v${answer} is answer + 0\n` +
         `  view: which_version is { select: answer }\n}\n`,
   );
   return dir;
}

type Block = { type: string; resource?: { text: string } };

/** The JSON a tool call answered with, and whether it is an error. */
async function call(
   name: string,
   args: Record<string, unknown>,
): Promise<{ isError: boolean; body: Record<string, unknown> }> {
   const result = await mcp.callTool({ name, arguments: args });
   const block = (result.content as Block[])[0];
   return {
      isError: result.isError === true,
      body: JSON.parse(block.resource!.text) as Record<string, unknown>,
   };
}

function query(version?: string) {
   return call("execute_query", {
      environmentName: ENV_NAME,
      packageName: PKG,
      modelPath: "model.malloy",
      query: "run: numbers -> which_version",
      ...(version !== undefined ? { version } : {}),
   });
}

/** A field listing of the package: no search text, so nothing is ranked. */
function listFields(version?: string) {
   return call("get_context", {
      search_targets: [{ target_type: "dimension" }],
      scopes: [
         {
            environment: ENV_NAME,
            package: PKG,
            ...(version !== undefined ? { version } : {}),
         },
      ],
   });
}

function search(version?: string) {
   return call("get_context", {
      search_targets: [{ target_type: "dimension", search_text: "answer" }],
      scopes: [
         {
            environment: ENV_NAME,
            package: PKG,
            ...(version !== undefined ? { version } : {}),
         },
      ],
   });
}

type Card = {
   source_info: { resource_id: Record<string, string> };
   entities?: { name: string }[];
};

function cards(body: Record<string, unknown>): Card[] {
   return body.sources as Card[];
}

describe("MCP tools pinned to a package version", () => {
   beforeAll(async () => {
      root = fs.realpathSync(
         fs.mkdtempSync(path.join(os.tmpdir(), "mcp-version-pin-")),
      );
      mcpEnv = await setupE2ETestEnvironment();
      mcp = mcpEnv.mcpClient;
      rest = await startRestE2E();
      const base = rest.baseUrl;
      await deleteLeftoverEnvironment(base, ENV_NAME);
      const created = await fetch(`${base}/api/v0/environments`, {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({
            name: ENV_NAME,
            packages: [],
            connections: [],
         }),
      });
      expect(created.status).toBeLessThan(300);
      for (const [version, answer] of [
         ["0.5.0", 5],
         ["1.0.0", 1],
         ["2.0.0", 2],
      ] as const) {
         const res = await fetch(
            `${base}/api/v0/environments/${ENV_NAME}/packages`,
            {
               method: "POST",
               headers: { "content-type": "application/json" },
               body: JSON.stringify({
                  name: PKG,
                  location: writePackage(
                     path.join(root, `v${answer}`),
                     version,
                     answer,
                  ),
               }),
            },
         );
         expect(res.status).toBe(200);
      }
      const archived = await fetch(
         `${base}/api/v0/environments/${ENV_NAME}/packages/${PKG}/versions/0.5.0`,
         {
            method: "PATCH",
            headers: { "content-type": "application/json" },
            body: JSON.stringify({ archiveStatus: "archive" }),
         },
      );
      expect(archived.status).toBe(200);
   }, 180_000);

   afterAll(async () => {
      if (rest) {
         await fetch(`${rest.baseUrl}/api/v0/environments/${ENV_NAME}`, {
            method: "DELETE",
         }).catch(() => undefined);
         await rest.stop();
      }
      if (mcpEnv) await cleanupE2ETestEnvironment(mcpEnv);
      fs.rmSync(root, { recursive: true, force: true });
   });

   it("execute_query answers from latest when no version is named, and says which", async () => {
      const { isError, body } = await query();
      expect(isError).toBe(false);
      expect(body.version).toBe("2.0.0");
      expect((body.rows as { answer: number }[])[0].answer).toBe(2);
   });

   it("execute_query answers from the named version", async () => {
      const { isError, body } = await query("1.0.0");
      expect(isError).toBe(false);
      expect(body.version).toBe("1.0.0");
      expect((body.rows as { answer: number }[])[0].answer).toBe(1);
      // `latest` names latest, as REST reads it.
      expect((await query("latest")).body.version).toBe("2.0.0");
   });

   it("execute_query refuses a version it cannot serve, with REST's reason", async () => {
      const cases: [string, string][] = [
         ["9.9.9", "VERSION_NOT_FOUND"],
         ["v1.0.0", "VERSION_ID_INVALID"],
         ["0.5.0", "VERSION_ARCHIVED"],
      ];
      for (const [version, reason] of cases) {
         const { isError, body } = await query(version);
         expect(isError).toBe(true);
         expect(body.reason).toBe(reason);
         expect(String(body.suggestions)).toContain("resource_id.version");
      }
   });

   it("a get_context listing reads the named version's model, and each card names it", async () => {
      const older = await listFields("1.0.0");
      expect(older.isError).toBe(false);
      const olderCards = cards(older.body);
      expect(olderCards.length).toBeGreaterThan(0);
      for (const card of olderCards) {
         expect(card.source_info.resource_id.version).toBe("1.0.0");
      }
      const olderNames = olderCards.flatMap((c) =>
         (c.entities ?? []).map((e) => e.name),
      );
      expect(olderNames).toContain("only_in_v1");
      expect(olderNames).not.toContain("only_in_v2");

      const latest = await listFields();
      const latestCards = cards(latest.body);
      for (const card of latestCards) {
         expect(card.source_info.resource_id.version).toBe("2.0.0");
      }
      const latestNames = latestCards.flatMap((c) =>
         (c.entities ?? []).map((e) => e.name),
      );
      expect(latestNames).toContain("only_in_v2");
      expect(latestNames).not.toContain("only_in_v1");
   });

   it("get_context refuses a version it cannot serve, with REST's reason", async () => {
      const missing = await listFields("9.9.9");
      expect(missing.isError).toBe(true);
      expect(missing.body.reason).toBe("VERSION_NOT_FOUND");
      const archived = await listFields("0.5.0");
      expect(archived.isError).toBe(true);
      expect(archived.body.reason).toBe("VERSION_ARCHIVED");
   });

   it("a ranked search of a version other than latest is refused, not answered from latest", async () => {
      const { isError, body } = await search("1.0.0");
      expect(isError).toBe(true);
      expect(String(body.error)).toContain(
         "A search reads only the package's latest version",
      );
      expect(body.sources).toEqual([]);
   });

   it("a ranked search that names latest's own version runs", async () => {
      for (const version of [undefined, "2.0.0", "latest"]) {
         const { body } = await search(version);
         expect(String(body.error ?? "")).not.toContain(
            "A search reads only the package's latest version",
         );
      }
   });
});
