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
import { installVariables } from "../../../src/test_helpers/settings_env";

const ENV_NAME = "mcp-version-pin-env";
const PKG = "pinned";
/** Published under `explicit` promotion, so it has a version and no `latest`. */
const HELD = "held";

let mcpEnv: McpE2ETestEnvironment | undefined;
let rest: (RestE2EEnv & { stop(): Promise<void> }) | undefined;
let mcp: Client;
let root = "";

function writePackage(
   dir: string,
   version: string,
   answer: number,
   name = PKG,
): string {
   fs.mkdirSync(dir, { recursive: true });
   fs.writeFileSync(
      path.join(dir, "publisher.json"),
      JSON.stringify({ name, version }),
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

async function publish(
   name: string,
   version: string,
   answer: number,
): Promise<number> {
   const res = await fetch(
      `${rest!.baseUrl}/api/v0/environments/${ENV_NAME}/packages`,
      {
         method: "POST",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({
            name,
            location: writePackage(
               path.join(root, `${name}-${version}`),
               version,
               answer,
               name,
            ),
         }),
      },
   );
   return res.status;
}

async function setLatest(name: string, version: string): Promise<void> {
   const res = await fetch(
      `${rest!.baseUrl}/api/v0/environments/${ENV_NAME}/packages/${name}/latest`,
      {
         method: "PUT",
         headers: { "content-type": "application/json" },
         body: JSON.stringify({ version }),
      },
   );
   expect(res.status).toBe(200);
}

function query(version?: string, packageName = PKG) {
   return call("execute_query", {
      environmentName: ENV_NAME,
      packageName,
      modelPath: "model.malloy",
      query: "run: numbers -> which_version",
      ...(version !== undefined ? { version } : {}),
   });
}

function scope(
   version: string | undefined,
   extra: Record<string, string> = {},
   packageName = PKG,
) {
   return [
      {
         environment: ENV_NAME,
         package: packageName,
         ...(version !== undefined ? { version } : {}),
         ...extra,
      },
   ];
}

/** A field listing of the package: no search text, so nothing is ranked. */
function listFields(
   version?: string,
   extra: Record<string, string> = {},
   packageName = PKG,
) {
   return call("get_context", {
      search_targets: [{ target_type: "dimension" }],
      scopes: scope(version, extra, packageName),
   });
}

function search(
   version?: string,
   target: Record<string, string> = {
      target_type: "dimension",
      search_text: "only in v",
   },
   packageName = PKG,
) {
   return call("get_context", {
      search_targets: [target],
      scopes: scope(version, {}, packageName),
   });
}

/**
 * A search once latest's index is built. The first search after a publish
 * answers `retrieval: "indexing"` with no sources while the build runs.
 */
async function searchWhenIndexed(version?: string) {
   const deadline = Date.now() + 60_000;
   for (;;) {
      const answer = await search(version);
      if (answer.body.retrieval !== "indexing" || Date.now() > deadline) {
         return answer;
      }
      await new Promise((resolve) => setTimeout(resolve, 250));
   }
}

function namesOf(body: Record<string, unknown>): string[] {
   return cards(body).flatMap((c) => (c.entities ?? []).map((e) => e.name));
}

const SEARCH_REFUSED = "A search reads only the package's latest version";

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
      // Build metadata: below 2.0.0, so `latest` stays where it is.
      expect(await publish(PKG, "1.0.0+b7", 7)).toBe(200);
      // Under `explicit` promotion a publish never moves `latest`, so this
      // package has a version and no `latest`.
      const restore = installVariables({
         PUBLISHER_VERSION_PROMOTION: "explicit",
      });
      try {
         expect(await publish(HELD, "1.0.0", 3)).toBe(200);
      } finally {
         restore();
      }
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
      expect(String(body.error)).toContain(SEARCH_REFUSED);
      expect(body.sources).toEqual([]);
   });

   it("a value search of a version other than latest is refused too", async () => {
      const { isError, body } = await search("1.0.0", {
         target_type: "dimensional_value",
         search_text: "1",
      });
      expect(isError).toBe(true);
      expect(String(body.error)).toContain(SEARCH_REFUSED);
      expect(body.sources).toEqual([]);
   });

   it("a ranked search that names latest, or names none, answers from latest", async () => {
      for (const version of [undefined, "2.0.0", "latest"]) {
         const { isError, body } = await searchWhenIndexed(version);
         expect(isError).toBe(false);
         expect(cards(body).length).toBeGreaterThan(0);
         for (const card of cards(body)) {
            expect(card.source_info.resource_id.version).toBe("2.0.0");
         }
         expect(namesOf(body)).toContain("only_in_v2");
         expect(namesOf(body)).not.toContain("only_in_v1");
      }
   });

   it("a source-scoped listing reads the named version", async () => {
      const { isError, body } = await listFields("1.0.0", {
         source: "numbers",
      });
      expect(isError).toBe(false);
      for (const card of cards(body)) {
         expect(card.source_info.resource_id.version).toBe("1.0.0");
      }
      expect(namesOf(body)).toContain("only_in_v1");
      expect(namesOf(body)).not.toContain("only_in_v2");
   });

   it("a version with build metadata is its own version", async () => {
      const queried = await query("1.0.0+b7");
      expect(queried.isError).toBe(false);
      expect(queried.body.version).toBe("1.0.0+b7");
      expect((queried.body.rows as { answer: number }[])[0].answer).toBe(7);
      const listed = await listFields("1.0.0+b7");
      for (const card of cards(listed.body)) {
         expect(card.source_info.resource_id.version).toBe("1.0.0+b7");
      }
      expect(namesOf(listed.body)).toContain("only_in_v7");
   });

   describe("a package with versions and no latest", () => {
      it("refuses a search of a named version as not latest, not as an internal error", async () => {
         const { isError, body } = await search("1.0.0", undefined, HELD);
         expect(isError).toBe(true);
         expect(String(body.error)).toContain(
            "A search reads only the package's latest version, and this package has none yet",
         );
         expect(body.sources).toEqual([]);
      });

      it("lists and queries the named version", async () => {
         const listed = await listFields("1.0.0", {}, HELD);
         expect(listed.isError).toBe(false);
         expect(namesOf(listed.body)).toContain("only_in_v3");
         const queried = await query("1.0.0", HELD);
         expect(queried.body.version).toBe("1.0.0");
         expect((queried.body.rows as { answer: number }[])[0].answer).toBe(3);
      });

      it("refuses a call that names no version, naming each tool's own version argument", async () => {
         const queried = await query(undefined, HELD);
         expect(queried.isError).toBe(true);
         expect(queried.body.reason).toBe("VERSION_NOT_FOUND");
         expect(String(queried.body.suggestions)).toContain(
            "none is latest. Name one in `version`",
         );
         const listed = await listFields(undefined, {}, HELD);
         expect(listed.isError).toBe(true);
         expect(listed.body.reason).toBe("VERSION_NOT_FOUND");
         expect(String(listed.body.suggestions)).toContain(
            "none is latest. Name one in `scopes[].version`",
         );
      });
   });

   // Last: it moves `latest`, and puts it back.
   it("follows latest when it moves", async () => {
      await setLatest(PKG, "1.0.0");
      try {
         const queried = await query();
         expect(queried.body.version).toBe("1.0.0");
         expect((queried.body.rows as { answer: number }[])[0].answer).toBe(1);
         const listed = await listFields();
         for (const card of cards(listed.body)) {
            expect(card.source_info.resource_id.version).toBe("1.0.0");
         }
         expect(namesOf(listed.body)).toContain("only_in_v1");
         // 2.0.0 is no longer latest, so a search naming it is refused.
         expect(String((await search("2.0.0")).body.error)).toContain(
            SEARCH_REFUSED,
         );
      } finally {
         await setLatest(PKG, "2.0.0");
      }
   });
});
