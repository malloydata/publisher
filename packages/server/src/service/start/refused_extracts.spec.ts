// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A version whose extracts are refused: what a query of it hears, what its author
 * and the operator read, and which refusals are tried again.
 */

import { unloadVersion } from "../../test_helpers/unload_version";
import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import { PackageController } from "../../controller/package.controller";
import {
   ExtractDeclarationsRefusedError,
   internalErrorToHttpError,
} from "../../errors";
import { registerExecuteQueryTool } from "../../mcp/tools/execute_query_tool";
import { type HeldServer, heldServer } from "../../test_helpers/held_server";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { testFileURL } from "../../test_helpers/test_file_url";
import { testRetrieval } from "../../test_helpers/test_retrieval";
import { QueryUseCase, REST_QUERY_OPTIONS } from "../../usecases/query";
import { NotMadeError } from "../compile/saves/kept_versions";
import { VersionRef } from "../core/identity";
import type { StartingEnvironment } from "../environment/environment";
import { QuerySlots } from "../query/query_concurrency";
import type { PackageLookup } from "../server_root/environment_ports";
import type { EnvironmentStore } from "../server_root/environment_store";
import { asNotMade } from "./kept_contracts";

const PLAIN = {
   "orders.malloy": `source: orders is warehouse.table('orders') extend { measure: n is count() }`,
};
const extractInto = (into: string) => ({
   "orders.malloy": `${PLAIN["orders.malloy"]}
#(extract) into="${into}"
query: secret_copy is warehouse.table('orders') -> { select: ssn }`,
});
/** No connection of the environment is named so: an edit of them can cure it. */
const NO_DESTINATION = extractInto("nowhere.secret_target");
/** Only the package's text can cure it. */
const BAD_TEXT = extractInto("nowhere.not a table");
const KEY = ["pkg", "1.0.0"] as const;
const NAME = {
   environmentName: "e1",
   packageName: KEY[0],
   versionId: KEY[1],
};
/** What a query's caller must not read of the refusal. */
const DETAILS = /secret_copy|secret_target|nowhere|not a table|orders\.malloy/;

let stand: HeldServer;
let told: Partial<StartingEnvironment>;
beforeEach(async () => {
   told = {};
   stand = await heldServer(undefined, () => told);
});
afterEach(() => stand.close());

const environment = () => stand.server.environment;
const versions = () => environment().getVersionService()!;
const thrownBy = (run: Promise<unknown>) =>
   run.then(
      () => {
         throw new Error("It was served.");
      },
      (error: unknown) => error as Error,
   );

/** The version has these files from now on, and nothing is saved of them. */
function hasFiles(files: Record<string, string>): void {
   const folder = path.join(stand.directory, "refused");
   writePackageFiles(folder, files, {
      manifest: { name: KEY[0], version: KEY[1] },
   });
   told = { folderOf: async () => folder };
   for (const each of fs.readdirSync(stand.directory)) {
      if (each !== "refused") {
         fs.rmSync(path.join(stand.directory, each), { recursive: true });
      }
   }
}

/** Published with no extract; the server then finds `files` in its folder. */
async function lostAndFound(files: Record<string, string>): Promise<void> {
   await stand.server.publish(PLAIN);
   hasFiles(files);
   stand.held.release(NAME);
   unloadVersion(environment(), ...KEY);
}

const lookup = () =>
   ({ getEnvironment: async () => environment() }) as unknown as PackageLookup;

async function overRest(): Promise<{ status: number; text: string }> {
   const error = await thrownBy(
      new QueryUseCase(lookup(), new QuerySlots()).run(
         {
            environmentName: "e1",
            packageName: KEY[0],
            modelPath: "orders.malloy",
            query: "run: orders -> n",
            version: VersionRef.parse(KEY[1]),
            identity: {},
         },
         { ...REST_QUERY_OPTIONS, shape: "compact", querySlotLabel: "q" },
         () => "rows",
      ),
   );
   const { status, json } = internalErrorToHttpError(error, { log: false });
   return { status, text: JSON.stringify(json) };
}

async function overMcp(): Promise<string> {
   let handler!: (params: Record<string, unknown>) => Promise<{
      isError?: boolean;
   }>;
   registerExecuteQueryTool(
      {
         registerTool: (_name: string, _config: unknown, h: typeof handler) => {
            handler = h;
         },
      } as never,
      lookup(),
      new QueryUseCase(lookup(), new QuerySlots()),
   );
   const answer = await handler({
      environmentName: "e1",
      packageName: KEY[0],
      versionId: KEY[1],
      modelPath: "orders.malloy",
      query: "run: orders -> n",
   });
   expect(answer.isError).toBe(true);
   return JSON.stringify(answer);
}

const inStatus = async () =>
   JSON.stringify(await environment().describeServingState(KEY[0]));

const packages = () => {
   const store = lookup() as unknown as EnvironmentStore;
   return new PackageController(store, testRetrieval(store));
};
const reload = async () =>
   JSON.stringify(
      internalErrorToHttpError(
         await thrownBy(
            packages().reloadPackage(
               "e1",
               KEY[0],
               "rest",
               VersionRef.parse(KEY[1]),
            ),
         ),
         { log: false },
      ).json,
   );

describe.each([
   [
      "of the package's text",
      BAD_TEXT,
      "extract-into-invalid",
      "author",
      "secret_copy",
      { status: 400, retry: "none" },
   ],
   [
      "of a connection",
      NO_DESTINATION,
      "extract-destination-unconfigured",
      "operator",
      "nowhere.secret_target",
      { status: 503, retry: "same_target" },
   ],
] as const)("a refusal %s", (_, files, code, who, detail, answer) => {
   it("tells a query its codes and what to do, over REST and MCP", async () => {
      await lostAndFound(files);
      // The first query, which loads the version, and one that finds it held.
      for (let i = 0; i < 2; i++) {
         const { status, text } = await overRest();
         expect(status).toBe(answer.status);
         expect(JSON.parse(text).retry).toBe(answer.retry);
         const mcp = await overMcp();
         expect(mcp.replaceAll("\\", "")).toContain(
            `"retry":"${answer.retry}"`,
         );
         for (const heard of [text, mcp]) {
            expect(heard).toContain(code);
            expect(heard).toContain(who);
            expect(heard).not.toMatch(DETAILS);
         }
      }
   }, 60_000);

   it("is whole in /status, at a reload and at a publish", async () => {
      await lostAndFound(files);
      expect(
         JSON.parse((await overRest()).text).extractFindings,
      ).toBeUndefined();
      const reloaded = await reload();
      expect(JSON.parse(reloaded).code).toBe(answer.status);
      // A lasting refusal has its findings as fields too, as at a publish.
      expect(JSON.parse(reloaded).extractFindings?.[0].code).toBe(
         answer.status === 400 ? code : undefined,
      );
      for (const text of [await inStatus(), reloaded]) {
         expect(text).toContain(code);
         expect(text).toContain(detail);
         expect(text).not.toContain(stand.directory);
      }
      const source = path.join(stand.directory, "source");
      writePackageFiles(source, files, {
         manifest: { name: KEY[0], version: "2.0.0" },
      });
      const published = await thrownBy(
         versions().publish(
            KEY[0],
            (staging) => fs.promises.cp(source, staging, { recursive: true }),
            { sourceLocation: source, promotion: "on-publish" },
         ),
      );
      expect(String(published)).toContain(code);
      expect(String(published)).toContain(detail);
   }, 60_000);
});

it.each([
   ["fails to load", BAD_TEXT],
   ["loads", PLAIN],
])(
   "holds nothing of a version that is deleted while it %s",
   async (_, files) => {
      await lostAndFound(files);
      // Its row is gone once it is loaded; its delete found nothing to release.
      told = { ...told, versions: async () => [] };
      const row = await versions().getVersion(...KEY);
      expect((await thrownBy(stand.held.load("e1", row))).message).toContain(
         "removed while it was loaded",
      );
      expect(stand.held.all()).toEqual([]);
   },
   60_000,
);

describe("a later capture of a version that answers", () => {
   const answersThen = async (files: Record<string, string>) => {
      await stand.server.publish(PLAIN);
      const before = stand.held.get(NAME)!;
      if (before.state !== "loaded") throw new Error(before.state);
      hasFiles(files);
      told = { ...told, contractOf: async () => ({ state: "none" }) };
      stand.held.hold({ ...before, uncaptured: true });
      return stand.held.tryNow(NAME);
   };

   it("stops it where the package's text is refused", async () => {
      expect(await answersThen(BAD_TEXT)).toMatchObject({
         state: "failed",
         isRefused: true,
      });
      expect((await overRest()).text).toContain("extract-into-invalid");
   }, 60_000);

   it("lets it go on where a connection is why, and tries again", async () => {
      expect(await answersThen(NO_DESTINATION)).toMatchObject({
         state: "loaded",
         uncaptured: true,
      });
      expect((await versions().getLoaded(...KEY))!.loaded).toBeDefined();
      hasFiles(PLAIN);
      told = { ...told, contractOf: async () => ({ state: "none" }) };
      const after = await stand.held.tryNow(NAME);
      expect(after).toMatchObject({ state: "loaded" });
      expect(after).not.toHaveProperty("uncaptured", true);
   }, 60_000);
});

describe("what is kept of a refusal", () => {
   const refusedFor = (...findings: { code: string; into?: object }[]) => {
      const folder = path.join(stand.directory, "e1", "pkg");
      try {
         return asNotMade(folder)(
            new ExtractDeclarationsRefusedError(
               `q reads the file ${folder}/data/a.csv, and ${testFileURL("/srv/other/b.csv")}`,
               findings as never,
            ),
         );
      } catch (error) {
         if (!(error instanceof NotMadeError)) throw error;
         return error;
      }
   };

   it("names no path of the server", () => {
      expect(refusedFor({ code: "extract-invalid" }).message).toBe(
         "q reads the file data/a.csv, and <outside package>",
      );
   });

   it.each([
      "extract-connection-identity-incomplete",
      "extract-destination-unconfigured",
      "extract-file-outside-package",
      "extract-origin-unconfigured",
      "extract-origin-unsupported",
      "extract-table-unqualified",
   ])("is tried again for %s, alone and not beside another", (code) => {
      expect(refusedFor({ code })).toMatchObject({ triesAgain: true });
      expect(refusedFor({ code }).isRefused).toBeUndefined();
      expect(refusedFor({ code }, { code: "extract-refined" })).toMatchObject({
         isRefused: true,
         triesAgain: undefined,
      });
   });

   it("is tried again for an into= only where it names a target", () => {
      const code = "extract-into-invalid";
      const into = { connection: "c", table: "t" };
      expect(refusedFor({ code, into })).toMatchObject({ triesAgain: true });
      expect(refusedFor({ code })).toMatchObject({ isRefused: true });
   });
});
