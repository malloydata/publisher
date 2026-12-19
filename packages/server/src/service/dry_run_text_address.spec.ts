// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A versioned dry run plans its stored tables' text addresses as the
 * version's load and runs do: over the file manifest the publish would
 * keep, so a package file a source reads as a table folds by content,
 * never by the version's id.
 */
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs/promises";
import * as os from "os";
import * as path from "path";
import { Environment } from "./environment/environment";

const MODEL = `##! experimental { persistence }
#(materialize)
source: s is duckdb.table('d.csv') -> { group_by: a }
`;

describe("a versioned dry run", () => {
   let rootDir: string;
   let env: Environment;

   beforeAll(async () => {
      rootDir = await fs.mkdtemp(
         path.join(os.tmpdir(), "publisher-dryrun-ta-"),
      );
      const envPath = path.join(rootDir, "env");
      await fs.mkdir(envPath, { recursive: true });
      env = await Environment.create("testEnv", envPath, []);
   });

   afterAll(async () => {
      await env.closeAllConnections().catch(() => undefined);
      await fs.rm(rootDir, { recursive: true, force: true }).catch(() => {});
   });

   /** The planned address of `s` in a dry run of `version` with `csv`. */
   const addressOf = (version: string, csv: string) =>
      env.dryRunInstall(
         "pkg",
         async (staging) => {
            await fs.mkdir(staging, { recursive: true });
            await fs.writeFile(
               path.join(staging, "publisher.json"),
               JSON.stringify({ name: "pkg", version }),
            );
            await fs.writeFile(path.join(staging, "m.malloy"), MODEL);
            await fs.writeFile(path.join(staging, "d.csv"), csv);
         },
         {
            readVersion: true,
            describe: (pkg) =>
               Object.values(pkg.getBuildPlan()?.sources ?? {}).map(
                  (s) => s.sourceEntityId,
               ),
         },
      );

   it("folds the version's files by content, not its id", async () => {
      const one = await addressOf("1.0.0", "a\n1\n");
      expect(one).toHaveLength(1);
      // Another version of the same files: the same address.
      expect(await addressOf("2.0.0", "a\n1\n")).toEqual(one);
      // A file the source reads, changed: another.
      expect(await addressOf("1.0.0", "a\n2\n")).not.toEqual(one);
   });
});
