// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/// <reference types="bun-types" />

/**
 * Where the warnings of a package's access rules are shown, on a real
 * server: a read of a published version leaves them out and says so the same
 * way for every package; the answers to a publish, its dry run and a manifest
 * bind carry them, and so do `--check`, the server's log, and a read of a
 * package served in watch mode.
 */

import { afterEach, describe, expect, it, setDefaultTimeout } from "bun:test";
import fs from "fs";
import path from "path";
import {
   spawnServer,
   type SpawnedServer,
   writeSourcePackage,
} from "../../harness/spawn_server";

setDefaultTimeout(150_000);

const ENV = "shown";
const THREE = [
   "access-rule-answers-live",
   "access-rule-over-extract",
   "given-may-be-access-rule",
];
const RULED = `##! experimental.givens
given: ONE :: string
given: ORG :: string
source: t is duckdb.sql("SELECT 'A' AS org, 1 AS n")
#(access_filter) gate = $ONE
#(materialize)
source: computed is t -> { group_by: org; aggregate: m is n.sum() } -> { select: gate is concat(org, ''), m } extend { measure: total is m.sum() }
#(materialize)
source: as_text is t extend { where: org::string = $ORG measure: total is n.sum() }
`;
const PLAIN = `source: t is duckdb.sql("SELECT 'A' AS org, 1 AS n")
#(materialize)
source: totals is t -> { group_by: org; aggregate: m is n.sum() }
`;
const FOUND = ["access-rule-answers-live", "given-may-be-access-rule"];

type Answer = {
   warnings?: { code?: string }[];
   accessRuleWarnings?: string;
};

describe("where the warnings of a package's access rules are shown", () => {
   let server: SpawnedServer | undefined;
   const cleanups: (() => void)[] = [];

   afterEach(async () => {
      await server?.stop();
      server = undefined;
      while (cleanups.length > 0) cleanups.pop()!();
   });

   const source = (name: string, model: string) => {
      const pkg = writeSourcePackage(name, { "model.malloy": model });
      fs.writeFileSync(
         path.join(pkg.dir, "publisher.json"),
         JSON.stringify({
            name,
            version: "1.0.0",
            materialization: { scope: "package" },
         }),
      );
      cleanups.push(pkg.cleanup);
      return pkg.dir;
   };
   const config = () => ({
      frozenConfig: false,
      environments: [
         {
            name: ENV,
            packages: [
               { name: "ruled", location: source("ruled", RULED) },
               { name: "plain", location: source("plain", PLAIN) },
            ],
            connections: [],
         },
      ],
   });
   const call = async (route: string, init?: RequestInit) => {
      const answer = await fetch(`${server!.baseUrl}/api/v0${route}`, {
         ...init,
         headers: { "content-type": "application/json" },
      });
      const text = await answer.text();
      expect({ route, status: answer.status }).toEqual({ route, status: 200 });
      return text;
   };
   const three = (text: string) =>
      THREE.filter((code) => text.includes(code)).sort();
   const shown = (text: string) =>
      (JSON.parse(text) as Answer).accessRuleWarnings;
   const packages = `/environments/${ENV}/packages`;

   it("a read of a published version leaves them out; a publish, a dry run and a bind answer with them; the log has them", async () => {
      server = await spawnServer({ config: config() });
      await server.waitUntilServing();

      const read = await call(`${packages}/ruled`);
      const plain = await call(`${packages}/plain`);
      expect(three(read)).toEqual([]);
      // The same for a package that has none.
      expect(shown(read)).toBe("withheld");
      expect(shown(plain)).toBe("withheld");
      const reloaded = await call(`${packages}/ruled?reload=true`);
      expect(three(reloaded)).toEqual([]);
      expect(shown(reloaded)).toBe("withheld");
      for (const route of [
         packages,
         `/environments/${ENV}`,
         "/status",
         `${packages}/ruled/models`,
         `${packages}/ruled/models/model.malloy`,
         `${packages}/ruled/versions`,
      ]) {
         expect({ route, codes: three(await call(route)) }).toEqual({
            route,
            codes: [],
         });
      }

      const again = JSON.stringify({
         name: "ruled-again",
         location: source("ruled-again", RULED),
      });
      const dryRun = await call(`${packages}?dryRun=true`, {
         method: "POST",
         body: again,
      });
      expect(three(dryRun)).toEqual(FOUND);
      expect(shown(dryRun)).toBe("included");
      const published = await call(packages, { method: "POST", body: again });
      expect(three(published)).toEqual(FOUND);
      expect(shown(published)).toBe("included");
      const bound = await call(
         `${packages}/ruled-again/versions/1.0.0/manifest`,
         { method: "PUT", body: JSON.stringify({ manifestLocation: null }) },
      );
      expect(three(bound)).toEqual(FOUND);
      expect(shown(bound)).toBe("included");
      // Read again, the version that was just published leaves them out.
      expect(three(await call(`${packages}/ruled-again`))).toEqual([]);

      const logged = server
         .output()
         .split("\n")
         .filter((line) =>
            line.includes("A warning of an access rule of a package"),
         );
      for (const name of ["ruled", "ruled-again"]) {
         const lines = logged.filter((line) =>
            line.includes(`"packageName":"${name}"`),
         );
         // One line for each code and source, however often it was read or bound.
         expect({ name, codes: lines.flatMap(three) }).toEqual({
            name,
            codes: [...FOUND].reverse(),
         });
      }
      expect(logged.filter((line) => line.includes('"plain"'))).toEqual([]);
   });

   it("a read of a package served in watch mode carries them", async () => {
      server = await spawnServer({
         config: config(),
         args: ["--watch-env", ENV],
      });
      await server.waitUntilServing();
      const read = await call(`${packages}/ruled`);
      expect(three(read)).toEqual(FOUND);
      expect(shown(read)).toBe("included");
      expect(shown(await call(`${packages}/plain`))).toBe("included");
      const reloaded = await call(`${packages}/ruled?reload=true`);
      expect(three(reloaded)).toEqual(FOUND);
      expect(three(await call("/status"))).toEqual([]);
      expect(three(await call(packages))).toEqual([]);
   });

   it("--check prints them", async () => {
      server = await spawnServer({
         config: config(),
         env: { GITHUB_ACTIONS: undefined },
         args: ["--check"],
      });
      expect(await server.waitForExit(120_000)).toBe(0);
      const lines = server
         .stdout()
         .split(/\r?\n/)
         .filter((line) => line.includes(": warning: "));
      expect(lines.map((line) => /: warning: (\w+): /.exec(line)?.[1])).toEqual(
         ["as_text", "computed"],
      );
   });
});
