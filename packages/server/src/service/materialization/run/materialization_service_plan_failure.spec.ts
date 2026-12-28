// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * What a run whose plan did not compile fails with (materialization_service.ts,
 * `planFailureOf`): a failure to retry only where a connection the package
 * itself reads is away. Any other package keeps its own error.
 */

import { MalloyError } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { ConnectionFailedError } from "../../../errors";
import { ExtractUnboundError } from "../../extracts/extract_binding";
import { planFailureOf } from "./materialization_service";

const AWAY =
   'IO Error: Unable to connect to Postgres at "host=h port=5 dbname=c": connection to server at "h" (10.0.0.1), port 5 failed: Connection refused\n';

/** A package that reads `reads`, where the databases of `away` are down. */
function packageOf({ reads, away }: { reads: string[]; away: string[] }) {
   const opened: string[] = [];
   const pkg = {
      getPackageName: () => "p",
      readsConnection: async (name: string) => reads.includes(name),
      getMalloyConnection: async (name: string) => {
         opened.push(name);
         if (away.includes(name)) throw new Error(AWAY);
         return {} as never;
      },
   };
   return { pkg, opened };
}

describe("the error of a run whose plan did not compile", () => {
   const mistake = new MalloyError("'amout' is not defined", []);
   const names = ["other", "own"];

   it("is one to retry where a connection the package reads is away", async () => {
      const { pkg } = packageOf({ reads: ["own"], away: ["own"] });
      // An extract is not bound where its package could not be scanned.
      const unbound = new ExtractUnboundError("m.malloy");
      for (const error of [mistake, unbound]) {
         const failure = await planFailureOf(error, pkg, names);
         expect(failure).toBeInstanceOf(ConnectionFailedError);
         expect((failure as Error).message).toBe(
            "connection 'own' could not reach its database, so nothing was built. Build again once the database answers",
         );
      }
   });

   it("is the compile's own where only a connection the package does not read is away", async () => {
      const { pkg, opened } = packageOf({ reads: ["own"], away: ["other"] });
      expect(await planFailureOf(mistake, pkg, names)).toBe(mistake);
      expect(opened).toEqual(["own"]);
   });

   it("is the run's own, with no connection opened, for a stopped run or an error that is not the compile's", async () => {
      const { pkg, opened } = packageOf({ reads: names, away: names });
      const stopped = AbortSignal.abort();
      expect(await planFailureOf(mistake, pkg, names, stopped)).toBe(mistake);
      const other = new Error("no");
      expect(await planFailureOf(other, pkg, names)).toBe(other);
      expect(opened).toEqual([]);
   });
});
