// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import type { Connection } from "@malloydata/malloy";
import { beforeEach, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../logger";
import { inputKey } from "../model/ir/column_reads";
import { type CheckedConnections, ConnectionFit } from "./connection_fit";
import { PackageFit } from "./package_fit";

type Config = NonNullable<ReturnType<CheckedConnections["settings"]>>["config"];

let edits: number;
let config: Config;
/** What the open connection is, by the settings of now; undefined before it is opened. */
let opened: string | undefined;
let open: () => Promise<string>;
let fit: PackageFit;

const edit = (of: Partial<Config>) => {
   edits += 1;
   opened = undefined;
   config = { name: "wh", ...of } as Config;
};
const onProject = (defaultProjectId: string) =>
   edit({ type: "bigquery", bigqueryConnection: { defaultProjectId } });

const fitOver = (clock?: ConstructorParameters<typeof ConnectionFit>[1]) => {
   const connections: CheckedConnections = {
      edits: () => edits,
      settings: (name) =>
         name === "wh" ? { config, editedAt: new Date(0) } : undefined,
      openedDialect: () => opened,
      open: async () => {
         opened = await open();
         return {} as Connection;
      },
   };
   return new PackageFit({
      fit: new ConnectionFit(() => connections, clock),
      compiledFor: {
         readAt: [{ connection: "wh", asked: "d.users", held: "p.d.users" }],
         dialects: [{ name: "wh", dialect: "standardsql" }],
      },
      environment: "e",
      package: "dev",
   });
};
beforeEach(() => {
   edits = 0;
   open = async () => "standardsql";
   onProject("p");
   fit = fitOver();
});

const table = (connection: string, tablePath: string) => ({
   type: "table",
   name: `${connection}:${tablePath}`,
   dialect: "standardsql",
   connection,
   tablePath,
   fields: [],
});
const ask = (runs = true, struct = table("wh", "p.d.users")) =>
   fit.ask(
      { query: { structRef: struct }, contents: {} },
      { sourceName: "users", runs },
   );

const PERMIT = { permit: true as const };

describe("a package with no version", () => {
   it("has nothing to ask while its connections fit it", async () => {
      expect(fit.isWhole()).toBe(true);
      expect(fit.changed()).toEqual([]);
      expect(await ask()).toEqual(PERMIT);
   });

   it("refuses the table that the name leads to now only to what compiles again", async () => {
      onProject("q");
      const now = table("wh", "q.d.users");
      const compiled = (isCompiledAgain: boolean) =>
         fit.ask(
            { query: { structRef: now }, contents: {} },
            { sourceName: "users", runs: true, isCompiledAgain },
         );
      expect(await compiled(true)).toHaveProperty("refused");
      expect(await ask(false, now)).toHaveProperty("refused");
      // A source of the package that names it in full was loaded for it.
      expect(await compiled(false)).toEqual(PERMIT);
      onProject("p");
      expect(await compiled(true)).toEqual(PERMIT);
   });

   it("says what changed once the open connection told its kind", async () => {
      edit({ type: "publisher" });
      expect(await fit.changedOnceOpen()).toEqual([]);
      open = async () => "postgres";
      edit({ type: "publisher" });
      expect(fit.changed()).toEqual([]);
      expect(await fit.changedOnceOpen()).toEqual(["wh"]);
   });

   it("has no reason to give for a connection that is still opening", async () => {
      let now = 0;
      const ends: (() => void)[] = [];
      const clock = {
         now: () => new Date(now),
         after: (ms: number, run: () => void) => {
            ends.push(() => {
               now += ms;
               run();
            });
            return () => {};
         },
      };
      edit({ type: "publisher" });
      open = () => new Promise(() => {});
      fit = fitOver(clock);
      const answer = ask();
      while (ends.length === 0) await Bun.sleep(1);
      ends.forEach((end) => end());
      expect(await answer).toEqual({
         waiting: true,
         unread: "input",
         failed: undefined,
      });
   });

   it("gives no reason of earlier settings, where an edit comes while it waits", async () => {
      open = async () => {
         edit({ type: "publisher" });
         throw new Error("It was down.");
      };
      edit({ type: "publisher" });
      expect(await ask()).toEqual({
         waiting: true,
         unread: "input",
         failed: undefined,
      });
   });

   it("is judged by what an extract reads beside what its query shows", async () => {
      onProject("q");
      const build = (...inputs: string[]) =>
         fit.ask(
            { query: undefined, contents: {}, inputs },
            { sourceName: "copy", runs: true, isCompiledAgain: true },
         );
      expect(await build(inputKey("wh", "p.d.users"))).toHaveProperty(
         "refused",
      );
      expect(await build(inputKey("other", "t"))).toEqual(PERMIT);
   });

   it("tells the caller of no table, project or connection, and the log once for each edit", async () => {
      const warned = spyOn(logger, "warn");
      try {
         onProject("q");
         expect(fit.isWhole()).toBe(false);
         expect(fit.changed()).toEqual(["wh"]);
         const answer = await ask();
         expect(answer).toMatchObject({
            refused: {
               code: "load-table-resolves-elsewhere",
               cause: "connection",
               fixedBy: "operator",
            },
         });
         expect(JSON.stringify(answer)).not.toMatch(/d\.users|"wh"|"[pq]"/);
         await ask();
         expect(
            (warned.mock.calls as unknown[][]).map(([, of]) => of),
         ).toMatchObject([
            {
               connection: "wh",
               asked: "d.users",
               held: "p.d.users",
               now: "q.d.users",
            },
         ]);
         onProject("r");
         await ask();
         expect(warned).toHaveBeenCalledTimes(2);
      } finally {
         warned.mockRestore();
      }
   });

   it("says both ways out where the connection is another kind of database", async () => {
      edit({ type: "postgres" });
      expect(await ask()).toMatchObject({
         refused: {
            code: "load-table-unreadable",
            message:
               "A connection that source users reads through is now another kind of database.",
            why: "Set the connection back to the kind of database that the package was loaded on, and the package answers again with no reload. Or change its files to fit the new database, and reload the package.",
         },
      });
      expect(await ask(true, table("other", "t"))).toEqual(PERMIT);
      const writes = (connectionName: string) =>
         fit.ask(
            { query: undefined, contents: {} },
            {
               sourceName: "users",
               runs: true,
               writesTo: { connectionName, table: "copy" },
            },
         );
      expect(await writes("wh")).toHaveProperty("refused");
      expect(await writes("other")).toEqual(PERMIT);
   });

   it("waits for a connection whose kind only the open one tells, but not to show SQL", async () => {
      edit({ type: "publisher" });
      expect(fit.isWhole()).toBe(false);
      expect(await ask(false)).toEqual(PERMIT);
      expect(opened).toBeUndefined();
      const down = new Error("It is down.");
      open = async () => {
         throw down;
      };
      const unopened = { waiting: true, unread: "input", failed: down };
      expect(await ask()).toEqual(unopened as never);
      // Until it is opened again.
      open = async () => "standardsql";
      expect(await ask()).toEqual(unopened as never);

      edit({ type: "publisher" });
      open = async () => "postgres";
      expect(await ask()).toHaveProperty("refused");
      expect(await ask(false)).toHaveProperty("refused");
   });
});
