// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * A served copy's files read through a storage destination over the same
 * catalog (`readSameCatalogThroughDestination`), characterized as it decides
 * today: which refusals it takes, every reason it declines with, and the
 * files, destinations and tables it hands back when it moves them. The text
 * step alone is same_catalog_reads.spec.ts; the end-to-end case is
 * storage_same_catalog_join.component.spec.ts.
 */

import { MalloyError } from "@malloydata/malloy";
import { describe, expect, it } from "bun:test";
import { readSameCatalogThroughDestination } from "./same_catalog_reads";
import { testFileURL } from "../../../test_helpers/test_file_url";
import { servedCopyAlias } from "./served_copy_config";

const DEST = "samecat_spec_dest";
const ALIAS = servedCopyAlias(DEST);
const OTHER_DEST = "samecat_spec_other";
const OTHER_ALIAS = servedCopyAlias(OTHER_DEST);

/** Malloy refusing a join of `joined` into `into`. */
function refusal(...pairs: [joined: string, into: string][]): MalloyError {
   return new MalloyError(
      "refused",
      pairs.map(([joined, into]) => ({
         code: "join-connection-mismatch",
         message: `Cannot join 'x', which is on connection '${joined}', into a source on connection '${into}'`,
         severity: "error",
      })) as never,
   );
}

interface PortLog {
   scope: [string, string][];
   pathRefusal: string[];
   readable: unknown[];
}

function ports(
   over: {
      scope?: ReadonlySet<string> | undefined | null;
      pathRefusal?: (path: string) => string | undefined;
      readable?: boolean;
   } = {},
) {
   const log: PortLog = { scope: [], pathRefusal: [], readable: [] };
   return {
      log,
      ports: {
         scope: async (connection: string, alias: string) => {
            log.scope.push([connection, alias]);
            if (over.scope === null) return undefined;
            return over.scope ?? new Set(["main", "stripe"]);
         },
         pathRefusal: async (path: string) => {
            log.pathRefusal.push(path);
            return over.pathRefusal?.(path);
         },
         readable: async (read: unknown) => {
            log.readable.push(read);
            return over.readable ?? true;
         },
      },
   };
}

const MODEL_URL = testFileURL("pkg", "model.malloy");
const JOINED_URL = testFileURL("pkg", "joined.malloy");

/** An author model with one table source on `credible`, declared in JOINED_URL. */
const modelDef = (extra: Record<string, unknown> = {}) => ({
   contents: {
      charges: {
         type: "table",
         connection: "credible",
         tablePath: "stripe.charges",
         location: { url: JOINED_URL },
         fields: [],
      },
      ...extra,
   },
});

function call(over: {
   error?: unknown;
   files?: Map<string, string>;
   readText?: (url: string) => string | undefined;
   modelDef?: unknown;
   rerooted?: ReadonlySet<string>;
   ports?: ReturnType<typeof ports>["ports"];
}) {
   return readSameCatalogThroughDestination({
      error: over.error ?? refusal(["credible", ALIAS]),
      files:
         over.files ??
         new Map([
            [MODEL_URL, `source: orders is ${ALIAS}.table('lake.orders')`],
         ]),
      readText:
         over.readText ??
         ((url) =>
            url === JOINED_URL
               ? "source: charges is credible.table('stripe.charges')"
               : undefined),
      modelDef: over.modelDef ?? modelDef(),
      rerooted: over.rerooted ?? new Set(),
      ports: over.ports ?? ports().ports,
   });
}

describe("readSameCatalogThroughDestination: what it moves", () => {
   it("reads the joined connection's tables through the destination, the joined file included", async () => {
      const p = ports();
      const out = await call({ ports: p.ports });
      expect("declined" in out).toBe(false);
      if ("declined" in out) return;
      expect(out.files.get(JOINED_URL)).toBe(
         `source: charges is ${ALIAS}.table('${DEST}.stripe.charges')`,
      );
      // A file naming no table on the connection is handed back unchanged.
      expect(out.files.get(MODEL_URL)).toBe(
         `source: orders is ${ALIAS}.table('lake.orders')`,
      );
      expect([...out.destinations]).toEqual([DEST]);
      expect(out.moved).toEqual([
         {
            alias: ALIAS,
            connection: "credible",
            schemas: new Set(["main", "stripe"]),
            tables: [[DEST, "stripe", "charges"]],
         },
      ]);
      expect(p.log.scope).toEqual([["credible", ALIAS]]);
      expect(p.log.pathRefusal).toEqual(["stripe.charges"]);
      expect(p.log.readable).toHaveLength(1);
   });

   it("takes the pair either way round: the destination's alias joined into the connection", async () => {
      const out = await call({ error: refusal([ALIAS, "credible"]) });
      expect("declined" in out).toBe(false);
   });

   it("asks the scope once per connection, however many refusals name it", async () => {
      const p = ports();
      const out = await call({
         error: refusal(["credible", ALIAS], [ALIAS, "credible"]),
         ports: p.ports,
      });
      expect("declined" in out).toBe(false);
      expect(p.log.scope).toEqual([["credible", ALIAS]]);
   });

   it("lists each moved path once, and moves nothing when no file names a table", async () => {
      const twice = await call({
         readText: (url) =>
            url === JOINED_URL
               ? "source: a is credible.table('stripe.charges')\nsource: b is credible.table('stripe.charges')"
               : undefined,
      });
      if ("declined" in twice) throw new Error(twice.declined);
      expect(twice.moved[0].tables).toEqual([[DEST, "stripe", "charges"]]);

      const none = await call({
         modelDef: { contents: {} },
      });
      if ("declined" in none) throw new Error(none.declined);
      expect(none.moved).toEqual([]);
      expect([...none.destinations]).toEqual([DEST]);
   });

   it("walks a re-rooted source's joins only, not its own (replaced) text", async () => {
      const out = await call({
         modelDef: modelDef({
            stored: {
               type: "sql_select",
               connection: "credible",
               sourceID: "stored@m",
               fields: [{ name: "plain", type: "string" }],
            },
         }),
         rerooted: new Set(["stored@m"]),
      });
      expect("declined" in out).toBe(false);
   });
});

describe("readSameCatalogThroughDestination: every decline, as worded today", () => {
   const declinedWith = async (
      over: Parameters<typeof call>[0],
   ): Promise<string> => {
      const out = await call(over);
      if (!("declined" in out)) throw new Error("expected a decline");
      return out.declined;
   };

   it.each([
      ["any other error", new Error("boom")],
      [
         "a refusal and a problem of another kind",
         new MalloyError("x", [
            {
               code: "join-connection-mismatch",
               message: `Cannot join 'x', which is on connection 'credible', into a source on connection '${ALIAS}'`,
               severity: "error",
            },
            { code: "parse-error", message: "nope", severity: "error" },
         ] as never),
      ],
      ["two connections, neither a destination", refusal(["a", "b"])],
      ["two destinations", refusal([ALIAS, OTHER_ALIAS])],
      [
         "one connection joined into two destinations",
         refusal(["credible", ALIAS], ["credible", OTHER_ALIAS]),
      ],
   ])("%s: not a managed catalog's own join", async (_label, error) => {
      expect(await declinedWith({ error })).toBe(
         "a refused join is not into a managed connection's own catalog",
      );
   });

   it("the connection and destination are not one catalog (no scope)", async () => {
      expect(await declinedWith({ ports: ports({ scope: null }).ports })).toBe(
         "a refused join is not into a managed connection's own catalog",
      );
   });

   it("a source on the connection carries author SQL", async () => {
      const reason = await declinedWith({
         modelDef: modelDef({
            raw: { type: "sql_select", connection: "credible", fields: [] },
         }),
      });
      expect(reason).toStartWith("the source 'raw': ");
      expect(reason).toEndWith(", which carries author SQL");
   });

   it("a re-rooted source's join carries author SQL", async () => {
      const reason = await declinedWith({
         modelDef: modelDef({
            stored: {
               type: "table",
               connection: "credible",
               sourceID: "stored@m",
               fields: [
                  {
                     name: "j",
                     join: "one",
                     type: "sql_select",
                     connection: "credible",
                     fields: [],
                  },
               ],
            },
         }),
         rerooted: new Set(["stored@m"]),
      });
      expect(reason).toStartWith("the join 'j' of 'stored': ");
      expect(reason).toEndWith(", which carries author SQL");
   });

   it("a source on another connection carrying SQL is not its concern", async () => {
      const out = await call({
         modelDef: modelDef({
            raw: { type: "sql_select", connection: "elsewhere", fields: [] },
         }),
      });
      expect("declined" in out).toBe(false);
   });

   it("a declaring file it cannot read", async () => {
      expect(await declinedWith({ readText: () => undefined })).toBe(
         "a file it cannot read",
      );
   });

   it.each([
      ["an .sql() call", "source: s is credible.sql('select 1')"],
      ["a path it cannot place", "source: s is credible.table('other.t')"],
      ["a literal it cannot read", "source: s is credible.table(path)"],
   ])("the connection named in %s", async (_label, text) => {
      expect(
         await declinedWith({
            readText: (url) => (url === JOINED_URL ? text : undefined),
         }),
      ).toBe(
         "connection 'credible' is named other than in a plain .table() it can place",
      );
   });

   it("a table outside the connection's scope", async () => {
      expect(
         await declinedWith({
            ports: ports({ pathRefusal: () => "outside" }).ports,
         }),
      ).toBe("table 'stripe.charges' is outside the connection's scope");
   });

   it("a table that is not a base table, or holds a file outside the scope", async () => {
      expect(
         await declinedWith({ ports: ports({ readable: false }).ports }),
      ).toBe(
         "a table it reads is not a base table, or holds a file outside the connection's storage scope",
      );
   });
});
