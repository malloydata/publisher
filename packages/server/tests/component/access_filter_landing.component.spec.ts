// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * An `#(access_filter)` must read its own field on the source it filters, not
 * on the output of a source the request derives from it with `->`: there the
 * request can give any value the field's name. Nor may a `where:` the request
 * writes with the filter's exact text stand in for it. And a join the request
 * writes to an extended copy of the source carries the source's filter. Run as a real package
 * on DuckDB, so a filter that stops filtering shows up as another store's row.
 */

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import { AccessDeniedError, NotQueryableError } from "../../src/errors";
import { unrecordedAudit } from "../../src/service/governance/access_record";
import {
   PackageLoadPool,
   __setPackageLoadPoolForTests,
} from "../../src/service/package/load/package_load_pool";
import { QueryPrivileges } from "../../src/service/query/model_query_request";
import {
   loadTempPackage,
   type LoadedTempPackage,
} from "../../src/test_helpers/temp_package";

const FILES = {
   "publisher.json": JSON.stringify({ name: "filter-landing" }),
   "sales.csv": "store_id,item_id,units\n1,10,5\n1,11,7\n2,10,9\n",
   "pay.csv": "ps,salary\n1,11\n2,9001\n",
   "index.malloy": `##! experimental { access_modifiers givens composite_sources }
given: STORE_ID :: number
#(access_filter) store_id = $STORE_ID
source: g is duckdb.table('sales.csv') extend { measure: u is units.sum() }
source: g_child is g extend { dimension: next_unit is units + 1 }
#(access_filter) store_id = $STORE_ID
source: g_output is duckdb.table('sales.csv') -> { select: store_id, units }
source: same_text is duckdb.table('sales.csv') extend { where: (store_id = $STORE_ID) }
#(access_filter) store_id = $STORE_ID
source: g_over_same_text is same_text -> { select: store_id is store_id + 0, units }
query: named is g -> { group_by: store_id; aggregate: u }
source: ungated is duckdb.table('sales.csv')
#(access_filter) store_id = $STORE_ID
source: twice is g_output extend { dimension: two is 2 } -> { select: store_id, units }
source: pay is duckdb.table('pay.csv')
source: member is duckdb.table('sales.csv') extend { dimension: extra is 1 }
#(access_filter) store_id = $STORE_ID
source: paid is ungated -> { select: * } extend { join_one: p is pay on p.ps = store_id }
#(doc) A child of paid.
source: paid_child is paid extend { dimension: child is 1 }
#(access_filter) store_id = $STORE_ID
source: paid_either is compose(ungated, member) extend { join_one: p is pay on p.ps = store_id }
source: d0 is g -> { select: * }
${Array.from({ length: 11 }, (_, i) => `source: d${i + 1} is d${i} -> { select: * }`).join("\n")}
source: open_either is compose(ungated, member) extend { join_one: p is pay on p.ps = store_id }
`,
};

// Neither `mid` nor `f1` is imported by the served file.
const PARTIAL_FILES = {
   "publisher.json": JSON.stringify({ name: "filter-landing-partial" }),
   "sales.csv": FILES["sales.csv"],
   "base.malloy": `##! experimental { givens composite_sources }
given: STORE_ID :: number
source: root is duckdb.table('sales.csv')
source: mid is root -> { select: * }
source: over_mid is mid extend { dimension: q is 1 } -> { select: * }
#(access_filter) store_id = $STORE_ID
source: f0 is duckdb.table('sales.csv')
#(access_filter) store_id = $STORE_ID
source: f1 is f0 -> { select: * }
#(access_filter) store_id = $STORE_ID
source: f2 is f1 extend { dimension: q is 1 } -> { select: * }
`,
   "index.malloy": `##! experimental { access_modifiers givens composite_sources }
import { STORE_ID, root, over_mid, f0, f2 } from "base.malloy"
export { root, over_mid, f0, f2 }
`,
};

let temp: LoadedTempPackage | undefined;
beforeAll(async () => {
   await __setPackageLoadPoolForTests(new PackageLoadPool(1));
   temp = await loadTempPackage(FILES, { prefix: "publisher-filter-landing-" });
});
afterAll(async () => {
   await temp?.cleanup();
   await __setPackageLoadPoolForTests(null);
});

async function units(query: string, from = temp): Promise<number[]> {
   const { compactResult } = await from!.pkg
      .getModel("index.malloy")!
      .runQuery(
         unrecordedAudit(),
         { query, givens: { STORE_ID: 1 } },
         QueryPrivileges.none,
      );
   return (compactResult as unknown as { units: unknown }[])
      .map((row) => Number(row.units))
      .sort((a, b) => a - b);
}

const denied = async (query: string) => {
   const outcome = await units(query).catch((e: unknown) => e);
   expect(outcome).toBeInstanceOf(AccessDeniedError);
};

const REBIND =
   "extend { rename: r is store_id } extend { dimension: store_id is 1 }";
const OUT = "{ select: r, units, store_id }";
// The text the server gives the filter it adds, parentheses included.
const DECOY = "extend { where: (store_id = $STORE_ID) }";
const RUN = "\nrun: z -> { select: * }";
const JOIN_Z =
   "\nrun: ungated extend { join_many: z on z.units > 0 } -> { group_by: units is z.units }";
const REBOUND_STEPS = `source: g2 is g extend { rename: r is store_id }
source: g3 is g2 extend { dimension: store_id is 1 }
`;

describe("a source the request derives from a filtered one is refused when the filter would read another field", () => {
   const cases: Record<string, string> = {
      "a constant under the filter's field name": `source: z is g ${REBIND} -> ${OUT}${RUN}`,
      "the caller's own given, with no rename": `source: z is g extend { except: store_id } extend { dimension: store_id is $STORE_ID } -> { select: store_id, units }${RUN}`,
      "a child of the filtered source": `source: z is g_child ${REBIND} -> ${OUT}${RUN}`,
      "a filtered source that is itself an output": `source: z is g_output ${REBIND} -> ${OUT}${RUN}`,
      "a source whose base has a where: of the same text": `source: z is g_over_same_text ${REBIND} -> ${OUT}${RUN}`,
      "two derivations": `source: y is g ${REBIND} -> ${OUT}\nsource: z is y -> { select: * }${RUN}`,
      "a where: of the same text on the output": `source: z is g ${REBIND} -> ${OUT} ${DECOY}${RUN}`,
      "a where: of the same text between two derivations": `source: y is g ${REBIND} -> ${OUT} ${DECOY}\nsource: z is y -> { select: * }${RUN}`,
      "one run: with no source of its own": `run: g ${REBIND} -> ${OUT}`,
      "a caller's join": `${REBOUND_STEPS}source: z is g3 -> ${OUT}${JOIN_Z}`,
      "a caller's join, with a where: of the same text": `${REBOUND_STEPS}source: z is g3 -> ${OUT} ${DECOY}${JOIN_Z}`,
      "a caller's join two derivations up, with a where: of the same text": `${REBOUND_STEPS}source: y is g3 -> ${OUT} ${DECOY}\nsource: z is y -> { select: * }${JOIN_Z}`,
   };
   for (const [name, query] of Object.entries(cases)) {
      it(name, () => denied(query));
   }

   it("an output that drops the filter's field, though the filter binds below it", () =>
      denied(`source: z is g -> { select: units }${RUN}`));
});

describe("a derived source that leaves the filter's field alone answers the caller's rows", () => {
   const cases: Record<string, string> = {
      "one derivation": `source: z is g -> { select: store_id, units }${RUN}`,
      "two derivations": `source: y is g -> { select: * }\nsource: z is y -> { select: * }${RUN}`,
      "an unrelated field added": `source: z is g extend { dimension: d is units + 1 } -> { select: store_id, units, d }${RUN}`,
      "a filtered source that is itself an output": `source: z is g_output -> { select: * }${RUN}`,
      "a base with a where: of the same text": `source: z is g_over_same_text -> { select: * }${RUN}`,
      "the caller's own where: of the same text": `source: z is g -> { select: store_id, units } ${DECOY}${RUN}`,
      "a source built on an extended output of a filtered one": `source: z is twice -> { select: * }${RUN}`,
      "a caller's join to one built on an extended output": `source: z is twice -> { select: * }${JOIN_Z}`,
      "a source a dozen derivations up": "run: d11 -> { select: * }",
      "a derivation of one a dozen derivations up": `source: z is d11 -> { select: * }${RUN}`,
      "a caller's join to an alias of an output": `source: z is d0${JOIN_Z}`,
      "a caller's join to an alias of a filtered output": `source: z is twice${JOIN_Z}`,
      "a caller's join to an extended alias of an output": `source: k is d0\nsource: z is k extend { dimension: q is 1 }${JOIN_Z}`,
      "a caller's join": `source: z is g -> { select: store_id, units }${JOIN_Z}`,
      "a caller's join, with a where: of the same text": `source: z is g -> { select: store_id, units } ${DECOY}${JOIN_Z}`,
   };
   for (const [name, query] of Object.entries(cases)) {
      it(name, async () => expect(await units(query)).toEqual([5, 7]));
   }
});

// `ungated` answers every store, so what the filter protects here is the pay
// that only the filtered source joins.
const join = (source: string, text = "") =>
   `${text}run: ungated extend { join_cross: j is ${source} } -> { group_by: units is j.units, pay is j.pay }`;
const PAY = "-> { select: units, pay is p.salary }";

describe("a caller's join to an extended copy of a filtered source carries its filter", () => {
   for (const source of ["paid", "paid_child"]) {
      const cases: Record<string, string> = {
         "the source": join(`${source} extend {} ${PAY}`),
         "an alias": join(`k extend {} ${PAY}`, `source: k is ${source}\n`),
         "an alias of an alias": join(
            `kk extend {} ${PAY}`,
            `source: k is ${source}\nsource: kk is k\n`,
         ),
         "an alias the request extended": join(
            `k extend {} ${PAY}`,
            `# note\nsource: k is ${source} extend { dimension: q is 1 }\n`,
         ),
         "an alias, through include": join(
            `k include { * } ${PAY}`,
            `source: k is ${source}\n`,
         ),
         "an alias, with no derivation": `source: k is ${source}\nrun: ungated extend { join_cross: j is k extend {} } -> { group_by: units is j.units, pay is j.p.salary }`,
         "an alias, joined inside a stage": `source: k is ${source}\nrun: ungated -> { extend: { join_cross: j is k extend {} } group_by: units is j.units, pay is j.p.salary }`,
         "an alias, in a query it joins": join(
            "q",
            `source: k is ${source}\nquery: q is k extend {} ${PAY}\n`,
         ),
      };
      for (const [name, query] of Object.entries(cases)) {
         it(`${source}: ${name}`, async () =>
            expect(await units(query)).toEqual([5, 7]));
      }

      it(`${source}: an alias that rebinds the filter's field is refused`, () =>
         denied(
            join(
               `k extend {} ${PAY}`,
               `source: k0 is ${source} extend { rename: r is store_id }\nsource: k is k0 extend { dimension: store_id is 1 }\n`,
            ),
         ));
   }

   it("a composite with a filter is refused extended, as it is plain", async () => {
      await denied(join(`paid_either ${PAY}`));
      await denied(join(`paid_either extend {} ${PAY}`));
      await denied(
         join(
            `k extend {} ${PAY}`,
            "# note\nsource: k is paid_either extend { dimension: q is 1 }\n",
         ),
      );
   });

   // A note on the join replaces the source's own, which a composite needs.
   it("a composite with a filter is refused under a join with a note", async () => {
      const noted = (item: string, text = "") =>
         `${text}run: ungated extend {\n# note\njoin_cross: ${item}\n} -> { group_by: units is j.units, big is j.big }`;
      const over = "extend { dimension: big is units * 10 }";
      await denied(noted(`j is paid_either ${over}`));
      await denied(noted(`\n# note\nj is (paid_either ${over})`));
      await denied(noted(`j is k ${over}`, "source: k is paid_either\n"));
      await denied(
         noted(
            `j is kk ${over}`,
            "source: k is paid_either extend {}\nsource: kk is k\n",
         ),
      );
      expect(await units(noted(`j is open_either ${over}`))).toEqual([5, 7, 9]);
      expect(
         await units(noted(`j is compose(ungated, member) ${over}`)),
      ).toEqual([5, 7, 9]);
   });

   // The renamed join's old name is a source too, or its new one is.
   describe("a renamed join keeps its source's filter", () => {
      const renamed = (item: string, renames: string, text = "") =>
         `${text}run: ungated extend { join_cross: ${item} } ${renames} -> { group_by: units is q.units }`;
      const cases: Record<string, string> = {
         "from a source's name": renamed(
            "member is g extend {}",
            "extend { rename: q is member }",
         ),
         "from a source the request declares": renamed(
            "j is g extend {}",
            "extend { rename: q is j }",
            "source: j is ungated\n",
         ),
         "to a source's name": renamed(
            "j is g extend {}",
            "extend { rename: q is j }",
            "source: q is ungated\n",
         ),
         twice: renamed(
            "member is g extend {}",
            "extend { rename: p is member } extend { rename: q is p }",
            "source: p is ungated\n",
         ),
         "over an alias": renamed(
            "member is k extend {}",
            "extend { rename: q is member }",
            "source: k is g\n",
         ),
         "with a note": renamed(
            "\n# note\nmember is g extend {}",
            "extend { rename: q is member }",
         ),
         "in a source the request declares": `source: z is ungated extend { join_cross: member is g extend {} } extend { rename: q is member }\nrun: z -> { group_by: units is q.units }`,
      };
      for (const [name, query] of Object.entries(cases)) {
         it(name, async () => expect(await units(query)).toEqual([5, 7]));
      }

      // Malloy ends the literal and starts the name with no space between.
      for (const literal of ["2.5", "1.5e3", "1e+5", "@2020", "@2020-01-02"]) {
         it(`written straight after ${literal}`, async () => {
            const field = literal.startsWith("@") ? "@2019" : "units";
            const text = `source: q is ungated
run: ungated extend {
   # note
   join_cross: other is member on ${field} < ${literal}q is g extend {}
} -> { group_by: units is q.units }`.replace("join_cross", "join_one");
            const spaced = text.replace(`${literal}q`, `${literal} q`);
            const outcome = (query: string) =>
               units(query).catch((e: Error) => e.constructor.name);
            const glued = await outcome(text);
            expect(glued).toEqual(await outcome(spaced));
            expect(glued).not.toContain(9);
         });
      }

      // Text the lexer skips or closes in its own way before the join's name.
      const skipped: Record<string, string> = {
         "a comment ending in a backslash": "-- \\\n",
         "a block comment ending a line in a backslash": "/* \\\n*/",
         "an annotation ending in a backslash": "# a \\\n",
         "a comment holding a control character": "-- \u0001\n",
         "a block annotation holding a lone carriage return": "\n#|\na\r,|#\n",
      };
      for (const [name, text] of Object.entries(skipped)) {
         it(`written around ${name}`, async () => {
            for (const join of [`q ${text} is`, `${text} q is`]) {
               expect(
                  await units(
                     `source: q is ungated\nrun: ungated extend {\n# note\njoin_cross: ${join} g extend {} } -> { group_by: units is q.units }`,
                  ),
               ).toEqual([5, 7]);
            }
         });
      }

      for (const zone of ["--", "/*", "#|"]) {
         it(`written after a time zone holding ${zone}`, async () => {
            const query = `source: q is ungated
run: ungated extend {
   # note
   join_one: other is member on @2019 < @2020-01-02 10:00[${zone}] q is g extend {} on true
} -> { group_by: units is q.units }`;
            const rows = await units(query).catch((e: Error) => e.message);
            expect(rows).toEqual([5, 7]);
         });
      }

      it("written after a SQL string ending in an escaped backslash", async () => {
         const query = `source: q is ungated
run: ungated extend {
   dimension: word is 'w'
   # note
   join_one: other is member on word != """\\\\""" q is g extend {} on word != """b"""
} -> { group_by: units is q.units }`;
         // `join_one` over a true condition keeps every matching row.
         expect(await units(query)).toEqual([5, 7]);
      });

      it("and a filtered composite is refused", async () => {
         await denied(
            renamed(
               "\n# note\nj is paid_either extend {}",
               "extend { rename: q is j }",
               "source: q is ungated\n",
            ),
         );
         await denied(
            renamed(
               "\n# note\nmember is paid_either extend {}",
               "extend { rename: q is member }",
            ),
         );
      });

      it("and an unfiltered one answers", async () =>
         expect(
            await units(
               renamed("j is ungated extend {}", "extend { rename: q is j }"),
            ),
         ).toEqual([5, 7, 9]));
   });

   it("an extended composite answers when a field shares the join's alias", async () => {
      expect(
         await units(
            `run: ungated extend { join_cross: j is open_either extend {} ${PAY} } -> { group_by: units is j.units, j is j.pay }`,
         ),
      ).toEqual([5, 7, 9]);
      expect(
         await units(
            "run: ungated extend { join_cross: j is open_either extend { dimension: big is units * 10 } } -> { group_by: units is j.units, j is j.big }",
         ),
      ).toEqual([5, 7, 9]);
   });

   it("an alias answers when the model built the source on one this file does not import", async () => {
      const partial = await loadTempPackage(PARTIAL_FILES, {
         prefix: "publisher-filter-landing-partial-",
      });
      const alias = (source: string) =>
         `source: k is ${source}\nrun: root extend { join_cross: k } -> { group_by: units is k.units }`;
      try {
         expect(await units(alias("over_mid"), partial)).toEqual([5, 7, 9]);
         expect(await units(alias("f2"), partial)).toEqual([5, 7]);
      } finally {
         await partial.cleanup();
      }
   });

   it("a composite with no filter still answers extended", async () =>
      expect(await units(join(`open_either extend {} ${PAY}`))).toEqual([
         5, 7, 9,
      ]));
});

describe("a source the served file imports under two names", () => {
   let twoNames: LoadedTempPackage;
   beforeAll(async () => {
      twoNames = await loadTempPackage(
         {
            ...PARTIAL_FILES,
            "index.malloy": `##! experimental { access_modifiers givens composite_sources }
import { STORE_ID, root, f0 } from "base.malloy"
import { again is f0 } from "base.malloy"
export { root, f0, again }
`,
         },
         { prefix: "publisher-filter-landing-two-names-" },
      );
   });
   afterAll(async () => twoNames.cleanup());

   const joined = (source: string) =>
      units(
         `run: root extend { join_cross: j is ${source} } -> { group_by: units is j.units }`,
         twoNames,
      );

   for (const name of ["f0", "again"]) {
      it(`answers a caller's join to ${name}, filtered`, async () => {
         for (const source of [name, `${name} extend { dimension: d is 1 }`]) {
            expect(await joined(source)).toEqual([5, 7]);
         }
      });

      it(`refuses a join to ${name} that moves the filter's field`, async () => {
         const outcome = await joined(`${name} ${REBIND}`).catch(
            (e: unknown) => e,
         );
         expect(outcome).toBeInstanceOf(AccessDeniedError);
      });
   }
});

describe("a field named after the source a join extends", () => {
   const named = (field: string, source = "ungated") =>
      `run: member extend { join_cross: j is ${source} extend { dimension: d is 1 } } -> { group_by: units is j.units; ${field} }`;

   // Each field's text starts with a function, a column, or a column in brackets.
   for (const field of [
      "aggregate: ungated is count()",
      "group_by: ungated is item_id",
      "group_by: ungated is (item_id + 1)",
   ]) {
      it(`answers with \`${field}\``, async () =>
         expect(new Set(await units(named(field)))).toEqual(
            new Set([5, 7, 9]),
         ));
   }

   it("keeps the filter of the source the field is named after", async () =>
      expect(
         new Set(await units(named("aggregate: g is count()", "g"))),
      ).toEqual(new Set([5, 7])));

   it("still finds the base of a join that has a source's name", async () => {
      // `ungated` is both an open source and the request's join to `g`.
      const through = (base: string) =>
         `run: member extend { join_cross: ungated is ${base} extend { dimension: d is 1 } } extend { rename: j is ungated } -> { group_by: units is j.units; aggregate: ungated is count() }`;
      expect(new Set(await units(through("g")))).toEqual(new Set([5, 7]));
      await denied(through("paid_either"));
      await denied(through("compose(g, member)"));
   });

   it("refuses when the text after the name cannot be read", async () => {
      const outcome = await units(named("group_by: ungated is 'x'")).catch(
         (e: unknown) => e,
      );
      expect(outcome).toBeInstanceOf(NotQueryableError);
   });
});

describe("the filter is matched by the object the server added", () => {
   it("answers every one of a burst of first requests, and the next one", async () => {
      const fresh = await loadTempPackage(FILES, {
         prefix: "publisher-filter-landing-burst-",
      });
      try {
         const run = async () => {
            const { compactResult } = await fresh.pkg
               .getModel("index.malloy")!
               .runQuery(
                  unrecordedAudit(),
                  {
                     query: "run: g -> { select: units }",
                     givens: { STORE_ID: 1 },
                  },
                  QueryPrivileges.none,
               );
            return (compactResult as unknown as unknown[]).length;
         };
         expect(await Promise.all(Array.from({ length: 8 }, run))).toEqual(
            Array(8).fill(2),
         );
         expect(await run()).toBe(2);
      } finally {
         await fresh.cleanup();
      }
   });
});
