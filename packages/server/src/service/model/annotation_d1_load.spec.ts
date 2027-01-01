// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Annotation decision D1 (0.29.0): a malformed or misdirected note on any
 * route fails the load, with its file, line and the line to write instead.
 * Three shapes warn from 0.29.0: `#(agent-hidden)` in any
 * use, a near-miss spelling of any route, and `#(description="…")` helper
 * text (annotation D2's). Each shape here loaded before D1: it warned, was
 * ignored, or was accepted silently. Two shapes stay as they are:
 * `#(index)` on a field inside a query-shaped source's stage (read and
 * used) and the JSON `#(filter) {…}` notebook setting (a warning until 1.0).
 */

import { afterEach, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as os from "os";
import * as path from "path";
import { BadRequestError, errorMapping } from "../../errors";
import { writePackageFiles } from "../../test_helpers/temp_package";
import { parsePackageName } from "../core/identity";
import { Environment } from "../environment/environment";

const dirs: string[] = [];

afterEach(() => {
   for (const dir of dirs.splice(0)) {
      fs.rmSync(dir, { recursive: true, force: true });
   }
});

const HEADER = `##! experimental { givens persistence }
source: raw is duckdb.sql("""SELECT 1 AS amount, 'A' AS category""")
`;

interface Loaded {
   error?: Error;
   warnings: readonly { code?: string; message?: string; severity?: string }[];
}

/** Load `model` as a package's only file. */
async function load(model: string): Promise<Loaded> {
   const root = fs.mkdtempSync(path.join(os.tmpdir(), "annotation-d1-"));
   dirs.push(root);
   const envPath = path.join(root, "env");
   fs.mkdirSync(envPath, { recursive: true });
   writePackageFiles(
      path.join(envPath, "pkg"),
      { "model.malloy": model },
      { manifest: { name: "pkg", version: "1.0.0" } },
   );
   try {
      const env = await Environment.create("testEnv", envPath, []);
      await env.addPackage("pkg");
      const pkg = await env.getPackage(parsePackageName("pkg"), false);
      return { warnings: pkg.getPackageMetadata().warnings ?? [] };
   } catch (error) {
      return { error: error as Error, warnings: [] };
   }
}

/** The load fails with a 400 whose message names `line`, `code` and the fix. */
async function expectRefused(
   model: string,
   code: string,
   line: number,
   ...says: string[]
): Promise<string> {
   const { error } = await load(model);
   expect(error).toBeInstanceOf(BadRequestError);
   expect(errorMapping(error).status).toBe(400);
   const message = (error as Error).message;
   const own = message.split("\n").find((l) => l.endsWith(`[${code}]`));
   expect(own).toBeDefined();
   expect(own!).toContain(`model.malloy line ${line}:`);
   for (const text of says) expect(own!).toContain(text);
   return own!;
}

/** The package loads, warning `code` once with `says`. */
async function expectWarned(
   model: string,
   code: string,
   ...says: string[]
): Promise<void> {
   const { error, warnings } = await load(model);
   expect(error).toBeUndefined();
   const coded = warnings.filter((w) => w.code === code);
   expect(coded).toHaveLength(1);
   for (const text of says) expect(coded[0].message).toContain(text);
}

async function expectLoads(model: string): Promise<Loaded> {
   const loaded = await load(model);
   expect(loaded.error).toBeUndefined();
   return loaded;
}

const field = (note: string) =>
   `${HEADER}source: s is raw extend {\n  ${note}\n  dimension: c is category\n}\n`;

describe("D1: #(classification) that cannot be read fails the load", () => {
   it("an unquoted class", async () => {
      await expectRefused(
         field("#(classification) phi.clinical"),
         "classification-unparseable",
         4,
         "write `#(classification) ",
      );
   });

   it("a list missing a comma", async () => {
      await expectRefused(
         field(`#(classification) ["phi.direct" "gdpr.personal"]`),
         "classification-unparseable",
         4,
      );
   });

   it("a second #(classification) on one field", async () => {
      await expectRefused(
         `${HEADER}source: s is raw extend {\n  #(classification) "pii"\n  #(classification) "phi"\n  dimension: c is category\n}\n`,
         "classification-multi-declaration",
         5,
         'write one `#(classification) ["',
      );
   });

   it("still loads one quoted class and one quoted list", async () => {
      await expectLoads(field(`#(classification) "pii"`));
      await expectLoads(field(`#(classification) ["pii", "phi"]`));
   });
});

describe("D1: #(agent-hidden) warns in 0.29.0, deprecated", () => {
   it("on a source", async () => {
      await expectWarned(
         `${HEADER}#(agent-hidden)\nsource: s is raw\n`,
         "deprecated-agent-hidden",
         "index.malloy",
      );
   });
});

describe("D1: a malformed #(filter) fails the load", () => {
   it("a valued required flag", async () => {
      await expectRefused(
         `${HEADER}#(filter) dimension=category required=\nsource: s is raw\n`,
         "filter-unknown-key",
         3,
         "required",
      );
   });

   it("leaves the JSON notebook filter-bar setting a warning", async () => {
      const { error } = await load(
         `${HEADER}source: s is raw extend {\n  #(filter) {"type": "Star"}\n  dimension: c is category\n}\n`,
      );
      expect(error).toBeUndefined();
   });
});

describe("D1: #(secure) takes no payload", () => {
   for (const payload of ["false", "enabled=false"]) {
      it(`#(secure) ${payload}`, async () => {
         await expectRefused(
            `##! experimental { givens }\n#(secure) ${payload}\ngiven: ORG :: string\nsource: s is duckdb.sql("""SELECT 1 AS a""")\n`,
            "secure-bad-value",
            2,
            "write `#(secure)`",
         );
      });
   }

   it("still loads #(secure) followed by a comment", async () => {
      await expectLoads(
         `##! experimental { givens }\n#(secure) # set by the gateway\ngiven: ORG :: string\nsource: s is duckdb.sql("""SELECT 1 AS a""")\n`,
      );
   });

   it("still loads a bare #(secure)", async () => {
      await expectLoads(
         `##! experimental { givens }\n#(secure)\ngiven: ORG :: string\nsource: s is duckdb.sql("""SELECT 1 AS a""")\n`,
      );
   });
});

describe("D1: a near miss of any route", () => {
   it("of a route that governs classification fails the load", async () => {
      await expectRefused(
         field(`#(clasification) "pii"`),
         "annotation-access-near-miss",
         4,
      );
      await expectRefused(
         `${HEADER}#(carry) ["pii"]\nsource: s is raw\n`,
         "annotation-access-near-miss",
         3,
      );
   });

   for (const [note, rewrite] of [
      [`#(docs) "x"`, "#(doc)"],
      [`#(markdwon) "x"`, "#(doc)"],
      [`#(db_meta) description="x"`, "#(dbmeta)"],
      [`#(Doc) "x"`, "#(doc)"],
   ] as const) {
      it(`warns: ${note}`, async () => {
         await expectWarned(field(note), "annotation-near-miss", rewrite);
      });
   }
});

describe("D1: #(dbmeta) values", () => {
   for (const note of [
      "#(dbmeta) description=123",
      `#(dbmeta) description=["a"]`,
      "#(dbmeta)",
   ]) {
      it(note, async () => {
         await expectRefused(field(note), "dbmeta-bad-value", 4);
      });
   }

   it("#(dbmeta) description=@env.X", async () => {
      await expectRefused(
         field("#(dbmeta) description=@env.X"),
         "dbmeta-bad-value",
         4,
         "environment",
      );
   });

   it("still loads a string description", async () => {
      await expectLoads(field(`#(dbmeta) description="x"`));
   });
});

describe("D1: #(column) reading the environment", () => {
   it("#(column) compare=@env.X", async () => {
      await expectRefused(
         field("#(column) compare=@env.X"),
         "column-invalid",
         4,
         "environment",
      );
   });
});

describe("D1: the #@ route's words", () => {
   for (const [note, code, says] of [
      ["#@ materialize", "materialization-near-miss", "#(materialize)"],
      [
         '#@ rollup grain=["category"]',
         "materialization-near-miss",
         "#(rollup)",
      ],
      ['#@ extract into="t"', "materialization-near-miss", "#(extract)"],
      ["#@ -persist bogus=1", "persist-unknown-key", "bogus"],
      ["#@ whatever", "persist-unknown-key", "whatever"],
   ] as const) {
      it(note, async () => {
         await expectRefused(
            `${HEADER}${note}\nsource: s is raw\n`,
            code,
            3,
            says,
         );
      });
   }

   it("still loads #@ -persist", async () => {
      await expectLoads(`${HEADER}#@ -persist\nsource: s is raw\n`);
   });
});

describe("D1: #(materialize) name= shapes", () => {
   for (const name of ['""', '"  "', "123", '"a.b.c.d"']) {
      it(`name=${name}`, async () => {
         await expectRefused(
            `${HEADER}#(materialize) name=${name}\nsource: s is raw\n`,
            "materialize-invalid",
            3,
            "name",
         );
      });
   }
});

describe("D1: one declaration per object and route", () => {
   it("two #(materialize) notes on one source", async () => {
      await expectRefused(
         `${HEADER}#(materialize) name="a"\n#(materialize) name="b"\nsource: s is raw\n`,
         "materialize-multi-declaration",
         4,
         "line 3",
      );
   });

   it("a key repeated in one #(materialize) note", async () => {
      await expectRefused(
         `${HEADER}#(materialize) name="a" name="b"\nsource: s is raw\n`,
         "materialize-multi-declaration",
         3,
         "name=",
      );
   });

   it("two #(rollup) lines at one grain on one measure", async () => {
      await expectRefused(
         `${HEADER}source: s is raw extend {\n  #(rollup) grain=["category"]\n  #(rollup) grain=["category"]\n  measure: n is count()\n}\n`,
         "rollup-multi-declaration",
         5,
         "line 4",
      );
   });

   it("still loads two #(rollup) lines at two grains", async () => {
      await expectLoads(
         `${HEADER}source: s is raw extend {\n  #(rollup) grain=["category"]\n  #(rollup) grain=["category", "amount"]\n  measure: n is count()\n}\n`,
      );
   });

   it("a grain entry listed twice", async () => {
      await expectRefused(
         `${HEADER}source: s is raw extend {\n  #(rollup) grain=["category", "category"]\n  measure: n is count()\n}\n`,
         "rollup-invalid",
         4,
         "category",
      );
   });
});

describe("D1: notes in a query stage or before run:", () => {
   for (const [note, code] of [
      [`#(materialize) name="t"`, "materialize-invalid"],
      [`#(rollup) grain=["category"]`, "rollup-invalid"],
      [`#(classification) "pii"`, "classification-invalid"],
      ["#(index)", "index-invalid"],
   ] as const) {
      it(`${note} in a view's stage`, async () => {
         await expectRefused(
            `${HEADER}source: s is raw extend {\n  view: v is {\n    ${note}\n    group_by: category\n  }\n}\n`,
            code,
            5,
            "query stage",
         );
      });
   }

   it("#(classification) before aggregate: in a view", async () => {
      await expectRefused(
         `${HEADER}source: s is raw extend {\n  view: v is {\n    group_by: category\n    #(classification) "pii"\n    aggregate: n is count()\n  }\n}\n`,
         "classification-invalid",
         6,
         "aggregate:",
      );
   });

   it("#(materialize) in a named query's stage", async () => {
      await expectRefused(
         `${HEADER}query: q is raw -> {\n  #(materialize) name="t"\n  group_by: category\n}\n`,
         "materialize-invalid",
         4,
         "query stage",
      );
   });

   it("leaves #(index) and #(classification) on a named query's outputs, a source's fields once it is one", async () => {
      await expectLoads(
         `${HEADER}query: q is raw -> {\n  #(index)\n  group_by: category\n  #(classification) "pii"\n  aggregate: n is count()\n}\n`,
      );
   });

   it("leaves #(classification) in a query-shaped source's nested stages", async () => {
      await expectLoads(
         `${HEADER}source: q is raw -> {\n  group_by: category\n  nest: n is {\n    #(classification) "pii"\n    group_by: c2 is category\n  }\n}\n`,
      );
   });

   for (const [note, code] of [
      [`#(materialize) name="t"`, "materialize-invalid"],
      [`#(classification) "pii"`, "classification-invalid"],
      [`#(doc) "about"`, "doc-invalid"],
   ] as const) {
      it(`${note} before run:`, async () => {
         await expectRefused(
            `${HEADER}${note}\nrun: raw -> { group_by: category }\n`,
            code,
            3,
            "`run:`",
         );
      });
   }

   it("leaves #(index) on a field in a query-shaped source's stage valid", async () => {
      await expectLoads(
         `${HEADER}source: q is raw -> {\n  #(index)\n  group_by: category\n}\n`,
      );
   });

   it("leaves #(doc) on a view's output field valid", async () => {
      await expectLoads(
         `${HEADER}source: s is raw extend {\n  view: v is {\n    #(doc) "the category"\n    group_by: category\n  }\n}\n`,
      );
   });
});

describe("D1: one route per line", () => {
   it("a #(doc) after a #(materialize) payload", async () => {
      await expectRefused(
         `${HEADER}#(materialize) name="t" #(doc) "x"\nsource: s is raw\n`,
         "materialize-bad-value",
         3,
         "own line",
      );
   });

   for (const comment of [
      "# (nightly)",
      "# @owner kyle",
      '# "t" is nightly',
      "# [by category]",
   ]) {
      it(`leaves a plain comment after the payload: ${comment}`, async () => {
         await expectLoads(
            `${HEADER}#(materialize) name="t" ${comment}\nsource: s is raw\n`,
         );
      });
   }
});

describe("D1 leaves freshness durations as 0.28 read them", () => {
   it('still loads freshness.window="24 h"', async () => {
      await expectLoads(
         `${HEADER}#(materialize) freshness.window="24 h"\nsource: s is raw\n`,
      );
   });
});

describe("D1: given control values", () => {
   const given = (tag: string) =>
      `##! experimental { givens }\n${tag}\ngiven: N :: number\nsource: s is duckdb.sql("""SELECT 1 AS a, 'x' AS category""")\n`;

   for (const [tag, says] of [
      ["# control=slider", "slider"],
      ["# range_min=abc", "range_min"],
      ["# range_max=[1]", "range_max"],
   ] as const) {
      it(tag, async () => {
         await expectRefused(given(tag), "given-control-bad-value", 2, says);
      });
   }

   it("still loads valid controls", async () => {
      await expectLoads(
         given(
            '# control="select" range_min=1 range_max=5 suggest { source="s" dimension="category" }',
         ),
      );
   });

   it("leaves a suggest naming a source another file declares to the report lint", async () => {
      await expectLoads(
         given(
            '# control="select" suggest { source="elsewhere" dimension="x" }',
         ),
      );
   });
});

describe("D1: an owned # tag where it does not attach", () => {
   it("# drill on a source", async () => {
      await expectRefused(
         `${HEADER}# drill { to="r" }\nsource: s is raw\n`,
         "drill-misplaced",
         3,
         "dimension",
      );
   });

   it("# artifact on a view", async () => {
      await expectRefused(
         `${HEADER}source: s is raw extend {\n  # artifact { title="t" }\n  view: v is { group_by: category }\n}\n`,
         "artifact-misplaced",
         4,
         "named query",
      );
   });

   it("still loads # drill on a dimension", async () => {
      await expectLoads(
         `${HEADER}source: s is raw extend {\n  # drill { to="r" }\n  dimension: c is category\n}\n`,
      );
   });
});
