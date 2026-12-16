// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "fs";
import path from "path";

/**
 * A package shaped like the loads that have run customer databases out of
 * sessions: many tables in two schemas, one base source several models import,
 * `.sql()` sources, a join across schemas, and a nondeterministic collation.
 */

export const SCHEMAS = ["s1", "s2"] as const;
export const TABLES_PER_SCHEMA = 15;
export const MODELS = 5;

/** The SQL that creates the fixture's tables, run as a superuser in its database. */
export function fixtureDDL(role: string): string[] {
   const out = [
      `CREATE COLLATION IF NOT EXISTS ci (provider = icu, locale = 'und-u-ks-level2', deterministic = false)`,
   ];
   for (const schema of SCHEMAS) {
      out.push(`CREATE SCHEMA ${schema}`);
      for (let i = 1; i <= TABLES_PER_SCHEMA; i++) {
         out.push(
            `CREATE TABLE ${schema}.t${i} (id int PRIMARY KEY, parent_id int, name text, ci_name text COLLATE ci, amount numeric(12,2))`,
            `INSERT INTO ${schema}.t${i} SELECT g, g % 3, 'n' || g, 'N' || g, g * 1.5 FROM generate_series(1, 20) g`,
         );
      }
      out.push(
         `GRANT USAGE ON SCHEMA ${schema} TO ${role}`,
         `GRANT SELECT ON ALL TABLES IN SCHEMA ${schema} TO ${role}`,
      );
   }
   return out;
}

/** The number of distinct tables the package's models read. */
export const TABLES_READ = SCHEMAS.length * TABLES_PER_SCHEMA;

/** The package's files, keyed by relative path. */
export function packageFiles(name: string): Record<string, string> {
   const files: Record<string, string> = {
      "publisher.json": JSON.stringify({
         name,
         version: "1.0.0",
         description: "session budget fixture",
      }),
   };
   // The base source joins five tables of s1 and one of s2.
   const baseJoins = [2, 3, 4, 5]
      .map(
         (i) =>
            `  join_one: j${i} is pg.table('s1.t${i}') on parent_id = j${i}.id`,
      )
      .join("\n");
   files["base.malloy"] = `source: base is pg.table('s1.t1') extend {
${baseJoins}
  join_one: x1 is pg.table('s2.t1') on parent_id = x1.id
  measure: row_count is count()
  measure: total is amount.sum()
}

source: from_sql is pg.sql("""
  SELECT a.id, a.name, b.ci_name
  FROM s1.t6 a JOIN s2.t2 b ON a.parent_id = b.id
""")

source: from_sql_2 is pg.sql("SELECT id, amount FROM s2.t3 WHERE amount > 1")
`;
   // Each model imports base and reads its own share of the remaining tables.
   const remaining: string[] = [];
   for (let i = 7; i <= TABLES_PER_SCHEMA; i++) remaining.push(`s1.t${i}`);
   for (let i = 4; i <= TABLES_PER_SCHEMA; i++) remaining.push(`s2.t${i}`);
   for (let m = 1; m <= MODELS; m++) {
      const mine = remaining.filter((_, i) => i % MODELS === m - 1);
      const sources = mine
         .map(
            (t, i) =>
               `source: m${m}_${i} is pg.table('${t}') extend {\n  measure: c is count()\n}`,
         )
         .join("\n\n");
      files[`m${m}.malloy`] = `import "base.malloy"

source: m${m}_base is base extend {
  measure: avg_amount is amount.avg()
}

${sources}
`;
   }
   return files;
}

/**
 * Writes the package into `dir`. `empty` writes only its manifest: an
 * environment exists only while it has a package, so steps that need no
 * models load this one.
 */
export function writePackage(dir: string, name: string, empty = false): void {
   const files = packageFiles(name);
   const entries = empty
      ? [["publisher.json", files["publisher.json"]]]
      : Object.entries(files);
   for (const [rel, text] of entries) {
      fs.writeFileSync(path.join(dir, rel), text);
   }
}
