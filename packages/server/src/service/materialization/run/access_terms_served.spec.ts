// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Which queries with an access term (a gate, or an expression that reads a
 * protected given) are answered from stored tables, through real builds and
 * the real router (`reads/access_terms.ts`): on DuckDB, and on Postgres and in a
 * DuckLake whose catalog is there when `PUBLISHER_TEST_POSTGRES_URL` names one.
 * Every answer equals the live one.
 */

import { DuckDBConnection } from "@malloydata/db-duckdb";
import { PostgresConnection } from "@malloydata/db-postgres";
import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import * as fs from "fs";
import * as path from "path";
import type { Materialization } from "../../../storage/DatabaseInterface";
import { serviceOverEnvironment } from "../../../test_helpers/materialization_service_harness";
import { installSettings } from "../../../test_helpers/settings_env";
import { heldModel } from "../../../test_helpers/spec_environment";
import { writePackageFiles } from "../../../test_helpers/temp_package";
import {
   disposeTempStorage,
   openTempStorage,
} from "../../../test_helpers/temp_storage";
import { attachDuckLakeReadWrite } from "../../connections/connection";
import { parsePackageName, VersionRef } from "../../core/identity";
import { Environment } from "../../environment/environment";
import { unrecordedAudit } from "../../governance/access_record";
import { __setPackageLoadPoolForTests } from "../../package/load/package_load_pool";
import type { Model } from "../../package/model";
import { QueryPrivileges } from "../../query/model_query_request";
import type { MaterializationService } from "./materialization_service";
import { runStoreBindingResolverFor } from "./run_history";

const ENV = "testEnv";
const ENV_ID = "env-1";
const PKG = "access";
const VERSION = VersionRef.parse("1.0.0");
const POSTGRES_URL = process.env.PUBLISHER_TEST_POSTGRES_URL;
const SCHEMA = "access_terms_spec";

interface Shape {
   /** `@s` is the source that the query runs on; `@b` and `@c` are others of the shape. */
   model: string;
   /** Absent: the total of `@s`. */
   query?: string;
   /** What the given holds, for each of two callers. */
   as: "text" | "ghost" | "org" | "name" | "number" | "whole";
   /** Absent: on both databases. */
   on?: "duckdb" | "postgres";
   /** The database itself keeps it live, whatever its conditions compare. */
   isLiveAnyway?: true;
}

/** Two values for each given. */
const VALUES = {
   text: { duckdb: ["1.0", "2.0"], postgres: ["1.0", "2.0"] },
   whole: { duckdb: ["1.0", "2.0"], postgres: ["1", "2"] },
   ghost: { duckdb: ["x", "y"], postgres: ["x", "y"] },
   org: { duckdb: ["A", "B"], postgres: ["A", "B"] },
   name: { duckdb: ["Acme", "acme"], postgres: ["Acme", "acme"] },
   number: { duckdb: [1, 2], postgres: [1, 2] },
} as const;

const STORED = "#(materialize)\n";
const GATE = "#(access_filter) gate = $ONE\n";
const TOTAL = "measure: total is m.sum()";
const SUM = "aggregate: m is n.sum()";
const GROUPED = `source: @b is inv -> { group_by: num; ${SUM} }\n`;
const JOINED = "inv extend { join_one: b is @b on b.num = num }";
/** Joins a plain table by text that is computed from a number. */
const BY_TEXT = "join_one: j is keys on j.k = num::string";
const ONE_TEXT = `#(access_filter) j.k = $ONE\n`;
const NUM_TEXT = 'sql_string("NUMT")';

/** A condition compares something else than columns that real tables hold, or not by value. */
const LIVE: Record<string, Shape> = {
   "a gate computed from a grouped key, in a later stage": {
      model: `${GATE}${STORED}source: @s is inv -> { group_by: num; ${SUM} } -> { select: gate is num::string, m } extend { ${TOTAL} }`,
      as: "text",
   },
   "a gate computed from a grouped key as it is read": {
      model: `${GATE}${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { dimension: gate is num::string\n ${TOTAL} }`,
      as: "text",
   },
   "a gate on a text key that is made a number": {
      model: `${GATE}${STORED}source: @s is inv -> { group_by: k is txt::number; ${SUM} } -> { select: gate is k::string, m } extend { ${TOTAL} }`,
      as: "whole",
   },
   "the same gate, as it is read": {
      model: `${GATE}${STORED}source: @s is inv -> { group_by: k is txt::number; ${SUM} } extend { dimension: gate is k::string\n ${TOTAL} }`,
      as: "whole",
   },
   "a gate on a rounded key": {
      model: `${GATE}${STORED}source: @s is inv -> { group_by: k is round(fl); ${SUM} } -> { select: gate is k::string, m } extend { ${TOTAL} }`,
      as: "whole",
   },
   "a gate on a key computed as a float": {
      model: `${GATE}${STORED}source: @s is inv -> { group_by: k is id * 1.0 * fl; ${SUM} } -> { select: gate is k::string, m } extend { ${TOTAL} }`,
      as: "whole",
   },
   "a gate computed after a window over a computed key": {
      model: `${GATE}${STORED}source: @s is inv -> { select: k is txt::number, n; calculate: m is sum_window(n) { partition_by: k } } -> { select: gate is k::string, m } extend { ${TOTAL} }`,
      as: "whole",
   },
   "a gate computed after a window": {
      model: `${GATE}${STORED}source: @s is inv -> { select: num, n; calculate: m is sum_window(n) { partition_by: num } } extend { dimension: gate is num::string\n ${TOTAL} }`,
      as: "text",
   },
   "a gate computed in the stage of a window": {
      model: `${GATE}${STORED}source: @s is inv -> { select: gate is num::string, num, n; calculate: m is sum_window(n) { partition_by: num } } extend { ${TOTAL} }`,
      as: "text",
   },
   "a gate computed in the stage after a window": {
      model: `${GATE}${STORED}source: @s is inv -> { select: num, n; calculate: m is first_value(n) { partition_by: num, order_by: n desc } } -> { select: gate is num::string, m } extend { ${TOTAL} }`,
      as: "text",
   },
   "a gate on a key made from an aggregate": {
      model: `${GATE}${STORED}source: @s is inv -> { group_by: id; aggregate: mx is num.max(), n1 is n.sum() } -> { group_by: mx; aggregate: m is n1.sum() } -> { select: gate is mx::string, m } extend { ${TOTAL} }`,
      as: "text",
   },
   "a second grouping by the text of a grouped key": {
      model: `${GATE}${STORED}source: @s is inv -> { group_by: num; aggregate: x is n.sum() } -> { group_by: gate is num::string; aggregate: m is x.sum() } extend { ${TOTAL} }`,
      as: "text",
   },
   "a gate on an aggregate": {
      model: `${GATE}${STORED}source: @s is inv -> { group_by: num; ${SUM}, gate is org.max() } extend { ${TOTAL} }`,
      as: "org",
   },
   "a gate computed before the grouping": {
      model: `${GATE}${STORED}source: @s is inv -> { group_by: gate is num::string, num; ${SUM} } extend { ${TOTAL} }`,
      as: "text",
   },
   "a stored source over a stored grouped one": {
      model: `${STORED}${GROUPED}${GATE}${STORED}source: @s is @b -> { select: gate is num::string, m } extend { ${TOTAL} }`,
      as: "text",
   },
   "a source that is not stored over a stored grouped one": {
      model: `${STORED}${GROUPED}${GATE}source: @s is @b -> { select: gate is num::string, m } extend { ${TOTAL} }`,
      as: "text",
   },
   "an extension of a stored grouped source": {
      model: `${STORED}${GROUPED}${GATE}source: @s is @b extend { dimension: gate is num::string\n ${TOTAL} }`,
      as: "text",
   },
   "a gate computed from a joined grouped source": {
      model: `${STORED}${GROUPED}${GATE}source: @s is ${JOINED} extend { dimension: gate is b.num::string\n measure: total is b.m.max() }`,
      as: "text",
   },
   "a computed gate beside a joined grouped source": {
      model: `${STORED}${GROUPED}${GATE}source: @s is ${JOINED} extend { dimension: gate is num::string\n measure: total is b.m.max() }`,
      as: "text",
   },
   "a computed gate stored beside a value of a joined grouped source": {
      model: `${GROUPED}${GATE}${STORED}source: @s is ${JOINED} -> { select: gate is num::string, m is b.m } extend { ${TOTAL} }`,
      as: "text",
   },
   "the same gate, as it is read ": {
      model: `${GROUPED}${GATE}${STORED}source: @s is ${JOINED} -> { select: num, m is b.m } extend { dimension: gate is num::string\n ${TOTAL} }`,
      as: "text",
   },
   "the same gate, in the first grouping": {
      model: `${GROUPED}${GATE}${STORED}source: @s is ${JOINED} -> { group_by: gate is num::string; aggregate: m is b.m.max() } extend { ${TOTAL} }`,
      as: "text",
   },
   "the same gate, beside a joined window": {
      model: `source: @b is inv -> { select: num, n; calculate: m is sum_window(n) { partition_by: num } }\n${GATE}${STORED}source: @s is ${JOINED} -> { group_by: gate is num::string; aggregate: m is b.m.max() } extend { ${TOTAL} }`,
      as: "text",
   },
   "a computed gate on a source that joins a plain table": {
      model: `${GATE}${STORED}source: @s is inv extend { join_many: b is other on b.num = num } -> { select: gate is num::string, m is b.n } extend { ${TOTAL} }`,
      as: "text",
   },
   "a plain stored source that joins a grouped one that is not stored": {
      model: `${STORED}source: @c is inv -> { select: num, n }\n${GROUPED}${GATE}source: @s is @c extend { join_one: b is @b on b.num = num\n dimension: gate is num::string\n measure: total is b.m.max() }`,
      as: "text",
   },
   "a condition of the source in a later stage": {
      model: `${STORED}source: @s is inv -> { group_by: num; ${SUM} } -> { select: gate is num::string, m } extend { where: gate = $ONE\n ${TOTAL} }`,
      as: "text",
   },
   "a condition of the caller": {
      model: `${STORED}source: @s is inv -> { group_by: num; ${SUM} } -> { select: gate is num::string, m } extend { ${TOTAL} }`,
      query: "run: @s -> { where: gate in $T; aggregate: total }",
      as: "text",
   },
   "a condition of the caller on an expression": {
      model: `${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { ${TOTAL} }`,
      query: "run: @s -> { where: num::string in $T; aggregate: total }",
      as: "text",
   },
   "a condition of a joined source": {
      model: `${STORED}${GROUPED}source: @c is @b extend { where: num::string = $ONE }\nsource: @s is inv extend { join_one: b is @c on b.num = num\n measure: total is b.m.max() }`,
      as: "text",
   },
   "a condition of a stage": {
      model: `${STORED}${GROUPED}source: @s is @b -> { where: num::string = $ONE; select: m } extend { ${TOTAL} }`,
      as: "text",
   },
   "a condition of a view": {
      model: `${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { ${TOTAL}\n view: v is { where: num::string in $T; aggregate: total } }`,
      query: "run: @s -> v",
      as: "text",
   },
   "a condition of a view's later stage": {
      model: `${STORED}${GROUPED}source: @s is @b extend { ${TOTAL}\n view: v is { group_by: num; aggregate: total } -> { where: num::string = $ONE; aggregate: total is total.sum() } }`,
      query: "run: @s -> v",
      as: "text",
   },
   "a condition of a named query": {
      model: `${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { ${TOTAL} }\nquery: @c is @s -> { where: num::string = $ONE; aggregate: total }`,
      query: "run: @c",
      as: "text",
   },
   "a condition of a join": {
      model: `${STORED}${GROUPED}source: @s is inv extend { join_cross: b is @b on b.num::string = $ONE\n measure: total is b.m.max() }`,
      as: "text",
   },
   "a condition beside the key of a join": {
      model: `${STORED}${GROUPED}source: @s is inv extend { join_one: b is @b on b.num = num and b.num::string = $ONE\n measure: total is b.m.max() }`,
      as: "text",
   },
   "a condition of a measure": {
      model: `${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { measure: total is m.sum() { where: num::string = $ONE } }`,
      as: "text",
   },
   "a condition with a constant beside the given": {
      model: `${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { where: num::string = 'x' or num::string in $T\n ${TOTAL} }`,
      as: "text",
   },
   "a source argument that a condition reads": {
      model: `${STORED}${GROUPED}source: @c(q::boolean is true) is @b extend { where: q\n ${TOTAL} }\nsource: @s is @c(q is '1.0' in $T) extend { where: num::string != '9' }`,
      as: "text",
   },
   "a rollup whose condition is computed from its grain": {
      model: `source: @s is inv extend { where: num::string in $T\n #(rollup) grain=["num"]\n measure: total is n.sum() }`,
      as: "text",
   },
   "a rollup over a computed key": {
      model: `source: @s is inv extend { dimension: key is txt::number\n where: key::string = $ONE\n #(rollup) grain=["key"]\n measure: total is n.sum() }`,
      as: "whole",
   },
   "a rollup that holds the computed gate": {
      model: `${GATE}source: @s is inv extend { dimension: gate is num::string\n #(rollup) grain=["gate"]\n measure: total is n.sum() }`,
      as: "text",
   },
   "text of SQL that groups": {
      model: `${GATE}${STORED}source: @s is warehouse.sql("""select k::TEXT as gate, m from (select num as k, sum(n) as m from INV group by num) q""") extend { ${TOTAL} }`,
      as: "text",
   },
   "SQL that groups, whose gate is computed as it is read": {
      model: `${GATE}${STORED}source: @s is warehouse.sql("""select num, sum(n) as m from INV group by num""") extend { dimension: gate is num::string\n ${TOTAL} }`,
      as: "text",
   },
   "SQL that groups nothing": {
      model: `${GATE}${STORED}source: @s is warehouse.sql("""select org as gate, n as m from INV""") extend { ${TOTAL} }`,
      as: "org",
   },
   "a database view that groups": {
      model: `${GATE}${STORED}source: @s is warehouse.table('GROUPED_VIEW') extend { ${TOTAL} }`,
      as: "text",
   },
   "SQL over a database view": {
      model: `${GATE}${STORED}source: @s is warehouse.sql("""select gate, m from GROUPED_VIEW""") extend { ${TOTAL} }`,
      as: "text",
   },
   "a database view that groups nothing": {
      model: `#(access_filter) org in $T\n${STORED}source: @s is warehouse.table('PLAIN_VIEW') -> { group_by: org; ${SUM} } extend { ${TOTAL} }`,
      as: "org",
   },
   "a generated column that is computed as it is read, beside a window": {
      model: `#(access_filter) gg = $ONE\n${STORED}source: @s is gen -> { select: gg, num, n; calculate: m is sum_window(n) { partition_by: num } } extend { ${TOTAL} }`,
      as: "text",
      on: "duckdb",
   },
   "the same column, beside a joined grouped source": {
      model: `source: @b is gen -> { group_by: num; ${SUM} }\n#(access_filter) gg = $ONE\n${STORED}source: @s is gen extend { join_one: b is @b on b.num = num } -> { select: gg, m is b.m } extend { ${TOTAL} }`,
      as: "text",
      on: "duckdb",
   },
   "the same column, in the first grouping": {
      model: `source: @b is gen -> { group_by: num; ${SUM} }\n#(access_filter) gg = $ONE\n${STORED}source: @s is gen extend { join_one: b is @b on b.num = num } -> { group_by: gg; aggregate: m is b.m.max() } extend { ${TOTAL} }`,
      as: "text",
      on: "duckdb",
   },
   "a rule on a plain column that a join sets equal to a computed one": {
      model: `${ONE_TEXT}${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { ${BY_TEXT}\n ${TOTAL} }`,
      as: "text",
   },
   "the same join, with a rule on another column of its table": {
      model: `#(access_filter) j.org in $T\n${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { ${BY_TEXT}\n ${TOTAL} }`,
      as: "org",
   },
   "the same join, inside the stored source": {
      model: `${GROUPED}${GATE}${STORED}source: @s is @b extend { ${BY_TEXT} } -> { select: gate is j.k, m } extend { ${TOTAL} }`,
      as: "text",
   },
   "the same join, that a condition keeps matched": {
      model: `${GROUPED}${GATE}${STORED}source: @s is @b extend { ${BY_TEXT} } -> { where: j.k is not null; select: gate is j.k, m } extend { ${TOTAL} }`,
      as: "text",
   },
   "the same join, beside a window": {
      model: `${GATE}${STORED}source: @s is inv -> { select: num, n; calculate: m is sum_window(n) { partition_by: num } } extend { ${BY_TEXT} } -> { select: gate is j.k, m } extend { ${TOTAL} }`,
      as: "text",
   },
   "the same join, inside a joined source": {
      model: `source: @b is inv -> { group_by: num; ${SUM} } extend { ${BY_TEXT}\n dimension: kk is j.k }\n${GATE}${STORED}source: @s is ${JOINED} -> { group_by: gate is b.kk; aggregate: m is b.m.max() } extend { ${TOTAL} }`,
      as: "text",
   },
   "the same join, of a composite source": {
      model: `${STORED}${GROUPED}${STORED}source: @c is inv -> { group_by: id; ${SUM} }\nsource: @s is compose(@b, @c) extend { ${BY_TEXT}\n where: j.k = $ONE\n ${TOTAL} }`,
      as: "text",
   },
   "the same join, that the caller adds": {
      model: `${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { ${TOTAL} }`,
      query: "run: @s extend { join_one: z is keys on z.k = num::string } -> { where: z.k = $ONE; aggregate: total }",
      as: "text",
   },
   "a joined grouped source whose computed text is a plain column with a rule":
      {
         model: `${STORED}${GROUPED}#(access_filter) k = $ONE\nsource: @s is inv extend { join_one: b is @b on b.num::string = k\n measure: total is b.m.max() }`,
         as: "text",
      },
   "two joins, one of them on a computed text": {
      model: `${STORED}${GROUPED}#(access_filter) o.k = $ONE\nsource: @s is @b extend { ${BY_TEXT}\n join_one: o is keys on o.k = j.k\n ${TOTAL} }`,
      as: "text",
   },
   "a third table on a plain column of the one that has the rule": {
      model: `${STORED}${GROUPED}#(access_filter) o.k = $ONE\nsource: @s is @b extend { join_one: o is keys on o.k = num::string\n join_one: j is keys on j.id = o.id\n measure: total is m.sum() }`,
      as: "text",
   },
   "a join between two bounds that are equal": {
      model: `${STORED}${GROUPED}${ONE_TEXT}source: @s is @b extend { join_one: j is keys on j.k >= num::string and j.k <= num::string\n ${TOTAL} }`,
      as: "text",
   },
   "a condition of the source that sets the rule's column equal to a computed one":
      {
         model: `${ONE_TEXT}${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { join_one: j is keys on true\n where: j.k = num::string\n ${TOTAL} }`,
         as: "text",
      },
   "a condition of a stage that does so": {
      model: `source: @b is inv -> { group_by: num; ${SUM} }\n${GATE}${STORED}source: @s is @b extend { join_one: j is keys on true } -> { where: j.k = num::string; group_by: gate is j.k; aggregate: m is m.max() } extend { ${TOTAL} }`,
      as: "text",
   },
   "text of SQL that a stage compares with a given": {
      model: `${STORED}${GROUPED}source: @s is @b -> { where: ${NUM_TEXT} in $T; select: m } extend { ${TOTAL} }`,
      as: "text",
   },
   "text of SQL in the join of a rule's table": {
      model: `${ONE_TEXT}${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { join_one: j is keys on j.k = sql_string("base.NUMT")\n ${TOTAL} }`,
      as: "text",
   },
   "a given that a stage selects and a later one compares": {
      model: `${STORED}${GROUPED}source: @s is @b -> { select: who is $ONE, num, m } -> { where: num::string = who; select: m } extend { ${TOTAL} }`,
      as: "text",
   },
   "a value picked by a given": {
      model: `${STORED}${GROUPED}source: @s is @b extend { measure: total is sum(pick m when num::string = $ONE else 0) }`,
      as: "text",
   },
   "a condition of the caller on a computed value, which no rule reads": {
      model: `#(access_filter) org in $T\n${STORED}source: @s is inv -> { group_by: org, num; ${SUM} } extend { dimension: shown is upper(org)\n ${TOTAL} }`,
      query: "run: @s -> { where: shown = 'A' or shown = 'B'; aggregate: total }",
      as: "org",
   },
   "a condition of the caller on an aggregate": {
      model: `#(access_filter) org in $T\n${STORED}source: @s is inv -> { group_by: org, num; ${SUM} } extend { ${TOTAL} }`,
      query: "run: @s -> { group_by: org; aggregate: total; having: total > 0 }",
      as: "org",
   },
   // On Postgres a composite source with a condition is answered live in any case.
   "a gate computed over a composite source": {
      model: `${STORED}${GROUPED}${STORED}source: @c is inv -> { group_by: id; ${SUM} }\nsource: @s is compose(@c, @b) extend { dimension: gate is num::string\n where: gate = $ONE\n ${TOTAL} }`,
      as: "text",
      on: "duckdb",
   },
   "a gate that the member of a composite source computes": {
      model: `${STORED}source: @b is inv -> { group_by: num; ${SUM} } -> { select: gate is num::string, m }\n${STORED}source: @c is inv -> { group_by: id; ${SUM} }\nsource: @s is compose(@c, @b) extend { where: gate = $ONE\n ${TOTAL} }`,
      as: "text",
      on: "duckdb",
   },
   "a condition of the member of a composite source": {
      model: `${STORED}${GROUPED}${STORED}source: @c is inv -> { group_by: id; ${SUM} }\nsource: @s is compose(@c, @b extend { where: num::string = $ONE }) extend { ${TOTAL} }`,
      query: "run: @s -> { where: num is not null; aggregate: total }",
      as: "text",
      on: "duckdb",
   },
   "a joined composite source on a computed text": {
      model: `source: @b is compose(keys extend { except: k }, keys)\n${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { join_one: j is @b on j.k = num::string\n ${TOTAL} }`,
      query: "run: @s -> { where: j.k = $ONE; aggregate: total }",
      as: "text",
      on: "duckdb",
   },
   "a composite source of a composite source, with a computed gate": {
      model: `${STORED}${GROUPED}${STORED}source: @c is inv -> { group_by: id; ${SUM} }\nsource: @s is compose(@c, compose(@c, @b)) extend { dimension: gate is num::string\n where: gate = $ONE\n ${TOTAL} }`,
      as: "text",
      on: "duckdb",
   },
   "a condition of the caller over a composite source": {
      model: `${STORED}${GROUPED}${STORED}source: @c is inv -> { group_by: id; ${SUM} }\nsource: @s is compose(@c, @b) extend { ${TOTAL} }`,
      query: "run: @s -> { where: num::string = $ONE; aggregate: total }",
      as: "text",
      on: "duckdb",
   },
   "one member of a composite source reads a view": {
      model: `${STORED}source: @b is warehouse.table('PLAIN_VIEW') -> { group_by: org; ${SUM} }\n${STORED}source: @c is inv -> { group_by: org, id; ${SUM} }\nsource: @s is compose(@b, @c) extend { where: org in $T\n ${TOTAL} }`,
      as: "org",
   },
};

const UNUSED_JOIN = "a computed join that the query does not use";

/** Each condition compares columns that real tables hold, by value. */
const SERVED: Record<string, Shape> = {
   "a computed column that no condition reads": {
      model: `#(access_filter) org in $T\n${STORED}source: @s is inv -> { group_by: org, num; ${SUM} } extend { dimension: shown is upper(org)\n ${TOTAL} }`,
      query: "run: @s -> { group_by: shown; aggregate: total }",
      as: "org",
   },
   "a grouped key": {
      model: `#(access_filter) org in $T\n${STORED}source: @s is inv -> { group_by: org, id; ${SUM} } extend { ${TOTAL} }`,
      as: "org",
   },
   "a renamed key, two stages later": {
      model: `#(access_filter) gate in $T\n${STORED}source: @s is inv -> { group_by: o is org, num; ${SUM} } -> { group_by: gate is o; aggregate: m is m.sum() } extend { ${TOTAL} }`,
      as: "org",
   },
   "a number key, compared as a number": {
      model: `#(access_filter) num in $N\n${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { ${TOTAL} }`,
      as: "number",
   },
   "a whole number beside another key": {
      model: `#(access_filter) id in $N\n${STORED}source: @s is inv -> { group_by: id, num; ${SUM} } extend { ${TOTAL} }`,
      as: "number",
   },
   "a key that ignores case": {
      model: `#(access_filter) ci in $T\n${STORED}source: @s is inv -> { group_by: ci; ${SUM} } extend { ${TOTAL} }`,
      as: "name",
      on: "postgres",
   },
   "the member of a composite source that has the gate's column": {
      model: `${STORED}source: @b is inv -> { group_by: org, num; ${SUM} }\n${STORED}source: @c is inv -> { group_by: id; ${SUM} }\nsource: @s is compose(@c, @b) extend { where: org in $T\n ${TOTAL} }`,
      as: "org",
      on: "duckdb",
   },
   "a composite source of a composite source, on plain columns": {
      model: `${STORED}source: @b is inv -> { group_by: org, num; ${SUM} }\n${STORED}source: @c is inv -> { group_by: id; ${SUM} }\nsource: @s is compose(@c, compose(@c, @b)) extend { where: org in $T\n ${TOTAL} }`,
      as: "org",
      on: "duckdb",
   },
   "a joined composite source, on plain columns": {
      model: `source: @b is compose(keys extend { except: k }, keys)\n${STORED}source: @s is inv -> { group_by: k, num; ${SUM} } extend { join_one: j is @b on j.k = k\n ${TOTAL} }`,
      query: "run: @s -> { where: j.k = $ONE; aggregate: total }",
      as: "text",
      on: "duckdb",
   },
   "a join on plain columns": {
      model: `${ONE_TEXT}${STORED}source: @s is inv -> { group_by: k, num; ${SUM} } extend { join_one: j is keys on j.k = k\n ${TOTAL} }`,
      as: "text",
   },
   "a join on numbers of two types, and one more": {
      model: `source: @b is keys extend { join_one: o is other on o.id = id }\n#(access_filter) org in $T\n${STORED}source: @s is inv -> { group_by: org, id, num; ${SUM} } extend { join_one: j is @b on j.num = num and j.fl2 = id\n measure: total is m.sum() { where: j.o.id != 9 } }`,
      as: "org",
   },
   "other conditions of the source and the caller, on plain columns": {
      model: `#(access_filter) org in $T\n${STORED}source: @s is inv -> { group_by: org, dte, a is id, b is id, num; ${SUM} } extend { where: dte > @2019-01-01 and a = b, org in $T or org = 'none' or org is null\n ${TOTAL} }`,
      query: "run: @s -> { where: a != 9 and num < 100; aggregate: total }",
      as: "org",
   },
   "a window beside the gate": {
      model: `#(access_filter) org in $T\n${STORED}source: @s is inv -> { select: org, num, n; calculate: m is sum_window(n) { partition_by: num } } extend { ${TOTAL} }`,
      as: "org",
   },
   "after a limit": {
      model: `#(access_filter) org in $T\n${STORED}source: @s is inv -> { group_by: org; ${SUM}; order_by: m desc; limit: 1 } extend { ${TOTAL} }`,
      as: "org",
   },
   "a condition with a given": {
      model: `${STORED}source: @s is inv -> { group_by: org, num; ${SUM} } extend { where: org in $T\n ${TOTAL} }`,
      as: "org",
   },
   "a condition that leaves values out": {
      model: `${STORED}source: @s is inv -> { group_by: org, num; ${SUM} } extend { where: not (org in $T)\n ${TOTAL} }`,
      as: "org",
   },
   "a condition of the caller": {
      model: `${STORED}source: @s is inv -> { group_by: org, num; ${SUM} } extend { ${TOTAL} }`,
      query: "run: @s -> { where: org in $T; aggregate: total }",
      as: "org",
   },
   "a gate through a join": {
      model: `#(access_filter) b.org in $T\n${STORED}source: @s is inv extend { join_one: b is other on b.id = id\n measure: total is n.sum() }`,
      as: "org",
   },
   "a gate beside a value of a joined grouped source": {
      model: `${GROUPED}#(access_filter) org in $T\n${STORED}source: @s is ${JOINED} -> { select: org, m is b.m } extend { ${TOTAL} }`,
      as: "org",
   },
   "a stored source over a stored one": {
      model: `${STORED}source: @b is inv -> { group_by: num, org; ${SUM} }\n#(access_filter) org in $T\n${STORED}source: @s is @b -> { select: num, org, m } extend { ${TOTAL} }`,
      as: "org",
   },
   "a rollup with the gate's column in its grain": {
      model: `#(access_filter) org in $T\nsource: @s is inv extend { #(rollup) grain=["org"]\n measure: total is n.sum() }`,
      as: "org",
   },
   "a condition on a rollup's key": {
      model: `source: @s is inv extend { where: num in $N\n #(rollup) grain=["num"]\n measure: total is n.sum() }`,
      as: "number",
   },
   "a lock, which reads no field": {
      model: `#(authorize) 'A' in $T\n${STORED}source: @s is inv -> { group_by: num; ${SUM} } extend { ${TOTAL} }`,
      as: "org",
   },
   "a computed condition with a given that nothing protects": {
      model: `${STORED}source: @s is inv -> { group_by: shown is upper(org), num; ${SUM} } extend { where: shown = $FREE\n ${TOTAL} }`,
      as: "org",
   },
   "a condition on a cast, with a given that nothing protects": {
      model: `${STORED}source: @s is inv extend { where: id::string = $FREE\n measure: total is n.sum() }`,
      as: "org",
   },

   [UNUSED_JOIN]: {
      model: `#(access_filter) org in $T\n${STORED}source: @s is inv -> { group_by: org, num; ${SUM} } extend { ${BY_TEXT}\n ${TOTAL} }`,
      as: "org",
   },
   "a data file": {
      model: `#(access_filter) org in $T\n${STORED}source: @s is duckdb.table('data/inv.csv') -> { group_by: org; ${SUM} } extend { ${TOTAL} }`,
      as: "org",
      on: "duckdb",
   },
   "a generated column that is stored": {
      model: `#(access_filter) gg in $T\n${STORED}source: @s is gen -> { group_by: gg, num; ${SUM} } extend { ${TOTAL} }`,
      as: "text",
      on: "postgres",
   },
   "a partitioned table": {
      model: `#(access_filter) org in $T\n${STORED}source: @s is warehouse.table('PARTED') -> { group_by: org; ${SUM} } extend { ${TOTAL} }`,
      as: "org",
      on: "postgres",
   },
};

/** A lake has no generated column, and Publisher stores none of its views or SQL. */
const NOT_IN_A_LAKE = /\bgen\b|_VIEW|\.sql\(|sql_string/;

/** Each column of the instance is then compared in a way that Publisher does not follow. */
const IGNORING_CASE: Record<string, Shape> = {
   "a key that ignores case": {
      model: `#(access_filter) ci in $T\n${STORED}source: @s is inv -> { group_by: ci; ${SUM} } extend { ${TOTAL} }`,
      as: "name",
      isLiveAnyway: true,
   },
   "a plain key beside one": {
      model: `#(access_filter) org in $T\n${STORED}source: @s is inv -> { group_by: org; ${SUM} } extend { ${TOTAL} }`,
      as: "org",
      isLiveAnyway: true,
   },
};

/**
 * Small models made by chance: one or two sources, each stored or not, that join, filter,
 * group, window or select over the two values, and a rule on what is left. `seed`
 * makes the same ones each time.
 */
function madeByChance(count: number, seed: number): Record<string, Shape> {
   let state = seed;
   const chance = (): number => {
      state = (state + 0x6d2b79f5) | 0;
      let t = Math.imul(state ^ (state >>> 15), 1 | state);
      t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
      return ((t ^ (t >>> 14)) >>> 0) / 2 ** 32;
   };
   const pick = <T>(of: readonly T[]): T =>
      of[Math.floor(chance() * of.length)]!;
   type Field = { name: string; type: "text" | "number" };
   const PLAIN: Field[] = [
      { name: "num", type: "number" },
      { name: "num", type: "number" },
      { name: "num", type: "number" },
      { name: "id", type: "number" },
      { name: "k", type: "text" },
   ];
   const text = ({ name, type }: Field) =>
      type === "text"
         ? name
         : pick([`${name}::string`, `sql_string("\${${name}}::TEXT")`]);
   const equal = (a: Field, b: Field): string => {
      const isPlain = a.type === b.type && chance() < 0.6;
      const [x, y] = isPlain ? [a.name, b.name] : [text(a), text(b)];
      return chance() < 0.8 ? `${x} = ${y}` : `${x} >= ${y} and ${x} <= ${y}`;
   };
   const rule = (fields: readonly Field[]): string => {
      const of = pick(fields);
      if (of.type === "number" && chance() < 0.4) return `${of.name} in $N`;
      return text(of) + pick([" = $ONE", " in $T"]);
   };
   /** What stands in an `extend`, and the fields that are there then. */
   const extended = (fields: Field[], join: string) => {
      const lines: string[] = [];
      let all = fields;
      if (chance() < 0.7) {
         const joined = PLAIN.map((f) => ({ ...f, name: `${join}.${f.name}` }));
         const [first] = fields;
         const on =
            chance() < 0.8
               ? equal(pick(joined), pick([first!, pick(fields)]))
               : "true";
         lines.push(`join_one: ${join} is keys on ${on}`);
         all = [...fields, ...joined];
      }
      if (chance() < 0.3) lines.push(`where: ${equal(pick(all), pick(all))}`);
      return { lines, all };
   };
   const made: Record<string, Shape> = {};
   for (let n = 0; n < count; n++) {
      const sources: string[] = [];
      let from = "inv";
      let fields = PLAIN;
      let sum = "n";
      const chain = chance() < 0.5 ? ["@b"] : ["@b", "@c"];
      for (const name of chain) {
         const { lines, all } = extended(fields, `x${sources.length}`);
         const names = chance() < 0.5 ? ["f"] : ["f", "g"];
         const taken = names.map((as) => {
            const of = pick(chance() < 0.5 ? fields : all);
            const isPlain = chance() < 0.85;
            return {
               is: `${as} is ${isPlain ? of.name : text(of)}`,
               field: { name: as, type: isPlain ? of.type : "text" } as Field,
            };
         });
         const outputs = taken.map(({ is }) => is).join(", ");
         const stage = pick([
            `group_by: ${outputs}; aggregate: m is ${sum}.sum()`,
            `group_by: ${outputs}; aggregate: m is ${sum}.sum()`,
            `select: ${outputs}, v is ${sum}; calculate: m is sum_window(v) { partition_by: f }`,
            `select: ${outputs}, m is ${sum}`,
         ]);
         const isStored = name === chain.at(-1) || chance() < 0.5;
         sources.push(
            `${isStored ? STORED : ""}source: ${name} is ${from} extend { ${lines.join("\n ")} } -> { ${stage} }`,
         );
         [from, fields, sum] = [name, taken.map(({ field }) => field), "m"];
      }
      if (chance() < 0.25) {
         // Only the other one has `f`: which of them answers goes by what is read.
         sources.push(
            `${STORED}source: @d is inv -> { group_by: h is id; aggregate: m is n.sum() }`,
            `source: @u is compose(${chance() < 0.5 ? `@d, ${from}` : `${from}, @d`})`,
         );
         from = "@u";
      }
      const { lines, all } = extended(fields, "y");
      const asked = rule(all);
      // A caller may write no text of SQL.
      const place = pick([
         // A gate on a composite source refuses the caller, live and stored alike.
         from === "@u" ? "where" : "gate",
         "where",
         asked.includes("sql_") ? "where" : "caller",
      ]);
      if (place === "where") lines.push(`where: ${asked}`);
      // A gate compares a field: the one of `asked`, or that value under a name.
      const [, value, given] = /^(.*) ((?:=|in) \$\w+)$/.exec(asked)!;
      if (place === "gate") lines.push(`dimension: gate is ${value}`);
      const gate = place === "gate" ? `#(access_filter) gate ${given}\n` : "";
      sources.push(
         `${gate}source: @s is ${from} extend { ${[...lines, TOTAL].join("\n ")} }`,
      );
      made[`${n}`] = {
         model: sources.join("\n"),
         as: "text",
         ...(place === "caller" && {
            query: `run: @s -> { where: ${asked}; aggregate: total }`,
         }),
      };
   }
   return made;
}

const CAST_BY_FREE =
   "a condition on a cast, with a given that nothing protects";

const IN_DUCKDB = {
   type: "duckdb",
   duckdbConnection: { setupSQL: "SELECT 1" },
};

type Db = "duckdb" | "ignoring case" | "ducklake" | "postgres";
/** `stored`: whether a stored table answers. Undefined: either way, if it says what live does. */
const shapesOf = (of: Record<string, Shape>, stored?: boolean) =>
   Object.entries(of).map(([name, one]) => ({ name, one, stored }));
const SHAPES = [...shapesOf(LIVE, false), ...shapesOf(SERVED, true)];
const MADE = shapesOf(madeByChance(160, 20261228));
/** Of {@link MADE} in one package: the time to load one grows faster than its files. */
const MADE_IN_ONE = 40;

const named = (text: string, i: number) =>
   text.replace(/@([sbcdu])\b/g, `$1${i}`);

const PACKAGES: { db: Db; label: string; shapes: typeof MADE }[] = (
   ["duckdb", ...(POSTGRES_URL ? (["postgres"] as const) : [])] as const
).flatMap((db) => [
   { db, label: db, shapes: SHAPES },
   ...Array.from({ length: MADE.length / MADE_IN_ONE }, (_, at) => ({
      db,
      label: `${db}, by chance ${at + 1}`,
      shapes: MADE.slice(at * MADE_IN_ONE, (at + 1) * MADE_IN_ONE),
   })),
]);
PACKAGES.push({
   db: "ignoring case",
   label: "ignoring case",
   shapes: shapesOf(IGNORING_CASE, false),
});
if (POSTGRES_URL) {
   PACKAGES.push({ db: "ducklake", label: "ducklake", shapes: SHAPES });
}

/** Of each of {@link MADE}, whether a stored table answered it. */
const answeredByChance = new Map<Db, boolean[]>(
   PACKAGES.filter(({ shapes }) => shapes === SHAPES)
      .filter(({ db }) => db !== "ducklake")
      .map(({ db }) => [db, []]),
);

for (const { db, label, shapes } of PACKAGES) {
   describe(`queries with an access term over stored tables (${label})`, () => {
      const engine = db === "postgres" ? "postgres" : "duckdb";
      const q = (name: string) =>
         db === "postgres" ? `${SCHEMA}.${name}` : name;
      const mine = shapes
         .map((one, i) => ({ ...one, i }))
         .filter(
            ({ one }) =>
               (one.on ?? engine) === engine &&
               !(db === "ducklake" && NOT_IN_A_LAKE.test(one.model)),
         );
      let restore: () => void;
      let held: Awaited<ReturnType<typeof openTempStorage>>;
      let env: Environment;
      let service: MaterializationService;
      let model: Model;
      /** By source, the codes of the warnings of its access rules. */
      let warned: Map<string, string[]>;

      const files = (): Record<string, string> => {
         const placed: [string, string][] = [
            ["INV", q("inv")],
            ["GROUPED_VIEW", q("grouped_view")],
            ["PLAIN_VIEW", q("plain_view")],
            ["PARTED", q("parted")],
            ["NUMT", "num::TEXT"],
            ["::TEXT", db === "postgres" ? "::text" : "::varchar"],
         ];
         const models = mine.map(({ one, i }) =>
            placed.reduce(
               (text, [from, to]) => text.replaceAll(from, to),
               named(one.model, i),
            ),
         );
         return {
            "data/inv.csv": "id,n,org\n1,1,A\n2,2,B\n",
            "model.malloy": [
               "##! experimental { givens parameters access_modifiers composite_sources sql_functions }",
               "#(secure)\ngiven: T :: string[]",
               "#(secure)\ngiven: N :: number[]",
               // A gate reads it, so it is protected without a mark.
               "given: ONE :: string",
               "given: FREE :: string is 'A'",
               `source: inv is warehouse.table('${q("inv")}')`,
               `source: other is warehouse.table('${q("other")}')`,
               `source: keys is warehouse.table('${q("other")}')`,
               db === "ducklake"
                  ? ""
                  : `source: gen is warehouse.table('${q("gen")}')`,
               ...models,
            ].join("\n"),
         };
      };

      const settled = async (id: string): Promise<Materialization> => {
         for (const end = Date.now() + 240_000; Date.now() < end; ) {
            const run = await held.repo.getMaterializationById(id);
            if (run && ["MANIFEST_FILE_READY", "FAILED"].includes(run.status)) {
               return run;
            }
            await new Promise((resolve) => setTimeout(resolve, 50));
         }
         throw new Error("the run did not end");
      };

      /** Each table that a build of the package names. */
      const BUILT = new RegExp(`${PKG}__`);
      const ask = async (query: string, givens: Record<string, unknown>) => {
         const answer = await model.runQuery(
            unrecordedAudit(),
            { query, givens } as never,
            QueryPrivileges.of({ includeHiddenFilesAndSources: true }),
         );
         const [row] = answer.compactResult as Record<string, unknown>[];
         const total = row?.total;
         const stored = answer.path?.servedBy.kind !== "live";
         // The SQL that ran: a live answer names no built table at any depth.
         expect(BUILT.test(JSON.stringify(answer.result))).toBe(stored);
         return {
            total: total == null ? null : Number(total),
            stored,
            why: answer.path?.considered?.map(({ reason }) => reason),
         };
      };

      beforeAll(async () => {
         restore = installSettings({
            env: { PUBLISHER_ALLOW_DUCKDB_SETUP_SQL: "true" },
         }).restore;
         await __setPackageLoadPoolForTests(null);
         held = await openTempStorage("access-terms-", {
            id: ENV_ID,
            name: ENV,
         });
         const url = new URL(POSTGRES_URL ?? "postgres://unused");
         const lake = {
            catalog: {
               postgresConnection: {
                  host: url.hostname,
                  port: Number(url.port || 5432),
                  databaseName: url.pathname.slice(1),
                  userName: decodeURIComponent(url.username),
                  password: decodeURIComponent(url.password),
               },
               metadataSchema: SCHEMA,
            },
            storage: { bucketUrl: `${held.root}/lake/` },
         };
         env = await Environment.create(ENV, held.envPath, [
            {
               name: "warehouse",
               ...{
                  duckdb: IN_DUCKDB,
                  "ignoring case": IN_DUCKDB,
                  ducklake: {
                     type: "ducklake",
                     managed: true,
                     ducklakeConnection: lake,
                  },
                  postgres: {
                     type: "postgres",
                     postgresConnection: { connectionString: POSTGRES_URL },
                  },
               }[db],
            } as never,
         ]);
         env.bindVersions(held.repo, ENV_ID, {
            downloaderFor: (_name, location) => (staging) =>
               fs.promises.cp(location, staging, { recursive: true }),
         });
         env.setRunStoreBindingResolver(
            runStoreBindingResolverFor(held.repo, ENV_ID),
         );
         service = serviceOverEnvironment(
            () => held.repo,
            () => env,
         );
         const pg = db === "postgres";
         if (pg || db === "ducklake") {
            const server = new PostgresConnection("p", {}, {
               connectionString: POSTGRES_URL!,
            } as never);
            await server.runSQL(`DROP SCHEMA IF EXISTS ${SCHEMA} CASCADE`);
            await server.runSQL(`CREATE SCHEMA ${SCHEMA}`);
            await server.runSQL(
               `CREATE COLLATION ${SCHEMA}.folded (provider = icu, locale = 'und-u-ks-level2', deterministic = false)`,
            );
            await server.close();
         }
         // A lake's connection only reads, so its tables are written by another.
         let writer: DuckDBConnection | undefined;
         if (db === "ducklake") {
            fs.mkdirSync(path.join(held.root, "writer"));
            writer = new DuckDBConnection(
               "writer",
               ":memory:",
               path.join(held.root, "writer"),
            );
            await attachDuckLakeReadWrite(writer, "warehouse", lake);
            await writer.runSQL("USE warehouse.main");
         }
         const sql = async (text: string) =>
            (writer ?? (await env.getMalloyConnection("warehouse"))).runSQL(
               text,
            );
         const ignoring = {
            duckdb: "varchar",
            ducklake: "varchar",
            "ignoring case": "varchar COLLATE NOCASE",
            postgres: `text COLLATE ${SCHEMA}.folded`,
         }[db];
         const columns =
            `id int, txt varchar, fl double precision, num ${pg ? "numeric" : "double"}, ` +
            `ci ${ignoring}, n int, org varchar, ` +
            "k varchar, dte date, fl2 double precision";
         const rows =
            "(1, '1', 1, 1.0, 'Acme', 1, 'A', '1.0', '2020-01-01', 1), " +
            "(2, '2', 2, 2.0, 'acme', 2, 'B', '2.0', '2020-01-02', 2)";
         for (const [name, more] of [
            ["inv", ""],
            ["other", ""],
            [
               "gen",
               pg
                  ? ", gg text GENERATED ALWAYS AS (num::text) STORED"
                  : ", gg varchar GENERATED ALWAYS AS (num::varchar) VIRTUAL",
            ],
         ]) {
            if (db === "ducklake" && name === "gen") continue;
            await sql(`CREATE TABLE ${q(name!)} (${columns}${more})`);
            await sql(
               `INSERT INTO ${q(name!)} (id, txt, fl, num, ci, n, org, k, dte, fl2) VALUES ${rows}`,
            );
         }
         await sql(
            `CREATE VIEW ${q("grouped_view")} AS SELECT num::${pg ? "text" : "varchar"} AS gate, m ` +
               `FROM (SELECT num, sum(n) AS m FROM ${q("inv")} GROUP BY num) x`,
         );
         await sql(
            `CREATE VIEW ${q("plain_view")} AS SELECT * FROM ${q("inv")}`,
         );
         if (pg) {
            await sql(
               `CREATE TABLE ${q("parted")} (${columns}) PARTITION BY LIST (org)`,
            );
            await sql(
               `CREATE TABLE ${q("parted_all")} PARTITION OF ${q("parted")} DEFAULT`,
            );
            await sql(`INSERT INTO ${q("parted")} SELECT * FROM ${q("inv")}`);
         }
         await writer?.close();
         const location = path.join(held.root, "sources");
         writePackageFiles(location, files(), {
            manifest: {
               name: PKG,
               version: "1.0.0",
               materialization: { scope: "package" },
            },
         });
         await env
            .getVersionService()!
            .publish(
               PKG,
               (staging) =>
                  fs.promises.cp(location, staging, { recursive: true }),
               { sourceLocation: location, promotion: "on-publish" },
            );
         const created = await service.createMaterialization(ENV, PKG, {
            versionId: VERSION,
            forceRefresh: true,
         });
         const run = await settled(created.id);
         expect(run.error ?? null).toBeNull();
         const pkg = await env.getPackage(parsePackageName(PKG), false, {
            versionId: VERSION,
         });
         model = (await heldModel(pkg, "model.malloy"))!;
         warned = new Map();
         for (const one of pkg.getPackageMetadata({
            accessRuleWarnings: true,
         }).warnings ?? []) {
            const { code = "", subject = "" } = one;
            if (!/access-rule/.test(code)) continue;
            warned.set(subject, [...(warned.get(subject) ?? []), code]);
         }
      }, 300_000);

      afterAll(async () => {
         await env?.closeAllConnections().catch(() => undefined);
         await disposeTempStorage(held);
         restore();
         await __setPackageLoadPoolForTests(null);
      });

      it.skipIf(shapes !== SHAPES)(
         "warns of each source whose rule, or what may be one, no table answers",
         () => {
            const of = (name: string) => {
               const shape = mine.find((one) => one.name === name);
               return shape && (warned.get(`s${shape.i}`) ?? []);
            };
            const live = ["access-rule-answers-live"];
            for (const name of [
               "a gate on a rounded key",
               "a rule on a plain column that a join sets equal to a computed one",
               "a condition of the source that sets the rule's column equal to a computed one",
               "SQL that groups nothing",
               "a database view that groups nothing",
            ]) {
               expect([name, of(name) ?? live]).toEqual([name, live]);
            }
            const may = ["given-may-be-access-rule"];
            expect(of(CAST_BY_FREE)).toEqual(may);
            // Another query of the source may use it.
            expect(of(UNUSED_JOIN)).toEqual(live);
            // It can name a composite source that is served all the same.
            const others = mine.filter(({ stored, name, one }) =>
               stored &&
               name !== UNUSED_JOIN &&
               !/\$FREE|@s is compose\(/.test(one.model)
                  ? of(name)!.length > 0
                  : false,
            );
            expect(others.map(({ name }) => name)).toEqual([]);
         },
      );

      for (const { name, one, stored, i } of mine) {
         const by =
            stored === undefined
               ? "live's answer, by chance"
               : stored
                 ? "a stored table answers"
                 : "live answers";
         it(`${by}: ${name.trim()}`, async () => {
            const query = named(
               one.query ?? "run: @s -> { aggregate: total }",
               i,
            );
            type Answer = Awaited<ReturnType<typeof ask>> | string;
            const served: Answer[] = [];
            const live: Answer[] = [];
            for (const value of VALUES[one.as][engine]) {
               const givens =
                  typeof value === "number"
                     ? { N: [value] }
                     : { T: [value], ONE: value, N: [Number(value) || 0] };
               served.push(await ask(query, givens).catch(String));
               model.setServeBindings([]);
               live.push(await ask(query, givens).catch(String));
               (
                  model as unknown as { bindingsOverride: undefined }
               ).bindingsOverride = undefined;
            }
            const totals = (answers: Answer[]) =>
               answers.map((one) =>
                  typeof one === "string" ? one : one.total,
               );
            const isStored = served.map(
               (one) => typeof one !== "string" && one.stored,
            );
            if (stored === undefined) {
               answeredByChance.get(db)!.push(isStored[0]!);
               const made = named(one.model, i);
               expect([made, ...totals(served)]).toEqual([
                  made,
                  ...totals(live),
               ]);
               return;
            }
            expect({
               totals: totals(served),
               stored: isStored,
               ...(stored || one.isLiveAnyway
                  ? {}
                  : {
                       why: served.map((one) =>
                          typeof one === "string"
                             ? one
                             : one.why?.every(
                                  (reason) => reason === "ROW_LEVEL_GATE",
                               ),
                       ),
                    }),
            }).toEqual({
               totals: totals(live),
               stored: served.map((one) =>
                  typeof one === "string" ? false : stored,
               ),
               ...(stored || one.isLiveAnyway ? {} : { why: [true, true] }),
            });
         }, 60_000);
      }
   });
}

for (const [db, answered] of answeredByChance) {
   it(`stored tables answered some of those made by chance, and live others (${db})`, () => {
      const count = answered.filter(Boolean).length;
      expect(answered.length).toBe(MADE.length);
      expect(count).toBeGreaterThan(10);
      expect(answered.length - count).toBeGreaterThan(10);
   });
}
