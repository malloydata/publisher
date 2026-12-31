// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * R4 for a stored timestamp truncation read by a stage that belongs to
 * another source (issue #3103). A `#(materialize)` query cuts `ts` to a day
 * in Paris; the served copy restates the stored day as a truncation, which is
 * the same value only in Paris. A source that reads the day in its own query
 * (`by_day is visits -> { group_by: visit_day }`) cuts it in its own stage's
 * zone, whatever zone the caller's query runs in, so that stage decides:
 *
 * - a stage in another zone than the day was cut in: live, declined with the
 *   served copy's time-zone code, however the stage is reached (the queried
 *   source's query, one below it, a join's, a named query's, a query inside a
 *   `.sql()` source);
 * - a stage in the same zone, or one that reads no truncation: the table;
 * - no zone anywhere: the table.
 *
 * A reader that is itself `#(materialize)` holds live's values: its build
 * does not cut the stored day again either.
 */

import { afterAll, beforeAll, describe, expect, it, spyOn } from "bun:test";
import { logger } from "../../../src/logger";
import { strictRowDifference } from "../../../src/test_helpers/conformance/answer_difference";
import {
   buildScenario,
   disposeScenarios,
   rowDifference,
   type R4Fixture,
} from "./harness";

const seedSql = [
   `CREATE TABLE ev AS SELECT * FROM (VALUES
      (1, 10.5, TIMESTAMP '2025-12-31 23:30:00'),
      (2, 20.0, TIMESTAMP '2025-12-31 12:00:00'),
      (3, 5.5, TIMESTAMP '2025-07-31 22:10:00'),
      (4, 1.0, TIMESTAMP '2025-08-01 05:30:00'),
      (5, 3.0, TIMESTAMP '2025-12-31 02:00:00')
    ) AS t(id, amt, ts)`,
];

const model = `source: raw is duckdb.sql("SELECT * FROM ev")

#(materialize) name="visits_t"
source: visits is raw -> {
  timezone: 'Europe/Paris'
  group_by: id, visit_day is ts.day, visit_week is ts.week, visit_month is ts.month
} extend { primary_key: id }

#(materialize) name="visits_utc_t"
source: visits_utc is raw -> {
  group_by: id, visit_day is ts.day
} extend { primary_key: id }

source: zoned_base is raw extend {
  timezone: 'Europe/Paris'
  dimension: visit_day is ts.day
}
source: by_day is visits -> { group_by: visit_day }
source: by_day_selected is visits -> { select: visit_day }
source: by_day_expression is visits -> { select: d is visit_day + 0 seconds }
source: by_day_filtered is visits -> { where: visit_day >= @2025-12-31; group_by: id }
source: by_week is visits -> { group_by: visit_week }
source: by_month is visits -> { group_by: visit_month }
source: by_day_nested is visits -> { group_by: id; nest: day_nest is { group_by: visit_day } }
source: by_day_twice is by_day -> { group_by: visit_day }
source: by_day_paris is visits -> { timezone: 'Europe/Paris'; group_by: visit_day }
source: by_day_extended is visits extend { timezone: 'Europe/Paris' } -> { group_by: visit_day }
source: by_day_paris_twice is by_day_paris -> { group_by: visit_day }
source: by_id is visits -> { group_by: id }

#(materialize) name="visits_la_t"
source: visits_la is raw -> {
  timezone: 'America/Los_Angeles'
  group_by: id, visit_day is ts.day, visit_week is ts.week, visit_month is ts.month
}
source: la_by_day is visits_la -> { group_by: visit_day }
source: la_by_week is visits_la -> { group_by: visit_week }
source: la_by_month is visits_la -> { group_by: visit_month }
source: la_by_day_la is visits_la -> { timezone: 'America/Los_Angeles'; group_by: visit_day }

source: utc_by_day is visits_utc -> { group_by: visit_day }
source: utc_by_day_paris is visits_utc -> { timezone: 'Europe/Paris'; group_by: visit_day }

query: day_list is visits -> { group_by: visit_day }
query: day_list_paris is visits -> { timezone: 'Europe/Paris'; group_by: visit_day }
source: from_named is day_list

source: ev_joined is raw extend {
  join_one: visits on id = visits.id
}
source: joined_days is ev_joined -> { group_by: visit_day is visits.visit_day }
source: joined_days_paris is ev_joined -> {
  timezone: 'Europe/Paris'
  group_by: visit_day is visits.visit_day
}
source: keyed_days is visits -> { group_by: id, visit_day } extend { primary_key: id }
source: joins_a_reader is raw extend { join_one: keyed_days on id = keyed_days.id }

source: embedded is duckdb.sql("""
  SELECT * FROM %{ visits -> { group_by: visit_day } }
""")

#(materialize) name="day_table_t"
source: day_table is visits -> { group_by: visit_day; aggregate: n is count() }

#(materialize) name="day_table_la_t"
source: day_table_la is visits_la -> { group_by: visit_day; aggregate: n is count() }

#(materialize) name="day_table_paris_t"
source: day_table_paris is visits -> {
  timezone: 'Europe/Paris'
  group_by: visit_day
  aggregate: n is count()
}

source: zoned_joined_day is raw extend {
  timezone: 'Europe/Paris'
  join_one: d is zoned_base on id = d.id
} -> { select: id, ts, visit_day is d.visit_day }
#(materialize) name="zoned_joined_day_t"
source: stored_joined_day is zoned_joined_day extend { primary_key: id }
#(materialize) name="passed_day_t"
source: passed_day is stored_joined_day -> { select: id, visit_day }
#(materialize) name="joined_day_table_t"
source: joined_day_table is ev_joined -> {
  group_by: visit_day is visits.visit_day
  aggregate: n is count()
}
#(materialize) name="joined_day_field_t"
source: joined_day_field is raw extend {
  join_one: visits on id = visits.id
  dimension: joined_day is visits.visit_day
}
#(materialize) name="inlined_t" inline=["visits"]
source: inlined is raw extend { join_one: visits on id = visits.id }

#(materialize) name="inlined_dims_t" inline=["visits"]
source: inlined_dims is raw extend {
  join_one: visits on id = visits.id
  dimension:
    joined_day is visits.visit_day
    joined_again is joined_day
    joined_pick is pick visits.visit_day when id > 2 else visits.visit_day
    own_day is ts.day
}
#(materialize) name="inlined_utc_dims_t" inline=["visits_utc"]
source: inlined_utc_dims is raw extend {
  join_one: visits_utc on id = visits_utc.id
  dimension: joined_day is visits_utc.visit_day
}
#(materialize) name="inlined_uses_t" inline=["visits"]
source: inlined_uses is raw extend {
  join_one: visits on id = visits.id
  dimension:
    joined_month is visits.visit_day.month
    joined_late is visits.visit_day > @2025-12-01
    joined_hour is hour(visits.visit_day)
  measure: last_day is max(visits.visit_day)
  view: by_month is { group_by: joined_month; aggregate: n is count() }
}
source: inlined_total is inlined -> { aggregate: total is amt.sum() }
source: inlined_child is inlined extend {
  dimension: child_day is visits.visit_day
  dimension: child_pick is pick visits.visit_day when id > 2 else ts.day
}
source: inlined_child_filtered is inlined extend {
  where: visits.visit_day > @2025-08-15
}
#(materialize) name="inlined_paris_t" inline=["visits"]
source: inlined_paris is raw extend {
  timezone: 'Europe/Paris'
  join_one: visits on id = visits.id
  dimension: joined_day is visits.visit_day, joined_month is visits.visit_day.month
  measure: last_day is max(visits.visit_day)
}
source: inlined_paris_filtered is inlined_paris extend {
  where: visits.visit_day > @2025-08-15
}
#(materialize) name="inlined_utc_paris_t" inline=["visits_utc"]
source: inlined_utc_paris is raw extend {
  timezone: 'Europe/Paris'
  join_one: visits_utc on id = visits_utc.id
  dimension: joined_day is visits_utc.visit_day, big is amt > 5
}
source: ev_joined_utc is raw extend { join_one: visits_utc on id = visits_utc.id }
#(materialize) name="joined_utc_day_paris_t"
source: joined_utc_day_paris is ev_joined_utc -> {
  timezone: 'Europe/Paris'
  group_by: visit_day is visits_utc.visit_day
}
#(materialize) name="stage_dims_t" inline=["visits"]
source: stage_dims is raw -> {
  timezone: 'America/Los_Angeles'
  group_by: id, la_day is ts.day
} extend {
  join_one: visits on id = visits.id
  dimension: joined_day is visits.visit_day
}
#(materialize) name="paired_dims_t" inline=["visits"]
source: paired_dims is raw extend {
  primary_key: id
  join_many: visits on id = visits.id
  dimension: joined_day is visits.visit_day
}
source: rolled_join is raw extend {
  join_one: visits on id = visits.id
  dimension: joined_day is visits.visit_day
  #(rollup) grain=["joined_day"]
  measure: n is count()
}

source: passed_paris is visits -> {
  timezone: 'Europe/Paris'
  group_by: id, visit_day
} -> { timezone: 'Europe/Paris'; group_by: id, visit_day } extend { primary_key: id }
source: passed_unzoned is visits -> { group_by: id, visit_day } extend { primary_key: id }
#(materialize) name="inlined_passed_t" inline=["passed_paris"]
source: inlined_passed is raw extend {
  timezone: 'Europe/Paris'
  join_one: passed_paris on id = passed_paris.id
}
#(materialize) name="inlined_unzoned_t" inline=["passed_unzoned"]
source: inlined_unzoned is raw extend {
  timezone: 'Europe/Paris'
  join_one: passed_unzoned on id = passed_unzoned.id
}
#(materialize) name="joined_passed_t"
source: joined_passed is raw extend {
  timezone: 'Europe/Paris'
  join_one: passed_paris on id = passed_paris.id
} -> { timezone: 'Europe/Paris'; group_by: id, visit_day is passed_paris.visit_day }

source: nests_day is raw -> {
  group_by: id
  nest: n is { group_by: visit_day is ts.day }
} extend { primary_key: id }
source: lifted is nests_day -> {
  timezone: 'Europe/Paris'
  group_by: id, visit_day is n.visit_day
} extend { primary_key: id }
#(materialize) name="joined_lifted_t"
source: joined_lifted is raw extend { join_one: lifted on id = lifted.id } -> {
  timezone: 'Europe/Paris'
  group_by: id, visit_day is lifted.visit_day
}
#(materialize) name="inlined_lifted_t" inline=["lifted"]
source: inlined_lifted is raw extend {
  timezone: 'Europe/Paris'
  join_one: lifted on id = lifted.id
}
#(materialize) name="nest_zone_t"
source: nest_zone is raw -> {
  timezone: 'Europe/Paris'
  group_by: id
  nest: n is { timezone: 'Asia/Tokyo'; group_by: visit_day is ts.day }
} -> { timezone: 'Europe/Paris'; group_by: id, visit_day is n.visit_day }

#(materialize) name="beside_nest_t"
source: beside_nest is raw -> {
  timezone: 'Europe/Paris'
  group_by: id, visit_day is ts.day
  nest: n is { group_by: visit_week is ts.week }
}
source: visits_in_paris is visits extend { timezone: 'Europe/Paris' }
#(materialize) name="tokyo_visits_t"
source: tokyo_visits is visits extend {
  timezone: 'Asia/Tokyo'
  dimension: seen_day is visit_day
}
source: nests_in_tokyo is tokyo_visits -> {
  timezone: 'Europe/Paris'
  group_by: id
  nest: n is { group_by: visit_day is seen_day }
} -> { timezone: 'Europe/Paris'; group_by: id, visit_day is n.visit_day } extend { primary_key: id }
source: joins_nests_in_tokyo is raw extend { join_one: nests_in_tokyo on id = nests_in_tokyo.id }

#(materialize) name="paired_t" inline=["visits"]
source: paired is raw extend {
  primary_key: id
  join_many: visits on id = visits.id
}
#(materialize) name="own_day_t"
source: own_day is ev_joined -> { group_by: own_day is ts.day; aggregate: n is count() }

source: ny_base is duckdb.sql("SELECT * FROM ev") extend {
  timezone: 'America/New_York'
  dimension: ts_hr is hour(ts), ts_day is ts.day
}
#(materialize) name="ny_t"
source: ny is ny_base extend { measure: total is amt.sum() }
#(materialize) name="ny_late_t"
source: ny_late is duckdb.sql("SELECT * FROM ev") extend {
  timezone: 'America/New_York'
  where: ts >= @2025-12-31
}
source: ny_late_count is ny_late -> { aggregate: n is count() }
source: ny_late_count_utc is ny_late -> { timezone: 'UTC'; aggregate: n is count() }
source: ny_by_hour is ny -> { group_by: ts_hr }
source: ny_by_hour_utc is ny -> { timezone: 'UTC'; group_by: ts_hr }
source: ny_by_day_utc is ny -> { timezone: 'UTC'; group_by: ts_day }
`;

type Outcome = "table" | "live";

const ALL = "-> { select: * }";
const CASES: [string, string, Outcome][] = [
   ["the issue's reader", `run: by_day ${ALL}`, "live"],
   ["a reader's select", `run: by_day_selected ${ALL}`, "live"],
   [
      "an inlined day passed on in the zone it was cut in",
      "run: inlined_passed -> { timezone: 'Europe/Paris'; group_by: id, passed_paris.visit_day }",
      "table",
   ],
   [
      "an inlined day passed on in one zone, read in another",
      "run: inlined_passed -> { timezone: 'UTC'; group_by: id, passed_paris.visit_day }",
      "live",
   ],
   [
      "an inlined day passed on in another zone than it was cut in",
      "run: inlined_unzoned -> { timezone: 'Europe/Paris'; group_by: id, passed_unzoned.visit_day }",
      "live",
   ],
   [
      "a joined day passed on in the zone it was cut in",
      "run: joined_passed -> { timezone: 'Europe/Paris'; group_by: id, visit_day }",
      "table",
   ],
   [
      "a joined day lifted out of a nest, cut in another zone",
      "run: joined_lifted -> { timezone: 'Europe/Paris'; group_by: id, visit_day }",
      "live",
   ],
   [
      "an inlined day lifted out of a nest, cut in another zone",
      "run: inlined_lifted -> { timezone: 'Europe/Paris'; group_by: id, lifted.visit_day }",
      "live",
   ],
   [
      "a day lifted out of a nest that sets a zone of its own",
      "run: nest_zone -> { timezone: 'Europe/Paris'; group_by: id, visit_day }",
      "live",
   ],
   [
      "a stored day beside a nest, one zone in both",
      "run: beside_nest -> { timezone: 'Europe/Paris'; group_by: id, visit_day }",
      "table",
   ],
   [
      "a query with an extend: block, over a source given the zone",
      "run: visits_in_paris -> { extend: { dimension: two is 2 } group_by: id, visit_day }",
      "live",
   ],
   [
      "a day read in a nest that runs in its source's zone",
      "run: nests_in_tokyo -> { timezone: 'Europe/Paris'; group_by: id, visit_day }",
      "live",
   ],
   [
      "the same day, through a join",
      "run: joins_nests_in_tokyo -> { timezone: 'Europe/Paris'; group_by: id, nests_in_tokyo.visit_day }",
      "live",
   ],
   [
      "a stored query that passes on another query's day",
      "run: passed_day -> { select: * }",
      "live",
   ],
   [
      "a reader of an inlined join's table",
      `run: inlined_total ${ALL}`,
      "table",
   ],
   [
      "a reader of an inlined join's table, the caller in another zone",
      "run: inlined_total -> { timezone: 'Europe/Paris'; select: * }",
      "live",
   ],
   [
      "a reader of a table filtered on a time, the caller in another zone",
      "run: ny_late_count -> { timezone: 'UTC'; select: * }",
      "live",
   ],
   ["an expression over the day", `run: by_day_expression ${ALL}`, "live"],
   ["a filter on the day", `run: by_day_filtered ${ALL}`, "live"],
   ["a week", `run: by_week ${ALL}`, "live"],
   ["a month", `run: by_month ${ALL}`, "live"],
   [
      "a nest in the reader",
      "run: by_day_nested -> { select: id, day_nest }",
      "live",
   ],
   ["a reader of a reader", `run: by_day_twice ${ALL}`, "live"],
   ["a named query", "run: day_list", "live"],
   ["a source over a named query", `run: from_named ${ALL}`, "live"],
   ["a reader through a join", `run: joined_days ${ALL}`, "live"],
   [
      "a query's own read through a join",
      "run: ev_joined -> { group_by: visits.visit_day }",
      "live",
   ],
   [
      "a joined reader's day",
      "run: joins_a_reader -> { group_by: keyed_days.visit_day }",
      "live",
   ],
   ["a query inside a .sql() source", `run: embedded ${ALL}`, "live"],
   [
      "a reader in UTC under a query in Paris",
      "run: by_day -> { timezone: 'Europe/Paris'; select: * }",
      "live",
   ],
   [
      "a reader written inline",
      "run: visits -> { group_by: visit_day } -> { select: * }",
      "live",
   ],
   ["a Los Angeles day", `run: la_by_day ${ALL}`, "live"],
   ["a Los Angeles week", `run: la_by_week ${ALL}`, "live"],
   ["a Los Angeles month", `run: la_by_month ${ALL}`, "live"],
   ["a Los Angeles day read in its zone", `run: la_by_day_la ${ALL}`, "table"],
   ["a day cut in UTC, read in Paris", `run: utc_by_day_paris ${ALL}`, "live"],
   ["a stored hour read in UTC", `run: ny_by_hour_utc ${ALL}`, "live"],
   [
      "a stored day of a zoned base, read in UTC",
      `run: ny_by_day_utc ${ALL}`,
      "live",
   ],

   [
      "rows filtered in New York, read in UTC under a New York query",
      "run: ny_late_count_utc -> { timezone: 'America/New_York'; select: * }",
      "live",
   ],
   [
      "rows filtered in New York, read there",
      `run: ny_late_count ${ALL}`,
      "table",
   ],
   ["a reader in the same zone", `run: by_day_paris ${ALL}`, "table"],
   [
      "a reader in the same zone, naming the day",
      "run: by_day_paris -> { group_by: visit_day }",
      "live",
   ],
   [
      "the stored source, in the day's zone",
      "run: visits -> { timezone: 'Europe/Paris'; group_by: visit_day }",
      "table",
   ],
   [
      "a reader over a source given the zone",
      `run: by_day_extended ${ALL}`,
      "table",
   ],
   [
      "a reader of a reader in the same zone",
      `run: by_day_paris_twice ${ALL}`,
      "table",
   ],
   ["a named query in the same zone", "run: day_list_paris", "table"],
   ["a join in the same zone", `run: joined_days_paris ${ALL}`, "table"],
   ["a reader of no truncation", `run: by_id ${ALL}`, "table"],
   ["no zone anywhere", `run: utc_by_day ${ALL}`, "table"],
   [
      "no zone anywhere, read directly",
      "run: visits_utc -> { group_by: visit_day }",
      "table",
   ],
   ["a stored hour read in its base's zone", `run: ny_by_hour ${ALL}`, "table"],
   [
      "a materialized reader's count",
      "run: day_table -> { aggregate: t is n.sum() }",
      "table",
   ],
   [
      "a materialized reader's own day, cut in a join",
      "run: joined_day_table -> { group_by: visit_day, n }",
      "live",
   ],
   [
      "a materialized reader's own day, cut in a join, read by another source",
      "run: joined_day_table -> { group_by: visit_day } -> { select: * }",
      "live",
   ],
   [
      "a dimension over a joined day",
      "run: joined_day_field -> { group_by: joined_day }",
      "live",
   ],
   [
      "an inlined join's day",
      "run: inlined -> { group_by: visits.visit_day }",
      "live",
   ],
   [
      "a dimension over an inlined join's day",
      "run: inlined_dims -> { group_by: id, joined_day }",
      "live",
   ],
   [
      "a dimension over that dimension",
      "run: inlined_dims -> { group_by: id, joined_again }",
      "live",
   ],
   [
      "a pick over an inlined join's day",
      "run: inlined_dims -> { group_by: id, joined_pick }",
      "live",
   ],
   [
      "a filter on a dimension over an inlined join's day",
      "run: inlined_dims -> { where: joined_day = @2025-12-31 00:00; group_by: id }",
      "live",
   ],
   ...["joined_month", "last_day"].map((f): [string, string, Outcome] => [
      `${f}, over an inlined join's day`,
      `run: inlined_uses -> { ${f === "last_day" ? "aggregate" : "group_by"}: ${f} }`,
      "live",
   ]),
   [
      "a view over an inlined join's day",
      "run: inlined_uses -> by_month",
      "live",
   ],
   [
      "a source whose fields use an inlined join's day, not reading them",
      "run: inlined_uses -> { aggregate: n is count(), t is amt.sum() }",
      "table",
   ],
   [
      "a child source's dimension over an inlined join's day",
      "run: inlined_child -> { group_by: id, child_day }",
      "live",
   ],
   [
      "a child source's other field",
      "run: inlined_child -> { aggregate: t is amt.sum() }",
      "table",
   ],
   [
      "a child source filtered on an inlined join's day",
      "run: inlined_child_filtered -> { aggregate: n is count() }",
      "live",
   ],
   ...[
      "group_by: id, joined_day",
      "group_by: id, joined_month",
      "aggregate: last_day",
   ].map((body): [string, string, Outcome] => [
      `an inlined join's day read where it was cut (${body})`,
      `run: inlined_paris -> { ${body} }`,
      "table",
   ]),
   [
      "a source filtered on an inlined join's day, where it was cut",
      "run: inlined_paris_filtered -> { aggregate: n is count() }",
      "table",
   ],
   [
      "the same, read in another zone",
      "run: inlined_paris_filtered -> { timezone: 'UTC'; aggregate: n is count() }",
      "live",
   ],
   ...["visits_utc.visit_day", "joined_day"].map(
      (f): [string, string, Outcome] => [
         `an inlined join's day cut in no zone, read in Paris (${f})`,
         `run: inlined_utc_paris -> { group_by: id, x is ${f} }`,
         "live",
      ],
   ),
   [
      "another field of that source",
      "run: inlined_utc_paris -> { group_by: id, k is visits_utc.id }",
      "table",
   ],
   [
      "a reader in Paris of a joined day cut in no zone",
      "run: joined_utc_day_paris -> { timezone: 'Europe/Paris'; group_by: visit_day }",
      "live",
   ],
   [
      "the source's own day beside one",
      "run: inlined_dims -> { group_by: id, own_day }",
      "table",
   ],
   [
      "a dimension over an inlined join's day, cut in no zone",
      "run: inlined_utc_dims -> { group_by: id, joined_day }",
      "table",
   ],
   [
      "a dimension over an inlined join's day, on a zoned query source",
      "run: stage_dims -> { group_by: id, joined_day }",
      "live",
   ],
   [
      "the same, read in the source's zone",
      "run: stage_dims -> { timezone: 'America/Los_Angeles'; group_by: id, joined_day }",
      "live",
   ],
   [
      "a dimension over a pair table's joined day",
      "run: paired_dims -> { group_by: id, joined_day }",
      "live",
   ],
   [
      "a rollup at a joined day",
      "run: rolled_join -> { group_by: joined_day; aggregate: n }",
      "live",
   ],
   [
      "a pair table's joined day",
      "run: paired -> { group_by: id, visits.visit_day }",
      "live",
   ],
   [
      "a pair table's joined key",
      "run: paired -> { group_by: id, k is visits.id }",
      "table",
   ],
   [
      "an inlined join's other field",
      "run: inlined -> { group_by: k is visits.id }",
      "table",
   ],
   [
      "a reader's other field beside a joined day",
      "run: joined_day_table -> { aggregate: t is n.sum() }",
      "table",
   ],
   [
      "a day of its own, beside a join to a zoned source it does not read",
      "run: own_day -> { group_by: own_day, n }",
      "table",
   ],
   [
      "a materialized reader's own day",
      "run: day_table -> { group_by: visit_day, n }",
      "live",
   ],
   [
      "a materialized reader in the same zone, read in it",
      "run: day_table_paris -> { timezone: 'Europe/Paris'; group_by: visit_day, n }",
      "live",
   ],
];

describe("R4: a stored day read by another source's stage", () => {
   let fixture: R4Fixture;
   beforeAll(async () => {
      fixture = await buildScenario({
         files: { "m.malloy": model },
         seedSql,
         materialize: true,
      });
   });
   afterAll(async () => {
      await disposeScenarios();
   });

   /** The code the served copy declined `malloy` with, from its debug line. */
   async function declineCode(malloy: string): Promise<string | undefined> {
      const enabled = spyOn(logger, "isDebugEnabled").mockReturnValue(true);
      const debug = spyOn(logger, "debug");
      try {
         await fixture.runAsIs(malloy);
         return debug.mock.calls
            .filter(
               (c) => String(c[0]) === "served copy cannot answer this query",
            )
            .map((c) =>
               String(
                  ((c as unknown[])[1] as { code?: string } | undefined)?.code,
               ),
            )[0];
      } finally {
         debug.mockRestore();
         enabled.mockRestore();
      }
   }

   for (const [name, malloy, outcome] of CASES) {
      it(`${name}: equal to live, from ${outcome === "table" ? "the table" : "live"}`, async () => {
         const run = await fixture.run({ name, malloy });
         expect(rowDifference(run.live, run.served)).toBeUndefined();
         expect(strictRowDifference(run.live, run.served)).toBeUndefined();
         if (outcome === "table") {
            expect(run.servedVia).toBe("served_copy");
         } else {
            expect(run.servedVia).toBeUndefined();
            expect(await declineCode(malloy)).toBe("served_copy_time_zone");
         }
      });
   }

   it("a materialized reader's build stores live's days", async () => {
      const daysIn = async (source: string) => {
         const { rows } = await fixture.duckdb.runSQL(
            `SELECT visit_day::VARCHAR AS d FROM ${fixture.physicalTables[source]} ORDER BY 1`,
         );
         return rows.map((r) => r.d);
      };
      expect(await daysIn("day_table")).toEqual([
         "2025-07-31 22:00:00",
         "2025-12-30 23:00:00",
         "2025-12-31 23:00:00",
      ]);
      expect(await daysIn("day_table_la")).toEqual([
         "2025-07-31 07:00:00",
         "2025-12-30 08:00:00",
         "2025-12-31 08:00:00",
      ]);
   });
});
