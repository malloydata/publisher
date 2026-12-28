-- conformance: rollup: a distinct count of NOCASE text [materialize_database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source edges_nocase__rollup__region_who__7bc386f2
-- sourceID: edges_nocase__rollup__region_who__7bc386f2@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: 537dec20017665c75e4d15c8ce6d1766e238bdf5dbad2078879f5108cc128c34
-- compiler key: 2a56a3a39bfd8a19978e16541191b162892492e108cdae77df77adafb320844a
-- build SQL:
SELECT 
   base."region" as "region",
   base."who" as "who",
   count(distinct base."who") as "whos__partial"
FROM (
  SELECT CAST(id AS BIGINT) AS id, region, who COLLATE NOCASE AS who
  FROM (VALUES (1, 'north', 'Bob'), (2, 'south', 'bob'), (3, 'north', 'BOB'),
               (4, 'south', 'al'), (5, 'east', NULL)) t(id, region, who)
) as base
GROUP BY 1,2
ORDER BY 3 desc NULLS LAST

-- generated files

-- ==== <pkg>/m.malloy.preaggregate.malloy
##! experimental.persistence
import { edges_nocase__rollup_base is edges_nocase } from "m.malloy"

#@ persist
source: edges_nocase__rollup__region_who__7bc386f2 is edges_nocase__rollup_base -> {
  group_by:
    region
    who
  aggregate:
    whos__partial is count(who)
}
