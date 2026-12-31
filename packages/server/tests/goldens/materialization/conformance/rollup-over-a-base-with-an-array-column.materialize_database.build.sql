-- conformance: rollup over a base with an array column [materialize_database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source listed__rollup__g__572f91d6
-- sourceID: listed__rollup__g__572f91d6@<pkg>/m.malloy.preaggregate.malloy
-- connection: duckdb
-- sourceEntityId: 1d052426ed184bc8a61168a601f23fd22ed3cc5dc1372c3ea8d98aababbf8f88
-- compiler key: b906e0e0262575336fd7818bd022af2ec363e5c343e122a47563845a657351bd
-- build SQL:
SELECT 
   base."g" as "g",
   COALESCE(SUM(base."amount"),0) as "total__partial"
FROM (
  SELECT * FROM (VALUES ('a', 1.5, [1, 2]), ('a', 2.0, [3]), ('b', 4.0, []))
    AS t(g, amount, lst)
) as base
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- generated files

-- ==== <pkg>/m.malloy.preaggregate.malloy
##! experimental.persistence
import { listed__rollup_base is listed } from "m.malloy"

#@ persist
source: listed__rollup__g__572f91d6 is listed__rollup_base -> {
  group_by:
    g
  aggregate:
    total__partial is amount.sum()
}
