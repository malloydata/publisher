-- hammer/83-a-refused-source-does-not-stop-its-siblings/rss/rss.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source by_date
-- sourceID: by_date@<hammer>/rss/rss.malloy
-- connection: orders_pg
-- sourceEntityId: 4b025b0a639cb54c099e854b559a49c247e8b076fb2d944b21b621f334f95e2d
-- compiler key: bf6e1986e8e2509ffad74b2fb84b9bffcec6dff7be00f2964010f3d4ed180fbb
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "total_amount"
  FROM public.rss_orders as base
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."total_amount" as "total_amount"
FROM __stage0 as base

-- ==== source scoped_rollup
-- sourceID: scoped_rollup@<hammer>/rss/rss.malloy
-- connection: orders_pg
-- sourceEntityId: f32f9ec7dc0d7d557d0a3d4984f7cd4e87f5d53d4bf7ca0aa71b6df414164aad
-- compiler key: ddb2db16098470e125e9da0a03311d04ca58c09006a8f8993f014993ab11ead7
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."order_date" as "order_date",
     COALESCE(SUM(base."amount"),0) as "t"
  FROM public.rss_orders as base
  WHERE true
  GROUP BY 1
  ORDER BY 1 desc NULLS LAST
)
SELECT 
   base."order_date" as "order_date",
   base."t" as "t"
FROM __stage0 as base

-- generated files

-- ==== <hammer>/rss/rss.malloy.materialize.malloy
##! experimental.persistence
import { by_date__mat__base is by_date } from 'rss.malloy'
import { scoped_rollup__mat__base is scoped_rollup } from 'rss.malloy'

#@ persist name="rss_by_date"
source: by_date__mat is by_date__mat__base -> {
  select:
    order_date,
    total_amount
}

#@ persist name="rss_scoped"
source: scoped_rollup__mat is scoped_rollup__mat__base -> {
  select:
    order_date,
    t
}
