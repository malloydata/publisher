-- conformance: array queries under persist [database]: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source cart_rows
-- sourceID: cart_rows@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: e12bf1e1b807417625a7648c73111597f4d49379378e6807b8a8bb105f5ae6a4
-- compiler key: e12bf1e1b807417625a7648c73111597f4d49379378e6807b8a8bb105f5ae6a4 (the sourceEntityId)
-- build SQL:
SELECT 
   base."id" as "id",
   base."g" as "g",
   base."items" as "items"
FROM (
  SELECT * FROM (VALUES
    (1, 'a', [{'sku': 'x', 'price': 1.5}, {'sku': 'y', 'price': 2.0}]),
    (2, 'b', [{'sku': 'x', 'price': 4.0}]),
    (3, 'a', [])
  ) AS t(id, g, items)
) as base

-- ==== source cart_totals
-- sourceID: cart_totals@<pkg>/m.malloy
-- connection: duckdb
-- sourceEntityId: f734c3563b12fd25b86140398e9bcb346743a0084a7084114939be168e329271
-- compiler key: f734c3563b12fd25b86140398e9bcb346743a0084a7084114939be168e329271 (the sourceEntityId)
-- build SQL:
SELECT 
   base."id" as "id",
   base."g" as "g",
   COALESCE(LIST_SUM(LIST_TRANSFORM(base."items", lambda __items_element_0: __items_element_0."price")), 0) as "t"
FROM (
  SELECT * FROM (VALUES
    (1, 'a', [{'sku': 'x', 'price': 1.5}, {'sku': 'y', 'price': 2.0}]),
    (2, 'b', [{'sku': 'x', 'price': 4.0}]),
    (3, 'a', [])
  ) AS t(id, g, items)
) as base

-- generated files

-- ==== <pkg>/m.malloy
##! experimental { persistence array_queries }

source: carts is duckdb.sql("""
  SELECT * FROM (VALUES
    (1, 'a', [{'sku': 'x', 'price': 1.5}, {'sku': 'y', 'price': 2.0}]),
    (2, 'b', [{'sku': 'x', 'price': 4.0}]),
    (3, 'a', [])
  ) AS t(id, g, items)
""")

                             
source: cart_totals is carts -> {
  select: id, g, t is items -> { aggregate: s is price.sum() }
} extend {
  measure: total is t.sum()
}

                           
source: cart_rows is carts -> { select: id, g, items }

-- ==== <pkg>/m.malloy.materialize.malloy
##! experimental.persistence
import { cart_rows__mat__base is cart_rows } from 'm.malloy'
import { cart_totals__mat__base is cart_totals } from 'm.malloy'

#@ persist name="cart_rows"
source: cart_rows__mat is cart_rows__mat__base

#@ persist name="cart_totals"
source: cart_totals__mat is cart_totals__mat__base
