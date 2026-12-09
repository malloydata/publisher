-- hammer/42-collision-enforce-refuses-publish/coe/coe.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- (no planned source)

-- generated files

-- ==== <hammer>/coe/coe.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.coe_orders')

                         
source: alpha is orders -> {
  group_by: order_date
  aggregate: n is count()
}

                         
source: beta is orders -> {
  group_by: region
  aggregate: total is amount.sum()
}

-- ==== <hammer>/coe/coe.malloy.materialize.malloy
##! experimental.persistence
import { alpha__mat__base is alpha } from 'coe.malloy'
import { beta__mat__base is beta } from 'coe.malloy'

#@ persist name="coe_dup"
source: alpha__mat is alpha__mat__base -> {
  select:
    order_date,
    n
}

#@ persist name="coe_dup"
source: beta__mat is beta__mat__base -> {
  select:
    region,
    total
}
