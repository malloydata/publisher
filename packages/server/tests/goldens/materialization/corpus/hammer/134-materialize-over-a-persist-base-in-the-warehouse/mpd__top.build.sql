-- hammer/134-materialize-over-a-persist-base-in-the-warehouse/mpd/top.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source all_orders
-- sourceID: all_orders@<hammer>/mpd/base.malloy
-- connection: orders_pg
-- sourceEntityId: f54185d748454c22b9ad8a147d1c6130777099d2689be0a9bfc3d4eba61b0ef9
-- compiler key: f54185d748454c22b9ad8a147d1c6130777099d2689be0a9bfc3d4eba61b0ef9 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM public.mpd_orders as base
)
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM __stage0 as base

-- ==== source east
-- sourceID: east@<hammer>/mpd/base.malloy
-- connection: orders_pg
-- reads: all_orders@<hammer>/mpd/base.malloy
-- sourceEntityId: 0d4dd7752e4602218d57c4a84f452c772b1464e8060fcbdc4d2eff9895614f3a
-- compiler key: 0d4dd7752e4602218d57c4a84f452c772b1464e8060fcbdc4d2eff9895614f3a (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM public.mpd_orders as base
)
, __stage1 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM __stage0 as base
)
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM __stage1 as base
WHERE base."region"='east'
-- build SQL with every other planned source built:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM built.all_orders as base
WHERE base."region"='east'

-- ==== source west
-- sourceID: west@<hammer>/mpd/top.malloy
-- connection: orders_pg
-- reads: all_orders@<hammer>/mpd/base.malloy
-- sourceEntityId: 967a9dfe297ccda48216a7620f92ad98ff3bf1dc2fb4bc1c8b2202b753b92348
-- compiler key: 967a9dfe297ccda48216a7620f92ad98ff3bf1dc2fb4bc1c8b2202b753b92348 (the sourceEntityId)
-- build SQL:
WITH __stage0 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM public.mpd_orders as base
)
, __stage1 AS (
  SELECT 
     base."amount" as "amount",
     base."order_date" as "order_date",
     base."order_id" as "order_id",
     base."region" as "region"
  FROM __stage0 as base
)
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM __stage1 as base
WHERE base."region"='west'
-- build SQL with every other planned source built:
SELECT 
   base."amount" as "amount",
   base."order_date" as "order_date",
   base."order_id" as "order_id",
   base."region" as "region"
FROM built.all_orders as base
WHERE base."region"='west'

-- generated files

-- ==== <hammer>/mpd/base.malloy
##! experimental.persistence

source: orders is orders_pg.table('public.mpd_orders')

                         
source: all_orders is orders -> { select: * }

#(materialize) name="mpd_east"
source: east is all_orders extend { where: region = 'east' }

-- ==== <hammer>/mpd/base.malloy.0.materialize-build.malloy
##! experimental.persistence

import { all_orders__mat } from 'base.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.mpd_orders')

                         
source: all_orders is all_orders__mat

#(materialize) name="mpd_east"
source: east is all_orders extend { where: region = 'east' }

-- ==== <hammer>/mpd/base.malloy.0.materialize-level.malloy
##! experimental.persistence
import { all_orders__mat__base is all_orders } from 'base.malloy'

#@ persist name="mpd_all"
source: all_orders__mat is all_orders__mat__base -> {
  select:
    amount,
    order_date,
    order_id,
    region
}

-- ==== <hammer>/mpd/base.malloy.1.materialize-level.malloy
##! experimental.persistence
import { east__mat__base is east } from 'base.malloy.0.materialize-build.malloy'

#@ persist name="mpd_east"
source: east__mat is east__mat__base -> {
  select:
    amount,
    order_date,
    order_id,
    region
}

-- ==== <hammer>/mpd/base.malloy.materialize.malloy
##! experimental.persistence
import { all_orders__mat } from 'base.malloy.0.materialize-level.malloy'
import { east__mat } from 'base.malloy.1.materialize-level.malloy'

-- ==== <hammer>/mpd/base.malloy.top.malloy.0.materialize-chain.malloy
##! experimental.persistence

import { all_orders__mat } from './base.malloy.0.materialize-level.malloy'
source: orders is orders_pg.table('public.mpd_orders')

#@ persist name="mpd_all"
source: all_orders is all_orders__mat

#(materialize) name="mpd_east"
source: east is all_orders extend { where: region = 'east' }

-- ==== <hammer>/mpd/top.malloy.0.materialize-build.malloy
import './base.malloy.top.malloy.0.materialize-chain.malloy'

#(materialize) name="mpd_west"
source: west is all_orders extend { where: region = 'west' }

-- ==== <hammer>/mpd/top.malloy.materialize.malloy
##! experimental.persistence
import { all_orders__mat } from 'base.malloy.0.materialize-level.malloy'
import { west__mat__base is west } from 'top.malloy.0.materialize-build.malloy'

#@ persist name="mpd_west"
source: west__mat is west__mat__base -> {
  select:
    amount,
    order_date,
    order_id,
    region
}
