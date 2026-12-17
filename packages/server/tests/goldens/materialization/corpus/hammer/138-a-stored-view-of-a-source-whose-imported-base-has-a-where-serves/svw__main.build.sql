-- hammer/138-a-stored-view-of-a-source-whose-imported-base-has-a-where-serves/svw/main.malloy: build plan
-- Addresses are computed with a fixed connection digest (golden-digest:<connection>),
-- so they move exactly when the SQL or the folded layout moves.

-- ==== source obs__by_key__view
-- sourceID: obs__by_key__view@<hammer>/svw/main.malloy.persist-view.malloy
-- connection: orders_pg
-- sourceEntityId: 0c12ed4f3a0e68ac92189d025c907082dd128e0cfd9659b3f2e76c9d8a684617
-- compiler key: 0c12ed4f3a0e68ac92189d025c907082dd128e0cfd9659b3f2e76c9d8a684617 (the sourceEntityId)
-- build SQL:
SELECT 
   base."k" as "key",
   COALESCE(SUM(base."n"),0) as "total"
FROM public.svw_obs as base
WHERE base."valid"=1
GROUP BY 1
ORDER BY 2 desc NULLS LAST

-- generated files

-- ==== <hammer>/svw/main.malloy.persist-view.malloy
##! experimental.persistence
import { obs__pv_base is obs } from "main.malloy"

#@ persist freshness.window="24h"
source: obs__by_key__view is obs__pv_base -> by_key
