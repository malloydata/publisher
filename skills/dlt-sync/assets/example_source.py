"""A credential-free dlt source to copy: a merge stream and a keyed replace stream.

    uv run scripts/dlt_sync.py check assets/example_source.py:shop

`order_count` and `product_count` stand in for how much data the upstream holds. Like any argument of a
dlt source they come from dlt's config: `.dlt/config.toml` next to this file, or an environment variable
such as SOURCES__SHOP__ORDER_COUNT=13.
"""
from datetime import datetime, timedelta, timezone

import dlt

BASE = datetime(2025, 1, 1, tzinfo=timezone.utc)


@dlt.source(name="shop")
def shop(order_count: int = 10, product_count: int = 5):
    # A merge stream: rows are upserted by key, and the incremental cursor is the window dlt-sync sets on every
    # run, [start_value, end_value). A real source passes the window to its API; this one filters what it generates.
    @dlt.resource(name="orders", write_disposition="merge", primary_key="id")
    def orders(updated_at=dlt.sources.incremental("updated_at", initial_value=BASE)):
        for i in range(order_count):
            changed = BASE + timedelta(hours=i)
            if changed < updated_at.start_value or (updated_at.end_value is not None and changed >= updated_at.end_value):
                continue
            yield {
                "id": i + 1,
                "customer": f"customer_{i % 4}",
                "status": "shipped" if i % 3 else "pending",
                "total": 10.5 + i,
                "lines": [{"sku": f"sku_{i % 5}", "qty": 1 + i % 3}],  # a nested column lands as JSON
                "updated_at": changed,
            }

    # A replace stream: the table becomes exactly what the source returns, so it reads everything every run.
    @dlt.resource(name="products", write_disposition="replace", primary_key="sku")
    def products():
        for i in range(product_count):
            yield {"sku": f"sku_{i}", "name": f"Product {i}", "price": 5.0 + i}

    return orders, products
