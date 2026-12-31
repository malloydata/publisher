<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# A model that gives the same answer every time

People and agents ask the same question in different words. A good model makes every reasonable way of asking land on the same answer. Fourteen habits do most of it: the first eight make the answer the same, and the last six make the field easy to find by a search in plain words. Each example is on a small store model: `order_items` (one row per line sold, with `sale_price`, `status` and `created_at`) and `customers`.

**1. State the default among similar terms.** When two measures could both answer "sales", say which one "sales" means, on both, in a few words.

```malloy
source: order_items is duckdb.table('data/order_items.parquet') extend {
  measure:
    #(doc) Sales. What "sales", "revenue" and "spend" mean: lines not returned or cancelled
    net_sales is sale_price.sum() { where: status != 'Returned' and status != 'Cancelled' }
    #(doc) Every line, returns and cancellations included. Use only when gross is asked for
    gross_sales is sale_price.sum()
}
```

**2. Say which source answers which population.** A join is a left join: a count through it counts only the rows that joined. A source with a `where:` gives the same field another value. Say so where the field is.

```malloy
#(doc) Every customer who signed up, whether or not they ordered. Count customers here
source: customers is duckdb.table('data/customers.parquet') extend {
  primary_key: customer_id
  measure: customer_count is count()
}

source: order_items is duckdb.table('data/order_items.parquet') extend {
  join_one:
    #(doc) The customer on this line. Counted through here, customers means customers with an order
    customers with customer_id
}
```

**3. Hide what is always wrong to query.** A raw column that a dimension replaces, or a code nobody should filter on by hand, goes `internal:` (still readable inside the model) or `private:`.

```malloy
##! experimental.access_modifiers
source: order_items is duckdb.table('data/order_items.parquet') include {
  public: id, order_id, customer_id, product_id, sale_price, created_at
  internal: status
} extend {
  dimension:
    #(doc) The line was delivered
    is_delivered is status = 'Complete'
    #(doc) The customer sent the line back
    is_returned is status = 'Returned'
}
```

**4. Put a rule every query needs into the source.** A filter that every question needs belongs in a `where:` on the source people query, not in a description asking each query to remember it.

```malloy
#(doc) Order lines that count as sales: cancelled lines are left out
source: sales_lines is duckdb.table('data/order_items.parquet') extend {
  where: status != 'Cancelled'
  measure: line_count is count()
}
```

**5. Make the values people search for searchable.** When people name a value ("orders from Texas"), put `#(index)` on the dimension that holds it as they say it, not as a code, so search finds the field from the value. Over 5,000 values, a local index leaves some out: the malloy-document skill says what to do.

```malloy
source: customers is duckdb.table('data/customers.parquet') extend {
  dimension:
    #(index)
    #(doc) The customer's home state, spelled out (Texas, California)
    home_state is state
}
```

**6. Prefer reusable measures and dimensions to a view per question.** A view named for one question answers that question and no neighbour. A dimension answers every question about it.

```malloy
source: order_items is duckdb.table('data/order_items.parquet') extend {
  dimension:
    #(doc) Summer: 4 June to 12 September, any year (from the sales team's calendar)
    is_summer is month(created_at) * 100 + day(created_at) >= 604
      and month(created_at) * 100 + day(created_at) <= 912
  measure: total_sales is sale_price.sum()
}
// Not: view: summer_sales_2025 is { where: ...; aggregate: total_sales }
```

**7. Say when a term is not defined.** When nobody has defined a word people use, say so where they will search for it, and name the measures that are defined, so an answer states the reading it took.

```malloy
#(doc) One row per customer. "Best customer" has no definition here: rank by a measure (total_spend, order_count) and say which
source: customer_totals is duckdb.table('data/order_items.parquet') -> {
  group_by: customer_id
  aggregate:
    total_spend is sale_price.sum()
    order_count is count(order_id)
}
```

**8. Keep descriptions short and free of conflict.** One fact, once, on the field it is about. Two descriptions that disagree ("sales include returns" on one field, "sales never include returns" on another) let whichever is read first win. Before adding a description, search the package for older claims about the same term, and fix or remove them. A sibling points to the default instead of restating it.

```malloy
source: order_items is duckdb.table('data/order_items.parquet') extend {
  measure:
    #(doc) Sales: lines not returned or cancelled. The default for "sales"
    net_sales is sale_price.sum() { where: status != 'Returned' and status != 'Cancelled' }
    #(doc) Value of returned lines. Not sales: see net_sales
    returned_value is sale_price.sum() { where: status = 'Returned' }
}
```

**9. Give every aggregate people ask for by name its own measure.** People ask for "the largest sale" or "the average sale", and they look for a measure. A column that could be aggregated is not what they search for. Add the measure and keep the dimension.

```malloy
source: order_items is duckdb.table('data/order_items.parquet') extend {
  measure:
    #(doc) Largest sale: the highest price paid for one line
    largest_sale is max(sale_price)
    #(doc) Average sale: the mean price paid for a line
    average_sale is avg(sale_price)
}
```

**10. Give the whole thing people name its own dimension.** When "a U.S. state" takes two fields (the state code, and the country that says the code is American), people search for the first and never learn of the second. Declare one dimension that means the whole thing. When a second field must still be filtered, say so in the first sentence of the description of the field people search for.

```malloy
source: customers is duckdb.table('data/customers.parquet') extend {
  dimension:
    #(doc) U.S. state the customer lives in, two letters (TX). Empty for a customer outside the United States
    us_state is pick state when country = 'US' else null
    #(doc) State or province code, to be read with country: two countries can share a code
    state_province is state
}
```

**11. Give presence and absence a yes/no dimension.** "Lines with no known customer" is a join that found no match. Nobody searches for a join. Declare the answer as a dimension, so the question is a filter on one field.

```malloy
source: order_items is duckdb.table('data/order_items.parquet') extend {
  join_one: customers is duckdb.table('data/customers.parquet') on customer_id = customers.customer_id
  dimension:
    #(doc) The line's customer is on file. False when its customer id matches no customer
    has_customer is customers.customer_id is not null
}
```

**12. Say on the source which period and which things the data holds.** A question about "all time" or "every country" is answered from what is there. Say what is there, on the source, so an answer can say what it covers.

```malloy
#(doc) Order lines from 1 January 2023 on, for the United States and Canada. No line is older, and no other country is here
source: order_items is duckdb.table('data/order_items.parquet') extend {
  measure: line_count is count()
}
```

**13. Start a description with what the field is, in the words people search with.** Search reads the first sentence most. A sentence with "only", "must", "always" or "never" reads as a rule, and a search with no model behind it may leave a rule out. So say what the field is first, in a sentence with none of those words, and put the rule second.

```malloy
source: order_items is duckdb.table('data/order_items.parquet') extend {
  measure:
    #(doc) Number of orders, also called order count or orders placed. Cancelled orders are left out
    order_count is count(order_id) { where: status != 'Cancelled' }
    // Not: #(doc) Completed orders only
}
```

**14. When two sources hold a field of the same name, say on each which rows it counts.** A search for "customer count" finds both and cannot choose. Say on each what it counts (habit 2), or publish one: an `index.malloy` at the package root exports the sources people should query, and search returns only those.

```malloy
source: customers is duckdb.table('data/customers.parquet') extend {
  measure:
    #(doc) Customers who signed up, with or without an order
    customer_count is count()
}

source: order_items is duckdb.table('data/order_items.parquet') extend {
  measure:
    #(doc) Customers with at least one order line
    customer_count is count(customer_id)
}
```
