# storefront-retrieval

24 `get_context` requests over the bundled `storefront` package, each labelled
with the fields it should return. It is the example set for checking search on
its own (`skills/eval-loop/reference/search-check.md`): change a search setting
or a field's `#(doc)`, run it again, and see which fields stop or start coming
back, with no answering agent and no judge.

There are 13 questions. Ten come from [`../storefront-tour`](../storefront-tour/README.md).
Each of those is sent twice: once with the question itself as every target's
search text (tag `questionText`), and once with one short phrase per field,
written from the field's `#(doc)` without using the field's name. One more
question needs a field reached through a join (the customer's state; only the
`customers` source counts, since a joined copy shows only customers that have
order lines). Two ask for things the model does not hold (shipping cost,
warehouse). Their targets are labelled `"absent": true`: the right answer is
that nothing comes back. They are in no score, and the run says how many of
them brought back fields.

The labels follow the fields that storefront-tour's questions need, and differ
in four cases, because a label must name a field the model defines:

- `customer-count-basis`: the tour's answer needs `order_items.status`, because a
  customer there means someone with a delivered order. The model does not
  define that rule, so retrieval cannot be asked to find it. These cases are
  tagged `modelGap` and require only the customer count.
- `signup-cohort-2025`: `customers.signup_date` reached through the join from
  `order_items` also counts, since revenue by signup year is a question about
  order lines.
- `top-margin-brand` and `orders-per-customer`: only the measure that answers
  the question is required (`margin_rate`, `orders_per_customer`). The component
  measures are acceptable.

Tags say how a case is hard, for a reader: `vocabGap` (the
question shares no word with the labelled field), `nearTwin` and
`equivalentSources` (the field also exists in a source that extends or repeats
the one it is in), `qualifierField` (the answer needs a flag or status field),
`undocumentedField` (the field has no `#(doc)`), `valueInQuestion` (the question
names a value that lives in a dimension), `modelGap` and `refusal`.

## Run it

Serve the bundled packages (`npm start` at the root of the clone, or `npx @malloy-publisher/server@latest`), with an
embedding key set: without one, every search is ranked by words alone. Then, from the root of the clone:

```bash
python3 skills/eval-loop/scripts/search_check.py run --cases examples/storefront-evals/storefront-retrieval/cases.jsonl \
  --mcp http://localhost:4040/mcp --environment examples --package storefront --out before.json
```

Run it again after a change, with `--out after.json`, and compare the two:

```bash
python3 skills/eval-loop/scripts/search_check.py compare before.json after.json
```
