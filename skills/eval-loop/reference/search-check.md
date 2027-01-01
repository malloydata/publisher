<!-- Checking search on its own: hand-written searches with the fields each must bring back, scored with no answering agent and no judge. Read it before changing a search setting, a server, or many descriptions at once. -->

# Checking search on its own

`scripts/search_check.py` sends each search of a file to `get_context` once and scores what the first response brought back.
It takes seconds and no agent. It says whether search found the fields, never whether an answer would be right.

```bash
python3 search_check.py run --cases SET/cases.jsonl --mcp http://localhost:4040/mcp --environment ENV --package PACKAGE --out before.json
python3 search_check.py run --cases SET/cases.jsonl --mcp http://localhost:4040/mcp --environment ENV --package PACKAGE --out after.json
python3 search_check.py compare before.json after.json
```

## A case

One JSON object on each line:

```json
{"qid": "margin-by-region", "question": "Which region has the best margin?",
 "searchTargets": [
   {"target_type": "measure", "search_text": "margin rate",
    "expectedEntities": {"required": ["measure:orders:margin_rate"], "acceptable": ["measure:orders:margin"]}},
   {"target_type": "dimension", "search_text": "sales region",
    "expectedEntities": {"requiredAnyOf": [["dimension:orders:buyer.region", "dimension:customers:region"]]}}]}
```

- A field is `kind:source:field`, as the response names it. `required` lists fields that must come back. Each group in
  `requiredAnyOf` is satisfied by any one of its fields. `acceptable` lists fields that are useful and not needed.
- `expectedEntities` on a target says which search the field belongs to. On the case, it says only that the field must come back.
- A question about something the model does not hold: `"expectedEntities": {"absent": true}` on each target.
- `givens`, when the package needs them, go with the search.

## The scores

Every score is a sum over all searches: what counted, over all that could.

| score | what is counted |
|---|---|
| `field_recall` | needed dimensions and measures that came back. A group counts once. A field that belongs to a target counts only when it came back for that target. |
| `first_complete` | searches whose first source card holds every needed field, views too |
| `source_top3` | searches where one of the first three cards is a source that can answer |
| `precision` | useful fields, of all fields that came back |

`first_complete` and `source_top3` leave out a search when no one source holds all its needed fields.

- **Failed.** The server refused or did not answer. The search found nothing, and all it had to find still counts. Over one failed search in
  twenty, there is no score: each failure takes about its own share off, and 5% is as much as the change a run is meant to show.
- **Degraded.** The server answered, and said that a part of the search was not done, such as the final ranking. It is scored
  as it is, and counted apart. Compare two runs only when both had about as many. A server with no ranking model set up is not degraded.
- **Nothing to find.** Searches for what the model does not hold are in no score. The run says how many brought back fields.

`compare` refuses two runs that did not send the same searches. It lists each search that gained or lost a needed field. The
package may have another name in the second run, so two versions can be served side by side.

## Two things to know

**A field reached through a join is written as an alternative.** The evaluation loop reads the model, so it counts `customers.region` for
`orders.buyer.region` by itself when the card of `orders` lists the join `buyer`. This command does not read the model: it counts the
exact names of the case. Write both names in one `requiredAnyOf` group, as above, and the two agree, but for one thing: this command
does not check that the card lists the join. Do the same for a source that extends another
and holds the same field.

**Two targets with one search text cannot be told apart** in a response. A field that came back for that text counts for both.
