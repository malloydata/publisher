<!-- What a coverage number does and does not measure. Read before quoting one. None of it is visible in the output the script prints. -->

# Coverage limits

**Read a coverage number from `check_coverage.py` as a rough signal over many
cases, never as a verdict on one, and never as a small movement between
versions.** The measurements behind each limit are below, with their method,
so they can be taken again when the harness changes.

## The authored label can be the stale side

Run on all 49 cases of the `evals/ecommerce` set in
`credibledata/malloy-samples` (19,258 chars of model, `--repeat 1`), the script
said 45% covered and the hand labels 43%, but the two disagreed on 17 cases:
8 one way and 9 the other, so the headlines landed close by cancelling.
Checked by hand against the model, the LABEL was wrong more often than the
verdict. Labels called measures missing that the model declares
(`avg_days_to_ship`, `margin_rate`, `percent_purchases_returned`), and one
prescribed a filter on a field whose doc says it is "not evidence of a sale".

So:

- Run `--compare-labels` whenever a set carries authored `coverage` labels. It
  prints each disagreement with its note. Settle each by reading the model,
  and expect to fix labels as often as verdicts.
- Agreement with the labels is not a score for the checker. The two answer
  different questions.
- Where the model holds nothing at all (`absent`), the verdict was right 4 of
  4 times.
- Do not add a prompt rule from a first reading of disagreements. Check each
  against the model first.

(Those measurements used the old verdict names: `ok` is now `MODELLED`,
`COVERAGE` is `MISSING`, `NO-DISAMBIG` is `AMBIGUOUS`, `CONVENTION` is
`RULE_UNWRITTEN`.)

## A model over 400,000 characters is read in parts

One prompt cannot hold it (`MAX_PROMPT`), so each question is judged on the
sources it could use, at most 100,000 characters at a time:

1. The sources `get_context` returns for the question, or when it returns none
   the ones its words name, with everything they join or are built on.
2. `MODELLED` or `UNDERSPECIFIED` from those stands.
3. Any gap is checked against every other part of the model first: could a
   source there close it? Sources named are read in full with the first ones,
   and that verdict is the case's. A gap leaves the case undecided when a part
   cannot be read, or when a source named or read first did not fit in that
   last read.

So search only chooses what is read first, and a gap never rests on what search
missed. Each such case's `read` says which sources were read, how they were
chosen, how many characters of the model, in how many calls, and whether the
whole model was read. The summary's `readInParts` counts them. One thing is not
seen: a second source that makes a `MODELLED` question ambiguous, when it was
not among those read first. The report says how many questions that is
(`restUnread`).

This is not the same as files the server did not give: with part of the model
unread, a gap is undecided whatever its size, and the run's coverage is not
measured.

## Between about 3,500 lines and that size it fails on Linux

The whole model goes into one prompt per case, passed in `argv`. Linux caps one
argument at 131,072 bytes (`MAX_ARG_STRLEN`); macOS does not, so a model that
works on a laptop fails in CI. Malloy runs about 37 chars per line and 2.70
chars per token, so the cap is about 3,500 lines. `MAX_PROMPT` does not catch
it. A model read in parts stays under it.

The failure looks like a rate limit: each case reports `no reply from the model
([Errno 7] Argument list too long)` after retries, and every case comes back
undecided. A run that decides nothing exits 1.

## It stops being stable at about 100 KB, everywhere

Growing only the model text around a fixed fixture, the verdict was right at
2.8 KB and 373 KB and wrong at 103 KB, reproduced at `--repeat 5`, drifting
toward `MODELLED`. Above about 100 KB the verdict stops depending on the
model's content. The threshold is approximate (the filler was repeated example
packages), and those rows predate today's `support_desk` fixture, which reads
`RULE_UNWRITTEN` 3 of 3.

## What it costs

| per case | as written | model cached |
|---|---|---|
| 19 KB model (the ecommerce set) | $0.08 | $0.05 |
| 100 KB model | $0.181 | $0.016 |
| 370 KB model, 10k lines | $0.55 | $0.08 |

| over 400,000 characters, no gap | about 37,000 tokens, one call | |
| over 400,000 characters, a gap | the whole model and up to 37,000 tokens more: 5 to 7 calls at 490,000 characters | |

The last two rows are estimates from character counts, not bills. The 49-case run cost about $5.72 and took about 11 minutes at `--parallel 8`.
The script prints neither. The "model cached" column is what moving the model
into a cached system block would cost; the script does not do that today.

## Do NOT narrow to one file to get under the cap

Do not point `--model` at one `.malloy` file. `model_text()` concatenates every `*.malloy` under the tree and does not
resolve `import`, so one file drops every imported source and produces false
`MISSING` verdicts that look like real ones.

## Open fixes for the script

- Pass the prompt on stdin (`claude -p` reads it there), which removes the
  `argv` cap; then bound `MAX_PROMPT` in bytes against the context window.
- Put the model in a cached block and the question in its own, with structured
  output. `--append-system-prompt` caches but is also `argv`, so the two cheap
  fixes conflict through `claude -p`.
