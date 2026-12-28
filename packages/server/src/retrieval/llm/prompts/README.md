# retrieval/llm/prompts

## Purpose

The default instruction texts retrieval sends the chat model: the judge (pick and ordering calls), the index-time questions, and the source summary. A package can replace each one's instructions with a file of its own (`retrieval.prompts.judge`, `.questions`, `.sourceSummary` in `publisher.json`; see [docs/configuration.md, "Package settings"](../../../../../../docs/configuration.md#package-settings-retrieval-in-publisherjson)). The material the model is shown and the reply format are always added by code, so a replacement cannot change them.

It does not make calls or parse replies. The judge's prompts are rendered and checked in [`../../search/judge.ts`](../../search/judge.ts); questions and summaries are built in [`../../index/`](../../index/README.md). The doc-splitting instructions are not here: they are `DEFAULT_DOC_PARTS_INSTRUCTIONS` in [`../../index/doc_parts.ts`](../../index/doc_parts.ts).

## Interface

- [`judge.ts`](judge.ts): `DEFAULT_JUDGE_INSTRUCTIONS`, the rule blocks (`JUDGE_READINGS_RULES`, `JUDGE_VALUE_RULES`, `JUDGE_EXAMPLE_RULES`), `QUESTION_HEADER`, `JUDGE_REPLY_FORMAT`, `ORDER_INSTRUCTIONS`, `ORDER_REPLY_FORMAT`. Used by `../../search/judge.ts`.
- [`questions.ts`](questions.ts): `QUESTIONS_INSTRUCTIONS`. Used by `../../index/index_build.ts`.
- [`source_summary.ts`](source_summary.ts): `DEFAULT_SOURCE_SUMMARY_INSTRUCTIONS`, `renderSourceSummaryUserPrompt`, `sourceSummaryPromptHash`, `undocumentedOneLine`, `ONE_LINE_SUMMARY_MAX_CHARS`. Used by `../../index/source_summaries.ts`, and `sourceSummaryPromptHash` by `src/hash_pins.spec.ts`.

## Domain model

None: these are constant strings and small pure functions over them. They work on what the callers pass in: a source's doc and fields, a list of targets, a question.

## Architecture

Pure text, no I/O. The only dependency is `service/address/digest` (for the summary prompt hash). Stored index output is keyed by a hash that covers the prompt: questions through [`../llm_cache.ts`](../llm_cache.ts), summaries in [`../../index/source_summaries.ts`](../../index/source_summaries.ts). So editing the default questions or summary instructions makes each package that uses them regenerate those rows on its next build; a package with a prompt file of its own hashes that file instead. The fixed text around the summary instructions, its reply format included, is in every summary's hash, so editing that regenerates every summary. [`questions.spec.ts`](questions.spec.ts) pins the hash of `QUESTIONS_INSTRUCTIONS` for that reason; `src/hash_pins.spec.ts` pins the source summary prompt hash. The judge runs at request time and stores nothing; its behaviour is described in [docs/configuration.md, "The judge"](../../../../../../docs/configuration.md#the-judge).

## Where to start reading

1. [`judge.ts`](judge.ts): what the request-time judge is told.
2. [`source_summary.ts`](source_summary.ts): the summary prompt and its hash.
3. [`questions.ts`](questions.ts): the index-time questions prompt.
