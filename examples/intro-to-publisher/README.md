<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Intro to Publisher

A hands-on tour of Publisher on real data: Project FeederWatch's winter bird counts at backyard
feeders across the US and Canada. An agent builds a data app on the data in minutes, from scratch.
Then you see how it was built, ask it questions and decide who sees what.
Last, you see what a recorded evaluation and a recorded speed run found. About an hour, on a
laptop, with no account anywhere.

## Start

Clone this repository, start Claude Code in its root and say **"run the intro to Publisher"**.
You need Node.js 24, Claude Code and the DuckDB command-line tool. The agent downloads the data,
scaffolds your package, starts Publisher and opens the pages. You reconnect `/mcp` once.
[labs.md](labs.md) has every step.

## What is here

| | |
|---|---|
| [labs.md](labs.md) | The steps: setup, then what happens in each, which skills the agent uses, where to look |
| `board/` | The tour board, copied into your package's `public/` at setup |
| `work/` | Your workspace and package, created at setup and never committed |

The skill that conducts it is `skills/intro-to-publisher`. The finished reference model, which
the agent can load beside yours if you fall behind, is [`examples/feederwatch`](../feederwatch).
Its eval set is [`examples/feederwatch-evals/quality`](../feederwatch-evals/quality).

The data belongs to Project FeederWatch (Cornell Lab of Ornithology and Birds Canada) and its
participants. It is downloaded from Cornell's site, never committed; see
[`examples/feederwatch/README.md`](../feederwatch/README.md) for the credit and citation.
