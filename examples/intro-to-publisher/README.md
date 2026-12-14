<!--
Copyright (c) Credible Data Inc.
SPDX-License-Identifier: MIT
-->

# Intro to Publisher

A hands-on tour of Publisher on real data: Project FeederWatch's winter bird counts at backyard
feeders across the US and Canada. An agent models the data from scratch while you watch. Then it
builds a report and a data app on the model, answers your questions and shows you how it found
each answer, and you decide who sees what. After a break, an app walks you through a recording of
how we made a finished model's answers more often right and its queries faster. About an hour, on a laptop, with no account anywhere.

## Start

Clone this repository, start Claude Code in its root and type **"run the intro to Publisher"**.
Start it in the clone's folder: a session started anywhere else does not find the tour or the
agent's Malloy tools. The agent checks this first, and if you started elsewhere it stops and
gives you the two commands to start again. If Claude Code does not recognize the line, type **"Read
skills/intro-to-publisher/SKILL.md and follow it"**.

You need Node.js 24, Claude Code and the DuckDB command-line tool. The agent downloads the data,
creates your package, starts Publisher and opens it in your browser. You reconnect `/mcp` once.
[labs.md](labs.md) has every step.

## What is here

| | |
|---|---|
| [labs.md](labs.md) | The steps: setup, then what happens in each, which skills the agent uses, where to look |
| `board/` | The tour bar: a bar along the top of Publisher's pages that says which step you're on and what to do next, with a page that lists every step. Copied into your package's `public/` at setup |
| `work/` | Your workspace and package, created at setup and never committed |

The agent follows the guide in `skills/intro-to-publisher`. The finished model, which the agent
can load beside yours if you fall behind, is [`examples/feederwatch`](../feederwatch).
Its eval set is [`examples/feederwatch-evals/quality`](../feederwatch-evals/quality).

The data belongs to Project FeederWatch (Cornell Lab of Ornithology and Birds Canada) and its
participants. It is downloaded from Cornell's site, never committed; see
[`examples/feederwatch/README.md`](../feederwatch/README.md) for the credit and citation.
