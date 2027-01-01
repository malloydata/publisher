// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// How a text someone else wrote is shown in a Markdown page an approver reads
// (a ledger's SUMMARY.md, the landing report), so that the text cannot hide or
// rewrite what is around it.

/**
 * `text` as the lines of a fenced code block, each behind `indent`. The fence
 * is longer than any run of backticks in the text, so the text cannot close
 * it, and nothing inside it is read as Markdown or as an HTML comment.
 */
export function fenced(text, indent = "") {
  const longest = Math.max(
    0,
    ...(String(text).match(/`+/g) ?? []).map((run) => run.length),
  );
  const fence = "`".repeat(Math.max(3, longest + 1));
  return [fence, ...String(text).split(/\r\n|\r|\n/), fence].map(
    (line) => `${indent}${line}`,
  );
}
