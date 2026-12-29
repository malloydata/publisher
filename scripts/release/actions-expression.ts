// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * For specs over the workflow files: the value of an Actions expression,
 * `${{ ... }}`. Its `&&`, `||` and strings read as JavaScript's.
 */
export function evaluate(text: string, context: object) {
  const format = (s: string, ...a: string[]) =>
    s.replace(/\{(\d)\}/g, (_, n) => a[Number(n)]);
  const scope = { ...context, format, fromJSON: JSON.parse };
  const js = /^\$\{\{([\s\S]*)\}\}$/.exec(text.trim())![1];
  return new Function(...Object.keys(scope), `return (${js});`)(
    ...Object.values(scope),
  );
}
