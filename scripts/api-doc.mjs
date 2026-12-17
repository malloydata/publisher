#!/usr/bin/env bun
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Build api-doc.yaml and api-doc.v1.yaml from their parts in api-doc/.
//
// Each spec is kept as many small files so that two pull requests editing
// different endpoints or schemas touch different files and do not conflict:
//
//   api-doc/v0/header.yaml                 openapi, info, servers, tags
//   api-doc/v0/paths/<tag>.yaml            every path whose operations carry <tag>
//   api-doc/v0/components/<kind>/<Name>.yaml   one schema, response, parameter, ...
//
// A part is written without the indent it has in the built file: a path part
// starts its keys at column 0 (`/status:`), and so does a component part
// (`Package:`). The build indents them back.
//
// The built files are not committed. `bun install` builds them, and so does
// every script that reads them (generate-api-types, the server's tests).
//
//   bun scripts/api-doc.mjs                  build both specs
//   bun scripts/api-doc.mjs --check          check the parts, and that the built
//                                            files on disk match them
//   bun scripts/api-doc.mjs split v0 <file>  replace api-doc/v0/ with the parts of
//                                            a whole spec file (to move an edit
//                                            made to the old single file)

import {
  existsSync,
  mkdirSync,
  readFileSync,
  readdirSync,
  rmSync,
  writeFileSync,
} from "node:fs";
import { dirname, join, resolve } from "node:path";
import { fileURLToPath } from "node:url";

const ROOT = resolve(dirname(fileURLToPath(import.meta.url)), "..");

/** Each spec: where its parts live, and the file they build. */
export const SPECS = {
  v0: { parts: "api-doc/v0", out: "api-doc.yaml" },
  v1: { parts: "api-doc/v1", out: "api-doc.v1.yaml" },
};

const BANNER = (parts) =>
  `# Built from ${parts}/ in github.com/malloydata/publisher by scripts/api-doc.mjs. Edit the parts, not this file.\n`;

const PATH_KEY = /^\/\S*:\s*$/;
const COMPONENT_KEY = /^[A-Za-z0-9_.-]+:\s*$/;

const read = (file) => readFileSync(file, "utf8").replace(/\r\n/g, "\n");
const sorted = (dir) =>
  readdirSync(dir)
    .filter((name) => name.endsWith(".yaml"))
    .sort();
const indent = (text, n) =>
  text
    .split("\n")
    .map((line) => (line === "" ? "" : " ".repeat(n) + line))
    .join("\n");
/** A part's text without trailing blank lines or a final newline. */
const body = (text) => text.replace(/\s+$/, "");

/** The whole spec, built from its parts. Deterministic: parts are read in name order. */
export function build(version) {
  const dir = join(ROOT, SPECS[version].parts);
  const out = [BANNER(SPECS[version].parts) + body(read(join(dir, "header.yaml")))];

  const paths = join(dir, "paths");
  out.push(
    "paths:\n" +
      sorted(paths)
        .map((file) => indent(body(read(join(paths, file))), 2))
        .join("\n\n"),
  );

  const components = join(dir, "components");
  const kinds = readdirSync(components, { withFileTypes: true })
    .filter((entry) => entry.isDirectory())
    .map((entry) => entry.name)
    .sort();
  out.push(
    "components:\n" +
      kinds
        .map(
          (kind) =>
            `  ${kind}:\n` +
            sorted(join(components, kind))
              .map((file) =>
                indent(body(read(join(components, kind, file))), 4),
              )
              .join("\n\n"),
        )
        .join("\n\n"),
  );
  return out.join("\n\n") + "\n";
}

/**
 * Cut `lines` into entries that start at a key indented by `n` spaces. Blank
 * lines and comments just above a key go with that key; anything before the
 * first key goes with the first. Each entry comes back de-indented.
 */
function entries(lines, n, keyPattern, where) {
  const pad = " ".repeat(n);
  const isKey = (line) =>
    line.startsWith(pad) && line[n] !== " " && line[n] !== "#" && line.length > n;
  const isLead = (line) =>
    line.trim() === "" ||
    (line.trimStart().startsWith("#") && line.length - line.trimStart().length <= n);

  const starts = [];
  lines.forEach((line, i) => {
    if (!isKey(line)) return;
    if (!keyPattern.test(line.slice(n)))
      throw new Error(`${where}: unexpected key at indent ${n}: ${line}`);
    let start = i;
    while (start > 0 && isLead(lines[start - 1])) start--;
    starts.push({ key: line.slice(n).replace(/:\s*$/, ""), start });
  });
  if (starts.length === 0) return [];
  starts[0].start = 0;

  return starts.map(({ key, start }, i) => {
    const chunk = lines.slice(start, starts[i + 1]?.start ?? lines.length);
    const text = chunk
      .map((line) => {
        if (line.trim() === "") return "";
        if (!line.startsWith(pad))
          throw new Error(`${where}: line under ${key} is indented less than ${n}: ${line}`);
        return line.slice(n);
      })
      .join("\n")
      .replace(/^\n+/, "");
    return { key, text: body(text) + "\n" };
  });
}

/** The first tag of the first operation in a path entry. */
function tagOf(entry) {
  const tags = [...entry.text.matchAll(/^ {4}tags:\n {6}- (\S+)/gm)].map(
    (m) => m[1],
  );
  if (tags.length === 0) throw new Error(`path ${entry.key} has no tags`);
  if (new Set(tags).size > 1)
    throw new Error(`path ${entry.key} has operations in several tags: ${tags}`);
  return tags[0];
}

/** Replace the parts of `version` with the parts of one whole spec file. */
export function split(version, file) {
  const lines = read(file).split("\n");
  const top = (name) => lines.findIndex((line) => line === `${name}:`);
  const pathsAt = top("paths");
  const componentsAt = top("components");
  if (pathsAt < 0 || componentsAt < pathsAt)
    throw new Error(`${file}: expected a top-level paths: and then components:`);
  if (lines.slice(componentsAt + 1).some((line) => /^[^\s#]/.test(line)))
    throw new Error(`${file}: expected components: to be the last top-level key`);

  const dir = join(ROOT, SPECS[version].parts);
  rmSync(dir, { recursive: true, force: true });
  const write = (rel, text) => {
    mkdirSync(dirname(join(dir, rel)), { recursive: true });
    writeFileSync(join(dir, rel), text);
  };

  // Drop a banner a previous build wrote, so a split of a built file round-trips.
  const head = lines.slice(0, pathsAt);
  if (head[0]?.startsWith("# Built from ")) head.shift();
  write("header.yaml", body(head.join("\n")) + "\n");

  const byTag = new Map();
  for (const entry of entries(lines.slice(pathsAt + 1, componentsAt), 2, PATH_KEY, "paths")) {
    const tag = tagOf(entry);
    byTag.set(tag, [...(byTag.get(tag) ?? []), entry.text]);
  }
  for (const [tag, texts] of byTag) write(`paths/${tag}.yaml`, texts.join("\n"));

  const kinds = entries(lines.slice(componentsAt + 1), 2, /^[a-zA-Z]+:\s*$/, "components");
  for (const kind of kinds) {
    const kindLines = kind.text.split("\n");
    const keyAt = kindLines.findIndex((line) => line === `${kind.key}:`);
    if (kindLines.slice(0, keyAt).some((line) => line.trim() !== ""))
      throw new Error(`${file}: a comment above components.${kind.key} would be lost`);
    const inner = kindLines.slice(keyAt + 1);
    for (const entry of entries(inner, 2, COMPONENT_KEY, `components.${kind.key}`))
      write(`components/${kind.key}/${entry.key}.yaml`, entry.text);
  }
}

/** Problems with the parts of `version`, and with the built file on disk. */
export async function check(version) {
  const { parse } = await import("yaml");
  const problems = [];
  const { parts, out } = SPECS[version];
  const dir = join(ROOT, parts);
  const load = (rel) => {
    try {
      return parse(read(join(dir, rel)));
    } catch (error) {
      problems.push(`${parts}/${rel}: not valid YAML: ${error.message}`);
      return undefined;
    }
  };

  const header = load("header.yaml");
  for (const key of ["paths", "components"])
    if (header && key in header)
      problems.push(`${parts}/header.yaml: ${key} belongs in ${parts}/${key}/`);

  const seen = new Map();
  for (const file of sorted(join(dir, "paths"))) {
    const tag = file.replace(/\.yaml$/, "");
    const doc = load(`paths/${file}`) ?? {};
    for (const [path, item] of Object.entries(doc)) {
      if (!path.startsWith("/"))
        problems.push(`${parts}/paths/${file}: ${path} is not a path`);
      if (seen.has(path))
        problems.push(`${parts}/paths/${file}: ${path} is also in ${seen.get(path)}`);
      seen.set(path, file);
      for (const [method, op] of Object.entries(item ?? {}))
        if (op?.tags && op.tags[0] !== tag)
          problems.push(
            `${parts}/paths/${file}: ${method.toUpperCase()} ${path} is tagged ${op.tags[0]}; move it to paths/${op.tags[0]}.yaml`,
          );
    }
  }

  const components = join(dir, "components");
  for (const kind of readdirSync(components)) {
    for (const file of sorted(join(components, kind))) {
      const name = file.replace(/\.yaml$/, "");
      const doc = load(`components/${kind}/${file}`);
      const keys = Object.keys(doc ?? {});
      if (keys.length !== 1 || keys[0] !== name)
        problems.push(
          `${parts}/components/${kind}/${file}: must hold one key, ${name}; it holds ${keys.join(", ") || "nothing"}`,
        );
    }
  }

  const text = build(version);
  let doc;
  try {
    doc = parse(text);
  } catch (error) {
    problems.push(`${out} as built: not valid YAML: ${error.message}`);
  }
  if (doc) {
    for (const ref of new Set(text.match(/(?<=\$ref: ["']?)#\/[^"'\s]+/g) ?? [])) {
      const target = ref
        .slice(2)
        .split("/")
        .reduce((node, key) => node?.[key.replace(/~1/g, "/").replace(/~0/g, "~")], doc);
      if (target === undefined) problems.push(`${out} as built: $ref ${ref} names nothing`);
    }
  }

  const built = join(ROOT, out);
  if (!existsSync(built)) problems.push(`${out} is not built: run bun scripts/api-doc.mjs`);
  else if (read(built) !== text)
    problems.push(`${out} is stale: run bun scripts/api-doc.mjs`);
  return problems;
}

if (import.meta.main ?? process.argv[1] === fileURLToPath(import.meta.url)) {
  const [command, ...args] = process.argv.slice(2);
  if (command === "split") {
    const [version, file] = args;
    if (!SPECS[version] || !file) {
      console.error("usage: bun scripts/api-doc.mjs split <v0|v1> <file>");
      process.exit(2);
    }
    split(version, resolve(file));
    console.log(`wrote ${SPECS[version].parts}/ from ${file}`);
  } else if (command === "--check") {
    const problems = [];
    for (const version of Object.keys(SPECS)) problems.push(...(await check(version)));
    for (const problem of problems) console.error(problem);
    if (problems.length > 0) process.exit(1);
    console.log("api-doc parts are valid and the built files match them");
  } else if (command === undefined) {
    for (const [version, { out }] of Object.entries(SPECS))
      writeFileSync(join(ROOT, out), build(version));
  } else {
    console.error(`unknown argument: ${command}`);
    process.exit(2);
  }
}
