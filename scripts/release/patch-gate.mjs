#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// The patch gate: compare a candidate patch with the previous release on every
// surface docs/consumer-contract.md lists, and fail when one changes.
//
//   node scripts/release/patch-gate.mjs <prevTag> [<head>] [--allow <file>]... [--json] [--all]
//
// <head> defaults to HEAD. Each surface is reduced to a set of named items
// (an API operation, a reason value, a setting's default, a message text) and
// the two sets are compared. A removed or changed item always fails. An added
// item fails unless an --allow file names it: a maintainer-approved named
// exception is additive, so only additions can be allowed, and a message text
// reworded exactly as a ledger's exception lists it. A new optional
// property inside an API item or tool, or a new key of a golden response, is
// an addition too, named `<id>#<path>`. Prose (a setting's description, the Meaning column of
// docs/configuration.md) and a new message text are notices and never fail; a
// new counted log line fails.
//
// Exit status: 0 the gate passes, 1 it fails, 2 the command could not run.

import { execFileSync } from "node:child_process";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import { createRequire } from "node:module";
import path from "node:path";
import { fileURLToPath } from "node:url";

const SRC = "packages/server/src/";

/** The files each surface reads, relative to the repository root. */
export const PATHS = {
  api: "api-doc.yaml",
  apiV1: "api-doc.v1.yaml",
  golden: `${SRC}testdata/errors_mapping.golden.json`,
  tools: `${SRC}mcp/testdata/tools_list.golden.json`,
  registry: `${SRC}settings/registry/`,
  migrations: `${SRC}storage/migrations/`,
  deprecations: `${SRC}deprecations/registry.ts`,
  configDoc: "docs/configuration.md",
};

/** The surfaces, in report order. */
export const SURFACES = [
  ["api", "REST API spec (api-doc.yaml)"],
  ["api-v1", "Planned /api/v1 spec (api-doc.v1.yaml)"],
  ["errors-golden", "Error responses (errors_mapping.golden.json)"],
  ["mcp-tools", "MCP tools (tools_list.golden.json)"],
  ["settings", "Settings registry (keys, types, defaults)"],
  ["configuration-doc", "Settings reference (docs/configuration.md)"],
  ["migrations", "Store migrations"],
  ["deprecations", "Deprecations (src/deprecations/registry.ts)"],
  [
    "reasons",
    "Reason values (*Reason unions, *_REASONS lists, reason literals)",
  ],
  ["codes", "Codes (load-* codes, *_CODES, code literals, ERROR_TABLE rows)"],
  ["messages", "Message texts (log lines, refusal and warning templates)"],
];

/** Files whose prose literals are message templates a consumer may match. */
export const MESSAGE_FILES = [
  `${SRC}errors.ts`,
  `${SRC}mcp/error_messages.ts`,
  `${SRC}mcp/malloy_error_text.ts`,
  // Files that left service/ in the server's reorganisation (0.28.2), still
  // read, so a text they carried is seen to move, not to vanish.
  `${SRC}duckdb_fatal.ts`,
  `${SRC}http_retry.ts`,
  `${SRC}test_helpers/entities_support.ts`,
  // Moved from service/connections/connection.ts in 0.28.5 (no production
  // caller), so its log line is seen to move, not to vanish.
  `${SRC}test_helpers/environment_connections.ts`,
];
export const MESSAGE_DIRS = [`${SRC}service/`, `${SRC}usecases/`];

/** The log lines a rollout check counts (docs/consumer-contract.md). */
export const LOG_LINES = ["Model compilation failed", "Error loading package"];

/** Setting properties that are prose: a change is a notice, not a failure. */
const SETTING_PROSE = new Set(["description", "notes"]);

/** docs/configuration.md columns that are prose. */
const DOC_PROSE_COLUMNS = new Set(["meaning", "description", "notes"]);

const HTTP_METHODS = new Set([
  "get",
  "put",
  "post",
  "delete",
  "patch",
  "head",
  "options",
  "trace",
]);

const here = path.dirname(fileURLToPath(import.meta.url));
const requireFromServer = createRequire(
  path.join(here, "..", "..", "packages", "server", "package.json"),
);
let tsModule;
let yamlModule;
function ts() {
  tsModule ??= requireFromServer("typescript");
  return tsModule;
}
function yaml() {
  yamlModule ??= requireFromServer("yaml");
  return yamlModule;
}

// ---------------------------------------------------------------------------
// Reading a tree from git

function git(args, cwd, input) {
  return execFileSync("git", args, {
    cwd,
    input,
    maxBuffer: 1024 * 1024 * 1024,
    stdio: [input === undefined ? "ignore" : "pipe", "pipe", "pipe"],
  });
}

/** Whether a path is one the gate reads. */
export function isGatedPath(file) {
  if (
    file === PATHS.api ||
    file === PATHS.apiV1 ||
    file === PATHS.golden ||
    file === PATHS.tools ||
    file === PATHS.configDoc
  ) {
    return true;
  }
  if (file.startsWith(PATHS.migrations)) return true;
  return isSourceFile(file);
}

/** A non-test TypeScript file of the server, which the source surfaces read. */
export function isSourceFile(file) {
  return (
    file.startsWith(SRC) &&
    file.endsWith(".ts") &&
    !file.endsWith(".d.ts") &&
    !/\.(spec|test)\.ts$/.test(file) &&
    !file.includes("/testdata/") &&
    !file.includes("/__tests__/")
  );
}

/** The commit a revision names, or a thrown error that says which one. */
export function resolveCommit(rev, cwd) {
  try {
    return git(["rev-parse", "--verify", "--quiet", `${rev}^{commit}`], cwd)
      .toString()
      .trim();
  } catch {
    throw new Error(`"${rev}" does not name a commit here.`);
  }
}

/** Every gated file at a commit, as a Map of path to text. */
export function readTree(commit, cwd) {
  // --full-tree: paths from the repository root wherever the command runs.
  const listed = git(["ls-tree", "-r", "-z", "--full-tree", commit], cwd)
    .toString()
    .split("\0")
    .filter(Boolean)
    .map((line) => {
      const tab = line.indexOf("\t");
      const [, type, sha] = line.slice(0, tab).split(" ");
      return { type, sha, file: line.slice(tab + 1) };
    })
    .filter(({ type, file }) => type === "blob" && isGatedPath(file));
  const files = new Map();
  if (listed.length === 0) return files;
  const out = git(
    ["cat-file", "--batch"],
    cwd,
    listed.map(({ sha }) => sha).join("\n") + "\n",
  );
  let at = 0;
  for (const { file } of listed) {
    const eol = out.indexOf(10, at);
    const size = Number(out.subarray(at, eol).toString().split(" ")[2]);
    files.set(file, out.subarray(eol + 1, eol + 1 + size).toString("utf8"));
    at = eol + 1 + size + 1;
  }
  return files;
}

// ---------------------------------------------------------------------------
// Helpers

/** JSON with sorted object keys, so equal values compare equal. */
export function stable(value) {
  if (Array.isArray(value)) return `[${value.map(stable).join(",")}]`;
  if (value && typeof value === "object") {
    return `{${Object.keys(value)
      .sort()
      .map((k) => `${JSON.stringify(k)}:${stable(value[k])}`)
      .join(",")}}`;
  }
  return JSON.stringify(value) ?? "null";
}

/** The leaf paths at which two JSON values differ (at most `limit`). */
export function differingPaths(a, b, prefix = "", out = [], limit = 8) {
  if (out.length >= limit) return out;
  const objA = a && typeof a === "object";
  const objB = b && typeof b === "object";
  if (objA && objB && Array.isArray(a) === Array.isArray(b)) {
    const keys = new Set([...Object.keys(a), ...Object.keys(b)]);
    for (const key of keys) {
      const sub = prefix ? `${prefix}.${key}` : key;
      if (!(key in a))
        out.push(
          Array.isArray(b) ? `${sub} (added element)` : `${sub} (added)`,
        );
      else if (!(key in b)) out.push(`${sub} (removed)`);
      else if (stable(a[key]) !== stable(b[key]))
        differingPaths(a[key], b[key], sub, out, limit);
      if (out.length >= limit) break;
    }
    return out;
  }
  out.push(prefix || "(value)");
  return out;
}

function hash(text) {
  return createHash("sha256").update(text).digest("hex").slice(0, 12);
}

function collapse(text) {
  return text
    .replace(/\s+/g, " ")
    .replace(/,\s*([\]})])/g, "$1")
    .trim();
}

/** A surface snapshot: items (gated) and prose (notices only). */
function emptySurface() {
  return { items: new Map(), prose: new Map(), notes: [] };
}

// ---------------------------------------------------------------------------
// Surface extractors. Each takes the tree's files and returns a snapshot whose
// `items` map an item's id to a comparable value.

/** An OpenAPI document: one item per operation, component and top-level key. */
export function apiSurface(text) {
  const surface = emptySurface();
  if (text === undefined) return surface;
  let doc;
  try {
    doc = yaml().parse(text);
  } catch (error) {
    surface.items.set("(whole file)", { value: hash(text) });
    surface.notes.push(`could not parse: ${error.message.split("\n")[0]}`);
    return surface;
  }
  for (const [key, value] of Object.entries(doc ?? {})) {
    if (key === "paths") {
      for (const [route, item] of Object.entries(value ?? {})) {
        for (const [method, op] of Object.entries(item ?? {})) {
          const id = HTTP_METHODS.has(method)
            ? `${method.toUpperCase()} ${route}`
            : `${route} ${method}`;
          surface.items.set(id, { value: op });
        }
      }
    } else if (key === "components") {
      for (const [section, entries] of Object.entries(value ?? {})) {
        for (const [name, entry] of Object.entries(entries ?? {})) {
          surface.items.set(`components.${section}.${name}`, { value: entry });
        }
      }
    } else {
      surface.items.set(key, { value });
    }
  }
  return surface;
}

/** errors_mapping.golden.json: one item per entry. */
export function goldenSurface(text) {
  const surface = emptySurface();
  if (text === undefined) return surface;
  for (const [key, value] of Object.entries(JSON.parse(text))) {
    surface.items.set(key, { value });
  }
  return surface;
}

/** tools_list.golden.json: one item per tool, by name. */
export function toolsSurface(text) {
  const surface = emptySurface();
  if (text === undefined) return surface;
  const doc = JSON.parse(text);
  for (const [key, value] of Object.entries(doc)) {
    if (key === "tools" && Array.isArray(value)) {
      for (const tool of value) surface.items.set(tool.name, { value: tool });
    } else {
      surface.items.set(key, { value });
    }
  }
  return surface;
}

/** Store migrations: one item per file. */
export function migrationsSurface(files) {
  const surface = emptySurface();
  for (const [file, text] of files) {
    if (!file.startsWith(PATHS.migrations)) continue;
    surface.items.set(file.slice(PATHS.migrations.length), {
      value: hash(text),
      text,
    });
  }
  return surface;
}

/** The settings registry: one item per setting key, its non-prose fields. */
export function settingsSurface(files) {
  const surface = emptySurface();
  const T = ts();
  for (const [file, text] of files) {
    if (!file.startsWith(PATHS.registry) || !isSourceFile(file)) continue;
    const sf = T.createSourceFile(file, text, T.ScriptTarget.Latest, true);
    const visit = (node) => {
      if (
        T.isCallExpression(node) &&
        T.isIdentifier(node.expression) &&
        node.expression.text === "setting" &&
        node.arguments[0] &&
        T.isObjectLiteralExpression(node.arguments[0])
      ) {
        const fields = {};
        const prose = {};
        let key;
        for (const prop of node.arguments[0].properties) {
          if (
            !T.isPropertyAssignment(prop) &&
            !T.isShorthandPropertyAssignment(prop)
          )
            continue;
          const name = prop.name.getText(sf);
          const valueText = T.isPropertyAssignment(prop)
            ? prop.initializer.getText(sf)
            : name;
          if (name === "key" && T.isPropertyAssignment(prop)) {
            key = literalText(prop.initializer) ?? valueText;
          } else if (SETTING_PROSE.has(name)) {
            prose[name] = collapse(valueText);
          } else {
            fields[name] = collapse(valueText);
          }
        }
        if (key !== undefined) {
          surface.items.set(key, { value: fields });
          surface.prose.set(key, { value: prose });
        }
      }
      T.forEachChild(node, visit);
    };
    visit(sf);
  }
  return surface;
}

/** Fields of a deprecation entry that are prose: a change is a notice. */
const DEPRECATION_PROSE = new Set([
  "oldForm",
  "replacement",
  "waitsOn",
  "uncountedBecause",
  "docs",
  "note",
]);

/** The deprecation register: one item per entry, by id. */
export function deprecationsSurface(text) {
  const surface = emptySurface();
  if (text === undefined) return surface;
  const T = ts();
  const sf = T.createSourceFile(
    PATHS.deprecations,
    text,
    T.ScriptTarget.Latest,
    true,
  );
  const visit = (node) => {
    if (T.isObjectLiteralExpression(node)) {
      const fields = {};
      const prose = {};
      let id;
      for (const prop of node.properties) {
        if (!T.isPropertyAssignment(prop)) continue;
        const name = prop.name.getText(sf);
        const value = collapse(prop.initializer.getText(sf));
        if (name === "id") id = literalText(prop.initializer);
        else (DEPRECATION_PROSE.has(name) ? prose : fields)[name] = value;
      }
      if (id !== undefined && "stage" in fields) {
        surface.items.set(id, { value: fields });
        surface.prose.set(id, { value: prose });
        return;
      }
    }
    T.forEachChild(node, visit);
  };
  visit(sf);
  return surface;
}

/** docs/configuration.md: one item per table row, keyed by heading and first cell. */
export function configDocSurface(text) {
  const surface = emptySurface();
  if (text === undefined) return surface;
  let heading = "";
  let header = null;
  const loose = [];
  for (const line of text.split("\n")) {
    if (/^#{1,6} /.test(line)) {
      heading = line.replace(/^#+ /, "").trim();
      header = null;
      continue;
    }
    if (line.startsWith("|")) {
      const cells = line
        .replace(/^\|/, "")
        .replace(/\|$/, "")
        .split(/(?<!\\)\|/)
        .map((cell) => cell.trim());
      if (!header) {
        header = cells.map((cell) => cell.toLowerCase());
        continue;
      }
      if (cells.every((cell) => /^:?-+:?$/.test(cell))) continue;
      let id = `${heading} › ${cells[0]}`;
      for (let n = 2; surface.items.has(id); n++) {
        id = `${heading} › ${cells[0]} #${n}`;
      }
      const fields = {};
      const prose = {};
      cells.slice(1).forEach((cell, i) => {
        const column = header[i + 1] ?? `column ${i + 2}`;
        (DOC_PROSE_COLUMNS.has(column) ? prose : fields)[column] = cell;
      });
      surface.items.set(id, { value: fields });
      surface.prose.set(id, { value: prose });
      continue;
    }
    header = null;
    if (line.trim()) loose.push(line);
  }
  surface.prose.set("(text outside the tables)", { value: loose });
  return surface;
}

/** The text of a string literal node, or undefined. */
function literalText(node) {
  const T = ts();
  if (T.isStringLiteral(node) || T.isNoSubstitutionTemplateLiteral(node))
    return node.text;
  return undefined;
}

/** A message template: literal text with `${…}` for each substitution. */
function templateText(node) {
  const T = ts();
  const plain = literalText(node);
  if (plain !== undefined) return plain;
  if (T.isTemplateExpression(node)) {
    return (
      node.head.text +
      node.templateSpans.map((span) => "${…}" + span.literal.text).join("")
    );
  }
  if (T.isParenthesizedExpression(node)) return templateText(node.expression);
  if (isConcatenation(node)) {
    return templateText(node.left) + templateText(node.right);
  }
  return "${…}";
}

function isStringish(node) {
  const T = ts();
  return (
    T.isStringLiteral(node) ||
    T.isNoSubstitutionTemplateLiteral(node) ||
    T.isTemplateExpression(node) ||
    (T.isParenthesizedExpression(node) && isStringish(node.expression)) ||
    isConcatenation(node)
  );
}

function isConcatenation(node) {
  const T = ts();
  return (
    T.isBinaryExpression(node) &&
    node.operatorToken.kind === T.SyntaxKind.PlusToken &&
    (isStringish(node.left) || isStringish(node.right))
  );
}

/** Whether a message template reads as prose a person (or a matcher) reads. */
function isProse(text) {
  const words = text.replace(/\$\{…\}/g, " ").trim();
  return words.length >= 12 && / /.test(words) && /[a-z]{2}/i.test(words);
}

function containerName(node) {
  const T = ts();
  if (
    (T.isClassDeclaration(node) ||
      T.isFunctionDeclaration(node) ||
      T.isMethodDeclaration(node) ||
      T.isGetAccessorDeclaration(node) ||
      T.isVariableDeclaration(node) ||
      T.isPropertyAssignment(node) ||
      T.isPropertyDeclaration(node) ||
      T.isEnumMember(node)) &&
    node.name
  ) {
    return T.isComputedPropertyName(node.name)
      ? undefined
      : (literalText(node.name) ?? node.name.getText());
  }
  if (T.isConstructorDeclaration(node)) return "constructor";
  return undefined;
}

/** Unwrap `as const`, `satisfies`, `Object.freeze(…)` and `new Set(…)`. */
function unwrapInitializer(node) {
  const T = ts();
  for (;;) {
    if (
      T.isAsExpression(node) ||
      T.isSatisfiesExpression(node) ||
      T.isParenthesizedExpression(node)
    ) {
      node = node.expression;
    } else if (
      (T.isCallExpression(node) || T.isNewExpression(node)) &&
      node.arguments?.length === 1 &&
      /^(Object\.freeze|Set|ReadonlySet|new Set)$/.test(
        node.expression.getText(),
      )
    ) {
      node = node.arguments[0];
    } else {
      return node;
    }
  }
}

/** The string values a list or record constant holds: [id suffix, value]. */
function constantMembers(node) {
  const T = ts();
  const init = unwrapInitializer(node);
  const out = [];
  if (T.isArrayLiteralExpression(init)) {
    for (const element of init.elements) {
      const text = literalText(element);
      if (text !== undefined) out.push(text);
    }
  } else if (T.isObjectLiteralExpression(init)) {
    for (const prop of init.properties) {
      if (!T.isPropertyAssignment(prop)) continue;
      const key = literalText(prop.name) ?? prop.name.getText();
      const value = literalText(prop.initializer);
      out.push(value === undefined ? key : `${key} = ${value}`);
    }
  }
  return out;
}

const LOAD_CODE = /^load-[a-z0-9]+(?:-[a-z0-9]+)*$/;
const CODE_LITERAL = /^[A-Za-z][A-Za-z0-9_.-]*$/;
const ERROR_ROW_FIELDS = ["status", "reason", "retry", "scope", "mcpSetup"];

function isMessageFile(file) {
  return (
    MESSAGE_FILES.includes(file) ||
    MESSAGE_DIRS.some((dir) => file.startsWith(dir))
  );
}

/**
 * The reasons, codes and messages of the server's source. Parsed with the
 * TypeScript compiler, so a reformat or a comment changes nothing.
 */
export function sourceSurfaces(files) {
  const T = ts();
  const reasons = emptySurface();
  const codes = emptySurface();
  const messages = emptySurface();
  const addMessage = (key, text) => {
    const entry = messages.items.get(key) ?? { value: [] };
    entry.value.push(text);
    messages.items.set(key, entry);
  };

  for (const [file, text] of files) {
    if (!isSourceFile(file)) continue;
    const short = file.slice(SRC.length);
    const messageFile = isMessageFile(file);
    const sf = T.createSourceFile(file, text, T.ScriptTarget.Latest, true);

    const visit = (node, trail) => {
      const name = containerName(node);
      const inner = name === undefined ? trail : [...trail, name];

      // *Reason unions.
      if (T.isTypeAliasDeclaration(node) && /Reasons?$/.test(node.name.text)) {
        const members = T.isUnionTypeNode(node.type)
          ? node.type.types
          : [node.type];
        for (const member of members) {
          if (
            T.isLiteralTypeNode(member) &&
            literalText(member.literal) !== undefined
          ) {
            reasons.items.set(`${node.name.text}: ${member.literal.text}`, {
              value: "",
            });
          } else if (T.isTypeReferenceNode(member)) {
            reasons.items.set(
              `${node.name.text}: ⊇ ${collapse(member.getText(sf))}`,
              { value: "" },
            );
          }
        }
      }

      if (
        T.isVariableDeclaration(node) &&
        T.isIdentifier(node.name) &&
        node.initializer
      ) {
        const variable = node.name.text;
        // *_REASONS lists.
        if (/(REASONS?|Reasons?)$/.test(variable)) {
          for (const member of constantMembers(node.initializer)) {
            reasons.items.set(`${variable}: ${member}`, { value: "" });
          }
        }
        // *_CODES lists.
        if (/CODES?$/.test(variable)) {
          for (const member of constantMembers(node.initializer)) {
            codes.items.set(`${variable}: ${member}`, { value: "" });
          }
        }
        // The error table's status, reason, retry and scope per kind.
        if (variable === "ERROR_TABLE") {
          const table = unwrapInitializer(node.initializer);
          if (T.isObjectLiteralExpression(table)) {
            for (const row of table.properties) {
              if (!T.isPropertyAssignment(row)) continue;
              const rowInit = unwrapInitializer(row.initializer);
              if (!T.isObjectLiteralExpression(rowInit)) continue;
              const fields = {};
              for (const prop of rowInit.properties) {
                if (!T.isPropertyAssignment(prop)) continue;
                const field = prop.name.getText(sf);
                if (ERROR_ROW_FIELDS.includes(field)) {
                  fields[field] = collapse(prop.initializer.getText(sf));
                }
              }
              codes.items.set(`ERROR_TABLE.${row.name.getText(sf)}`, {
                value: fields,
              });
            }
          }
        }
      }

      // `code: "…"` literals.
      if (
        T.isPropertyAssignment(node) &&
        node.name.getText(sf) === "code" &&
        literalText(node.initializer) !== undefined &&
        CODE_LITERAL.test(literalText(node.initializer))
      ) {
        codes.items.set(`code: ${literalText(node.initializer)}`, {
          value: "",
        });
      }

      // `reason: "…"` literals, and `reason:` properties typed as a union.
      if (
        T.isPropertyAssignment(node) &&
        node.name.getText(sf) === "reason" &&
        literalText(node.initializer) !== undefined &&
        CODE_LITERAL.test(literalText(node.initializer))
      ) {
        reasons.items.set(`reason: ${literalText(node.initializer)}`, {
          value: "",
        });
      }
      if (
        (T.isPropertySignature(node) || T.isPropertyDeclaration(node)) &&
        node.name.getText(sf) === "reason" &&
        node.type
      ) {
        const members = T.isUnionTypeNode(node.type)
          ? node.type.types
          : [node.type];
        for (const member of members) {
          if (
            T.isLiteralTypeNode(member) &&
            literalText(member.literal) !== undefined
          ) {
            reasons.items.set(`reason: ${member.literal.text}`, { value: "" });
          }
        }
      }

      // load-* literals anywhere.
      const literal = literalText(node);
      if (
        literal !== undefined &&
        LOAD_CODE.test(literal) &&
        !T.isImportDeclaration(node.parent) &&
        !T.isExportDeclaration(node.parent)
      ) {
        codes.items.set(literal, { value: "" });
      }

      // Messages: a whole string or concatenation, then its substitutions.
      if (
        isStringish(node) &&
        !T.isLiteralTypeNode(node.parent) &&
        !isNameOf(node)
      ) {
        const template = templateText(node);
        if (LOG_LINES.some((line) => template.includes(line))) {
          addMessage(`log lines › ${short}`, template);
        } else if (messageFile && isProse(template)) {
          addMessage([short, ...inner].join(" › "), template);
        }
        for (const sub of substitutions(node)) visit(sub, inner);
        return;
      }
      T.forEachChild(node, (child) => visit(child, inner));
    };
    visit(sf, []);
  }
  return { reasons, codes, messages };
}

/** Whether a literal is a property name or an import path, not a value. */
function isNameOf(node) {
  const T = ts();
  const parent = node.parent;
  return (
    (parent &&
      (T.isPropertyAssignment(parent) ||
        T.isPropertyDeclaration(parent) ||
        T.isPropertySignature(parent) ||
        T.isMethodDeclaration(parent) ||
        T.isEnumMember(parent)) &&
      parent.name === node) ||
    T.isImportDeclaration(parent) ||
    T.isExportDeclaration(parent) ||
    T.isExternalModuleReference(parent) ||
    (T.isElementAccessExpression(parent) && parent.argumentExpression === node)
  );
}

/** The non-string expressions inside a message, which may hold messages too. */
function substitutions(node) {
  const T = ts();
  if (T.isTemplateExpression(node))
    return node.templateSpans.map((span) => span.expression);
  if (T.isParenthesizedExpression(node)) return substitutions(node.expression);
  if (isConcatenation(node)) {
    return [node.left, node.right].flatMap((side) =>
      isStringish(side) ? substitutions(side) : [side],
    );
  }
  return [];
}

/** Every surface of a tree. */
export function snapshot(files) {
  const { reasons, codes, messages } = sourceSurfaces(files);
  return {
    api: apiSurface(files.get(PATHS.api)),
    "api-v1": apiSurface(files.get(PATHS.apiV1)),
    "errors-golden": goldenSurface(files.get(PATHS.golden)),
    "mcp-tools": toolsSurface(files.get(PATHS.tools)),
    settings: settingsSurface(files),
    "configuration-doc": configDocSurface(files.get(PATHS.configDoc)),
    migrations: migrationsSurface(files),
    deprecations: deprecationsSurface(files.get(PATHS.deprecations)),
    reasons,
    codes,
    messages,
  };
}

// ---------------------------------------------------------------------------
// Comparing

function counts(list) {
  const out = new Map();
  for (const item of list) out.set(item, (out.get(item) ?? 0) + 1);
  return out;
}

/** What `b` has beyond `a`, as a list (multiset difference). */
function beyond(a, b) {
  const left = counts(a);
  const out = [];
  for (const item of b) {
    const n = left.get(item) ?? 0;
    if (n > 0) left.set(item, n - 1);
    else out.push(item);
  }
  return out;
}

/** Whether `after` keeps every line of `before`, in order: a pure insertion. */
function onlyInserts(before, after) {
  const old = before.split("\n");
  const fresh = after.split("\n");
  let i = 0;
  for (const line of fresh) if (i < old.length && line === old[i]) i++;
  return i === old.length;
}

/** Surfaces where a key added inside an item counts as an addition. */
const FIELD_ADDITIVE = new Set(["api", "api-v1", "mcp-tools", "errors-golden"]);

/**
 * The key paths a differing path adds, or null when it is not purely an
 * addition. In a golden entry, any new key of a response adds. In a spec or a
 * tool, only a new optional property does (`….properties.<name>`, not named in
 * its object's `required`); a new `properties` block counts as its members. A
 * new `required`, `enum`, `maxLength` or `additionalProperties` key tightens
 * what was valid, so it is a change.
 */
function addedKeys(surfaceName, diffPath, value) {
  if (!diffPath.endsWith(" (added)")) return null;
  const keyPath = diffPath.slice(0, -" (added)".length);
  if (surfaceName === "errors-golden") return [keyPath];
  const parts = keyPath.split(".");
  const at = (segments) => segments.reduce((node, part) => node?.[part], value);
  let names;
  let ownerParts;
  if (parts.at(-1) === "properties") {
    const block = at(parts);
    if (!block || typeof block !== "object" || Array.isArray(block))
      return null;
    names = Object.keys(block);
    ownerParts = parts.slice(0, -1);
  } else if (parts.length >= 2 && parts.at(-2) === "properties") {
    names = [parts.at(-1)];
    ownerParts = parts.slice(0, -2);
  } else {
    return null;
  }
  const owner = at(ownerParts);
  const required = Array.isArray(owner?.required) ? owner.required : [];
  if (names.length === 0 || names.some((n) => required.includes(n)))
    return null;
  return names.map((n) => [...ownerParts, "properties", n].join("."));
}

/** Compare one surface: { added, removed, changed, notices }. */
export function compareSurface(name, before, after, rewords = []) {
  const added = [];
  const removed = [];
  const changed = [];
  const notices = [...after.notes.map((note) => ({ id: note }))];

  if (name === "messages") {
    // A key holds a list of texts. Per key, the texts taken away and the texts
    // put in; a text taken from one key and put in another moved (a renamed
    // function, say), which no consumer can see.
    const keys = [
      ...new Set([...before.items.keys(), ...after.items.keys()]),
    ].sort();
    const diffs = keys.map((key) => {
      const old = before.items.get(key)?.value ?? [];
      const fresh = after.items.get(key)?.value ?? [];
      return { key, gone: beyond(fresh, old), come: beyond(old, fresh) };
    });
    const arrivals = new Map();
    for (const diff of diffs) {
      for (const text of diff.come) {
        const list = arrivals.get(text) ?? [];
        list.push(diff);
        arrivals.set(text, list);
      }
    }
    for (const diff of diffs) {
      for (const text of [...diff.gone]) {
        const target = (arrivals.get(text) ?? []).find(
          (other) => other !== diff && other.come.includes(text),
        );
        if (!target) continue;
        diff.gone.splice(diff.gone.indexOf(text), 1);
        target.come.splice(target.come.indexOf(text), 1);
        notices.push({ id: `moved: ${diff.key} → ${target.key}: ${text}` });
      }
    }
    for (const reword of rewords) {
      const diff = diffs.find((d) => `messages:${d.key}` === reword.id);
      const from = diff?.gone.indexOf(reword.from) ?? -1;
      const to = diff?.come.indexOf(reword.to) ?? -1;
      if (from < 0 || to < 0) continue;
      reword.used = true;
      notices.unshift({
        id: `reworded: ${diff.key}  [${reword.origin}]`,
        before: diff.gone.splice(from, 1),
        after: diff.come.splice(to, 1),
      });
    }
    for (const { key, gone, come } of diffs) {
      if (gone.length === 0) {
        // A new text breaks no matcher of the old ones, so it is a notice;
        // a new log line is not, since a rollout check counts log lines.
        for (const text of come) {
          if (key.startsWith("log lines ›"))
            added.push({ id: `${key}: ${text}` });
          else notices.push({ id: `new text: ${key}: ${text}` });
        }
      } else if (come.length === 0) {
        for (const text of gone) removed.push({ id: `${key}: ${text}` });
      } else {
        changed.push({ id: key, before: gone, after: come });
      }
    }
    return { added, removed, changed, notices };
  }

  for (const [id, entry] of after.items) {
    if (!before.items.has(id)) {
      added.push({ id });
      continue;
    }
    const old = before.items.get(id);
    if (stable(old.value) === stable(entry.value)) continue;
    // A new migration registers itself in the index and checksum files; a
    // shipped numbered migration is never edited, so any edit is a change.
    if (
      name === "migrations" &&
      !/^\d+_/.test(id) &&
      onlyInserts(old.text, entry.text)
    ) {
      added.push({ id: `${id} (lines added)` });
      continue;
    }
    const paths = differingPaths(old.value, entry.value, "", [], Infinity);
    // A key added to an object of a spec, a golden entry or a tool (an
    // optional field, say) is an addition, which an allow file can name as
    // `<id>#<path>`. An element added to a list (`required`, `enum`) is not.
    if (
      FIELD_ADDITIVE.has(name) &&
      paths.length > 0 &&
      paths.every((p) => addedKeys(name, p, entry.value) !== null)
    ) {
      for (const p of paths) {
        for (const key of addedKeys(name, p, entry.value)) {
          added.push({ id: `${id}#${key}` });
        }
      }
      continue;
    }
    changed.push({
      id,
      paths: paths.slice(0, 8),
      before: old.value,
      after: entry.value,
    });
  }
  for (const id of before.items.keys()) {
    if (!after.items.has(id)) removed.push({ id });
  }
  for (const [id, entry] of after.prose) {
    const old = before.prose.get(id);
    if (!old || stable(old.value) === stable(entry.value)) continue;
    if (Array.isArray(old.value) && Array.isArray(entry.value)) {
      const put = beyond(old.value, entry.value).length;
      const taken = beyond(entry.value, old.value).length;
      notices.push({ id: `${id}: ${put} lines added, ${taken} removed` });
    } else {
      notices.push({
        id: `${id}: ${differingPaths(old.value, entry.value).join(", ")} changed`,
      });
    }
  }
  return {
    added: added.sort(byId),
    removed: removed.sort(byId),
    changed: changed.sort(byId),
    notices,
  };
}

function byId(a, b) {
  return a.id < b.id ? -1 : a.id > b.id ? 1 : 0;
}

/** What is wrong with a named exception's `rewords`, or undefined: see {@link parseAllow}. */
export function rewordsProblem(rewords) {
  const KEYS = ["from", "id", "to"];
  const exact = (r) =>
    stable(Object.keys(r ?? {}).sort()) === stable(KEYS) &&
    KEYS.every((key) => typeof r[key] === "string" && r[key].trim() !== "") &&
    // A rollout check counts the log lines, so none of them changes.
    // The id is printed on a line of its own, in code: no line break, no backtick.
    /^messages:(?!log lines ›)[^*`\r\n]+$/.test(r.id);
  return Array.isArray(rewords) && rewords.length > 0 && rewords.every(exact)
    ? undefined
    : 'must be a non-empty list of {id, from, to}: "messages:<item id>" with no "*", backtick or line break, never one of "log lines", and the whole old and new text';
}

/**
 * Read an allow file: a JSON array of ids, an object with an `allow` array, a
 * release ledger whose `namedExceptions[].adds` are arrays of ids, or plain
 * text with one id per line (`#` starts a comment). An id is
 * `<surface>:<item id>`, as the report prints it; `*` matches any run of
 * characters. An exception's `rewords` lists message texts it changes, each
 * `{id, from, to}`, matched whole and never as a pattern; one that is
 * malformed (`problems`), or that matches no change, fails the gate.
 */
export function parseAllow(text, source = "allow file") {
  const entries = [];
  const warnings = [];
  const rewords = [];
  const problems = [];
  let doc;
  try {
    doc = JSON.parse(text);
  } catch {
    doc = undefined;
  }
  const push = (pattern, origin) => {
    if (typeof pattern !== "string" || !pattern.includes(":")) {
      warnings.push(
        `${origin}: ${JSON.stringify(pattern)} is not "<surface>:<id>"; ignored.`,
      );
      return;
    }
    entries.push({ pattern, origin });
  };
  if (doc === undefined) {
    for (const raw of text.split("\n")) {
      const line = raw.replace(/(^|\s)#.*$/, "").trim();
      if (line) push(line, source);
    }
  } else if (Array.isArray(doc)) {
    for (const item of doc) push(item, source);
  } else if (Array.isArray(doc?.allow)) {
    for (const item of doc.allow) push(item, source);
  } else if (Array.isArray(doc?.namedExceptions)) {
    for (const exception of doc.namedExceptions) {
      const origin = `${source} (issue ${exception.issue ?? "?"})`;
      if (Array.isArray(exception.adds)) {
        for (const item of exception.adds) push(item, origin);
      } else {
        warnings.push(
          `${origin}: its adds is not a list of ids, so it allows nothing.`,
        );
      }
      if (exception.rewords === undefined) continue;
      const wrong = rewordsProblem(exception.rewords);
      if (wrong) problems.push(`${origin}: its rewords ${wrong}.`);
      else rewords.push(...exception.rewords.map((r) => ({ ...r, origin })));
    }
  } else {
    warnings.push(
      `${source}: not a list of ids, an {allow: […]} or a ledger with namedExceptions; it allows nothing.`,
    );
  }
  return { entries, warnings, rewords, problems };
}

function matcher(pattern) {
  const escaped = pattern
    .split("*")
    .map((part) => part.replace(/[.+?^${}()|[\]\\]/g, "\\$&"))
    .join(".*");
  return new RegExp(`^${escaped}$`, "s");
}

/** Compare two snapshots and apply the allow list. */
export function compare(before, after, allow = { entries: [], warnings: [] }) {
  const matchers = allow.entries.map((entry) => ({
    ...entry,
    re: matcher(entry.pattern),
    used: false,
  }));
  const rewords = (allow.rewords ?? []).map((r) => ({ ...r, used: false }));
  const surfaces = [];
  let failing = 0;
  for (const [name, title] of SURFACES) {
    const result = compareSurface(name, before[name], after[name], rewords);
    for (const item of result.added) {
      const hit = matchers.find((m) => m.re.test(`${name}:${item.id}`));
      if (hit) {
        hit.used = true;
        item.allowedBy = hit.origin;
      }
    }
    const surfaceFailing =
      result.added.filter((item) => !item.allowedBy).length +
      result.removed.length +
      result.changed.length;
    failing += surfaceFailing;
    surfaces.push({ name, title, failing: surfaceFailing, ...result });
  }
  const problems = [
    ...(allow.problems ?? []),
    ...rewords
      .filter((r) => !r.used)
      .map((r) => `${r.origin}: its reword of "${r.id}" matched no change.`),
  ];
  return {
    pass: failing + problems.length === 0,
    failing,
    ...(problems.length ? { problems } : {}),
    surfaces,
    warnings: [
      ...allow.warnings,
      ...matchers
        .filter((m) => !m.used)
        .map((m) => `${m.origin}: "${m.pattern}" matched no addition.`),
    ],
  };
}

// ---------------------------------------------------------------------------
// Reporting

function clip(text, width = 160) {
  const one = typeof text === "string" ? text : stable(text);
  return one.length > width ? `${one.slice(0, width - 1)}…` : one;
}

/** The human report. `limit` caps the lines per list; 0 lists everything. */
export function formatReport(report, { limit = 15 } = {}) {
  const lines = [
    `Patch gate: ${report.prev} (${report.prevSha.slice(0, 10)}) .. ${report.head} (${report.headSha.slice(0, 10)})`,
    "",
  ];
  const list = (label, items, render) => {
    if (items.length === 0) return;
    lines.push(`  ${label}:`);
    const shown = limit > 0 ? items.slice(0, limit) : items;
    for (const item of shown) lines.push(...render(item));
    if (shown.length < items.length) {
      lines.push(
        `    … and ${items.length - shown.length} more (--all lists every one)`,
      );
    }
  };
  for (const s of report.surfaces) {
    const allowed = s.added.filter((i) => i.allowedBy);
    const newOnes = s.added.filter((i) => !i.allowedBy);
    const empty =
      s.added.length +
        s.removed.length +
        s.changed.length +
        s.notices.length ===
      0;
    if (empty) {
      lines.push(`${s.title}: unchanged`);
      continue;
    }
    const tally = [
      newOnes.length && `${newOnes.length} added`,
      allowed.length && `${allowed.length} added (allowed)`,
      s.removed.length && `${s.removed.length} removed`,
      s.changed.length && `${s.changed.length} changed`,
      s.notices.length && `${s.notices.length} notices`,
    ]
      .filter(Boolean)
      .join(", ");
    lines.push(`${s.title}: ${tally}${s.failing ? " — FAIL" : ""}`);
    list("added", newOnes, (i) => [`    + ${clip(i.id)}`]);
    list("added, allowed", allowed, (i) => [
      `    + ${clip(i.id)}  [${i.allowedBy}]`,
    ]);
    list("removed", s.removed, (i) => [`    - ${clip(i.id)}`]);
    const texts = (i, show = clip) => [
      ...i.before.map((t) => `        was: ${show(t)}`),
      ...i.after.map((t) => `        now: ${show(t)}`),
    ];
    list("changed", s.changed, (i) =>
      s.name === "messages"
        ? [`    ~ ${clip(i.id)}`, ...texts(i)]
        : [
            `    ~ ${clip(i.id)}${i.paths?.length ? `  (${clip(i.paths.join(", "), 120)})` : ""}`,
          ],
    );
    // A reworded text is shown whole: what it allows is all of it. Each of
    // its lines is indented, so none reads as a line of the report itself.
    const whole = (label) => (t) =>
      t
        .split(/\r\n|\r|\n/)
        .map((line, n) => `        ${n ? "     " : label}${line}`);
    list("notices (do not fail)", s.notices, (i) =>
      i.before
        ? [
            `    · ${i.id}`,
            ...i.before.flatMap(whole("was: ")),
            ...i.after.flatMap(whole("now: ")),
          ]
        : [`    · ${clip(i.id)}`],
    );
  }
  lines.push("");
  for (const warning of report.warnings) lines.push(`warning: ${warning}`);
  for (const problem of report.problems ?? []) lines.push(`error: ${problem}`);
  if (report.pass) {
    const reworded = report.surfaces.some((s) =>
      s.notices.some((i) => i.before),
    );
    lines.push(
      `Result: PASS — no surface the consumer contract lists changed, beyond allowed additions${reworded ? " and listed rewordings" : ""}.`,
    );
  } else {
    const additions = report.surfaces.reduce(
      (n, s) => n + s.added.filter((i) => !i.allowedBy).length,
      0,
    );
    lines.push(
      `Result: FAIL — ${report.failing} items fail the gate (${additions} additions not on an allow list, ${report.failing - additions} removals or changes)` +
        `${report.problems ? `, and ${report.problems.length} rewordings of an exception do not hold` : ""}.`,
    );
  }
  return lines.join("\n");
}

/** Run the gate between two revisions of the repository at `cwd`. */
export function runGate({
  prev,
  head = "HEAD",
  allowFiles = [],
  cwd = process.cwd(),
}) {
  // Allow files are named relative to where the command runs.
  allowFiles = allowFiles.map((file) => path.resolve(cwd, file));
  const allow = { entries: [], warnings: [], rewords: [], problems: [] };
  for (const file of allowFiles) {
    const parsed = parseAllow(readFileSync(file, "utf8"), file);
    allow.entries.push(...parsed.entries);
    allow.warnings.push(...parsed.warnings);
    allow.rewords.push(...parsed.rewords);
    allow.problems.push(...parsed.problems);
  }
  const { prevSha, headSha, before, after } = snapshotsAt({ prev, head, cwd });
  return { prev, head, prevSha, headSha, ...compare(before, after, allow) };
}

/**
 * Every surface at two revisions: `{ prevSha, headSha, before, after }`. The
 * patch gate compares them against its rules; the release's surface report
 * (surface-report.mjs) lists every difference across a minor.
 */
export function snapshotsAt({ prev, head = "HEAD", cwd = process.cwd() }) {
  const prevSha = resolveCommit(prev, cwd);
  const headSha = resolveCommit(head, cwd);
  const trees = [prevSha, headSha].map((sha) => readTree(sha, cwd));
  for (const [i, files] of trees.entries()) {
    // A floor: a tree with no API spec means the gate is reading the wrong
    // repository or paths, and would otherwise pass on two empty snapshots.
    if (!files.has(PATHS.api)) {
      throw new Error(
        `${[prev, head][i]} has no ${PATHS.api}; is this the Publisher repository?`,
      );
    }
  }
  const [before, after] = trees.map(snapshot);
  return { prevSha, headSha, before, after };
}

function usage() {
  return "usage: node scripts/release/patch-gate.mjs <prevTag> [<head>] [--allow <file>]... [--json] [--all]";
}

export function parseArgs(argv) {
  const options = { allowFiles: [], json: false, all: false, positional: [] };
  for (let i = 0; i < argv.length; i++) {
    const arg = argv[i];
    if (arg === "--json") options.json = true;
    else if (arg === "--all") options.all = true;
    else if (arg === "--allow") {
      if (argv[i + 1] === undefined) throw new Error("--allow needs a file.");
      options.allowFiles.push(argv[++i]);
    } else if (arg.startsWith("--allow="))
      options.allowFiles.push(arg.slice(8));
    else if (arg === "-h" || arg === "--help") options.help = true;
    else if (arg.startsWith("-")) throw new Error(`unknown option ${arg}`);
    else options.positional.push(arg);
  }
  if (
    !options.help &&
    (options.positional.length < 1 || options.positional.length > 2)
  ) {
    throw new Error("give the previous release tag, and optionally the head.");
  }
  return options;
}

/** JSON-safe report: drop the raw before/after values of large items. */
export function toJson(report) {
  return {
    ...report,
    surfaces: report.surfaces.map((s) => ({
      ...s,
      changed: s.changed.map((item) =>
        s.name === "messages" ? item : { id: item.id, paths: item.paths },
      ),
    })),
  };
}

if (
  process.argv[1] &&
  fileURLToPath(import.meta.url) === path.resolve(process.argv[1])
) {
  let options;
  try {
    options = parseArgs(process.argv.slice(2));
  } catch (error) {
    console.error(`${error.message}\n${usage()}`);
    process.exit(2);
  }
  if (options.help) {
    console.log(usage());
    process.exit(0);
  }
  try {
    const report = runGate({
      prev: options.positional[0],
      head: options.positional[1] ?? "HEAD",
      allowFiles: options.allowFiles,
    });
    console.log(
      options.json
        ? JSON.stringify(toJson(report), null, 2)
        : formatReport(report, { limit: options.all ? 0 : 15 }),
    );
    // exitCode, not exit(): exit() can cut off a large report on a pipe.
    process.exitCode = report.pass ? 0 : 1;
  } catch (error) {
    console.error(error.message);
    process.exitCode = 2;
  }
}
