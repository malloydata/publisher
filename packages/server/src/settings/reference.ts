// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { CONFIGURATION_DOCS_URL } from "../constants";
import { describeSource } from "./errors";
import { REGISTRY, type RegisteredSetting, type SettingKey } from "./registry";
import { RETIRED_SETTINGS } from "./registry/retired";
import { namesOf, type Settings } from "./settings";
import { BooleanType, IntegerType, ListType, NumberType } from "./types";

/**
 * What the registry generates: the settings table of docs/configuration.md,
 * `--help`, and the startup line naming each setting given. Each is built from
 * the entries alone, so none can drift from what the server reads;
 * reference.spec.ts fails if the checked-in table does.
 *
 * A description or default text names another setting as `{key}`, which the
 * table shows as the key and `--help` as the flag that sets it, so neither
 * reads in the other's terms.
 */

/** Settings a variable or flag can give; the structured ones are file-only. */
const NAMED = REGISTRY.filter((entry) => entry.kind !== "structured");

export const REFERENCE_START =
   "<!-- settings-reference:start (generated from src/settings/registry; run `bun run generate-settings-reference`) -->";
export const REFERENCE_END = "<!-- settings-reference:end -->";

/** The markdown table of every setting a variable or flag gives. */
export function settingsReferenceTable(): string {
   const rows = NAMED.map((entry) => {
      const names = namesOf(entry);
      const deprecated = [
         ...names.env.filter(({ old }) => old),
         ...names.flags.filter(({ old }) => old),
      ].map(({ name }) => code(name));
      return [
         code(entry.key),
         cell(
            names.env
               .filter(({ old }) => !old)
               .map(({ name }) => code(name))
               .join(", "),
         ),
         cell(flagSpecs(entry).map(code).join(", ")),
         cell(deprecated.join(", ")),
         cell(defaultText(entry, "markdown")),
         cell(withReferences(entry.notes ?? entry.description, "markdown")),
      ].join(" | ");
   });
   return [
      "| Setting | Env var | CLI flag | Deprecated names | Default | Meaning |",
      "| --- | --- | --- | --- | --- | --- |",
      ...rows.map((row) => `| ${row} |`),
   ].join("\n");
}

/** `doc` with its generated settings table replaced by the registry's. */
export function withReferenceTable(doc: string): string {
   return withGeneratedBlock(
      doc,
      REFERENCE_START,
      REFERENCE_END,
      settingsReferenceTable(),
   );
}

/** `doc` with the text between `start` and `end` replaced by `table`. */
export function withGeneratedBlock(
   doc: string,
   start: string,
   end: string,
   table: string,
): string {
   const from = doc.indexOf(start);
   const to = doc.indexOf(end);
   if (from < 0 || to < from) return doc;
   return (
      doc.slice(0, from + start.length) +
      "\n\n" +
      table +
      "\n\n" +
      doc.slice(to)
   );
}

/**
 * The tables the `publisher-migrate` skill's migration files carry, so the
 * rewrites it offers are the registry's and cannot drift from it:
 * migrate_skill.spec.ts fails until `bun run generate-settings-reference` has
 * rewritten them after a registry change.
 */
export interface MigrationTable {
   /** The skill file, relative to the repo root. */
   file: string;
   start: string;
   end: string;
   table: () => string;
}

const generatedMarker = (name: string): string =>
   `<!-- settings-migration:${name}:start (generated from packages/server/src/settings/registry; run \`bun run generate-settings-reference\` in packages/server) -->`;

export const MIGRATION_TABLES: readonly MigrationTable[] = [
   {
      file: "skills/publisher-migrate/migrations/setting-names.md",
      start: generatedMarker("renamed"),
      end: "<!-- settings-migration:renamed:end -->",
      table: renamedSettingsTable,
   },
   {
      file: "skills/publisher-migrate/migrations/retired-settings.md",
      start: generatedMarker("retired"),
      end: "<!-- settings-migration:retired:end -->",
      table: retiredSettingsTable,
   },
   {
      file: "skills/publisher-migrate/migrations/settings-to-config-file.md",
      start: generatedMarker("environment-only"),
      end: "<!-- settings-migration:environment-only:end -->",
      table: environmentOnlySettingsTable,
   },
];

/**
 * Every setting still read under a deprecated name, with the names to use
 * instead and how to carry the value across. A deprecated name can read its
 * value differently from the new one (`aliases.today`), or say the opposite
 * of the setting (`aliases.negated`), so a rename that copies the value as
 * written can flip the setting.
 */
export function renamedSettingsTable(): string {
   const rows = REGISTRY.flatMap((entry) => {
      const names = namesOf(entry);
      const old = [
         ...names.env.filter(({ old }) => old).map(({ name }) => code(name)),
         ...names.flags.filter(({ old }) => old).map(({ name }) => code(name)),
         ...names.file
            .filter(({ old }) => old)
            .map(({ path }) => `${code(path)} (file)`),
      ];
      if (old.length === 0) return [];
      const current = (list: Array<{ name: string; old: boolean }>) =>
         list
            .filter(({ old }) => !old)
            .map(({ name }) => code(name))
            .join(", ") || "none";
      const file = names.file.find(({ old }) => !old);
      return [
         [
            code(entry.key),
            cell(old.join(", ")),
            cell(current(names.env)),
            cell(current(names.flags)),
            cell(file ? code(file.path) : "none"),
            cell(valueRule(entry)),
         ].join(" | "),
      ];
   });
   return [
      "| Setting | Deprecated names | Variable | Flag | File key | Carrying the value across |",
      "| --- | --- | --- | --- | --- | --- |",
      ...rows.map((row) => `| ${row} |`),
   ].join("\n");
}

/** How a deprecated name's value becomes the setting's, in words. */
function valueRule(entry: RegisteredSetting): string {
   const aliases = entry.aliases;
   const today = aliases.today ?? {};
   const parts: string[] = [];
   const on =
      today.reads === "exactly-true"
         ? "exactly `true`"
         : today.reads === "true-or-1"
           ? "`true` or `1`"
           : today.reads === "on-off"
             ? "`on`"
             : undefined;
   if (aliases.negated) {
      // Only a setting with a deprecated flag has one to rename.
      const negatedFlag =
         (aliases.flags ?? []).length > 0
            ? namesOf(entry).flags.find(
                 ({ name, old }) => !old && name.startsWith("--no-"),
              )
            : undefined;
      parts.push(
         `The deprecated names say the opposite of the setting: where the old variable was ${
            on ?? "set to a true value"
         }, write \`false\`, and otherwise \`true\`${
            negatedFlag
               ? `; the old flag becomes ${code(negatedFlag.name)}`
               : ""
         }.`,
      );
   } else if (today.reads === "on-off") {
      parts.push("`on` is `true` and `off` is `false`.");
   } else if (on !== undefined) {
      parts.push(
         `The old variable was on only for ${on}: write \`true\` there and \`false\` for any other value, since it read ${
            today.reads === "exactly-true" ? "`1` and `yes`" : "`yes` and `on`"
         } as off.`,
      );
   }
   if (today.file === "truthy") {
      parts.push(
         'The old file key read any truthy value as on, the string `"false"` included: write a JSON `true` or `false`.',
      );
   }
   if (today.invalid === "warn") {
      parts.push(
         "A value that does not parse fell back to the default with a warning; under the new name it fails startup, so check the value is valid.",
      );
   }
   return parts.length > 0 ? parts.join(" ") : "Copy the value as it is.";
}

/** Every removed setting, under each name a deployment may still set. */
export function retiredSettingsTable(): string {
   const rows = RETIRED_SETTINGS.map((retired) =>
      [
         code(retired.key),
         cell(retired.env.map(code).join(", ")),
         cell(retired.flags.map(code).join(", ")),
         code(retired.file),
         cell(retired.now),
      ].join(" | "),
   );
   return [
      "| Removed setting | Variables | Flags | File key | What happens now |",
      "| --- | --- | --- | --- | --- |",
      ...rows.map((row) => `| ${row} |`),
   ].join("\n");
}

/**
 * The settings `publisher.config.json` cannot carry, or carries only as a
 * `${VAR}` reference, so a move into the file leaves them where they are.
 */
export function environmentOnlySettingsTable(): string {
   const rows = NAMED.flatMap((entry) => {
      const names = namesOf(entry);
      const variable = names.env.find(({ old }) => !old)?.name;
      if (variable === undefined) return [];
      const why =
         entry.kind === "launch"
            ? "A launch setting: it decides which file is read, so it is a variable or a flag only."
            : entry.fileForbidden
              ? "The file must not carry it: a variable only."
              : entry.secret
                ? `A secret: in the file only as the whole reference \`"\${${variable}}"\`, with the value left in the environment.`
                : undefined;
      if (why === undefined) return [];
      return [[code(entry.key), code(variable), cell(why)].join(" | ")];
   });
   return [
      "| Setting | Variable | Why it stays |",
      "| --- | --- | --- |",
      ...rows.map((row) => `| ${row} |`),
   ].join("\n");
}

/**
 * `publisher.config.json.example`: every setting the file can hold, at its
 * key, with its default, so a copy of it changes nothing. A launch setting is
 * left out, since it decides which file is read, as is one the file must not
 * carry (`fileForbidden`), and a temporary one, so no copy comes to depend on
 * it. `null`, which the file reads
 * as unset, stands where the default is unset, follows another setting
 * (`mcp.host`), or is a secret's, which the file can give only as a `${VAR}`
 * reference. It also stands for a setting another default follows (`host`,
 * named `{host}` in `mcp.host`'s default text): given its own default, it
 * would still count as given, and move the other with it.
 *
 * A structured setting whose leaves are settings of their own (`retrieval`)
 * is there as its leaves, each `null`. The block is assembled from every
 * source and validated as one, and supplies its own defaults: an `llm` given
 * its limits but no provider would be refused, so a leaf there is unset.
 */
export function exampleConfig(): Record<string, unknown> {
   const followed = new Set(
      REGISTRY.flatMap((entry) =>
         [
            ...(entry.defaultText ?? "").matchAll(/\{([a-zA-Z][a-zA-Z.]*)\}/g),
         ].map((match) => match[1]),
      ),
   );
   const example: Record<string, unknown> = {};
   for (const entry of REGISTRY) {
      const block = validatedBlockOf(entry.key);
      if (
         entry.kind === "launch" ||
         entry.fileForbidden ||
         entry.temporary ||
         block === entry.key
      ) {
         continue;
      }
      const fallback = entry.default;
      const value =
         entry.secret ||
         block !== undefined ||
         followed.has(entry.key) ||
         fallback === undefined ||
         typeof fallback === "function"
            ? null
            : fallback;
      let node = example;
      const parts = entry.key.split(".");
      for (const part of parts.slice(0, -1)) {
         node = (node[part] ??= {}) as Record<string, unknown>;
      }
      node[parts[parts.length - 1]] = value;
   }
   return example;
}

/** {@link exampleConfig} as the checked-in file holds it. */
export function exampleConfigText(): string {
   return `${JSON.stringify(exampleConfig(), null, 2)}\n`;
}

/**
 * The structured setting whose leaves are settings of their own
 * (`retrieval`), validated as one object, that `key` is or is a leaf of.
 */
export function validatedBlockOf(key: string): string | undefined {
   return REGISTRY.find(
      (entry) =>
         entry.kind === "structured" &&
         REGISTRY.some((other) => other.key.startsWith(`${entry.key}.`)) &&
         (key === entry.key || key.startsWith(`${entry.key}.`)),
   )?.key;
}

/** `--help`: today's flags, with what each sets and its default. */
export function helpText(): string {
   const flagged = NAMED.filter((entry) => flagSpecs(entry).length > 0).map(
      (entry) => ({ entry, spec: flagSpecs(entry).join(", ") }),
   );
   // A spec longer than the column goes on its own line, its text below it.
   const width = 40;
   const lines = flagged.map(({ entry, spec }) => {
      const fallback = defaultText(entry, "text");
      const was = namesOf(entry)
         .flags.filter(({ old }) => old)
         .map(({ name }) => name);
      const text = `${withReferences(entry.description, "text")}${fallback ? ` (default: ${fallback})` : ""}${was.length > 0 ? ` (was ${was.join(", ")})` : ""}`;
      return spec.length < width
         ? `  ${spec.padEnd(width)}${text}`
         : `  ${spec}\n  ${"".padEnd(width)}${text}`;
   });
   return [
      "Malloy Publisher Server",
      "",
      "Usage: malloy-publisher [options]",
      "",
      "Options:",
      ...lines,
      `  ${"--help, -h".padEnd(width)}Show this help message`,
      "",
      `Every setting can also be given as an environment variable or in publisher.config.json; see ${CONFIGURATION_DOCS_URL}`,
   ].join("\n");
}

/**
 * One line naming each setting a flag, variable or the file gave, and where it
 * came from, whether or not the value given is the default. A secret, or a
 * value too close to one (`masked`), shows as `(set)`; a URL's user and
 * password show as `***`; and a structured setting shows by its source alone.
 */
export function settingsLine(settings: Settings): string {
   const given = REGISTRY.filter((entry) =>
      settings.isSet(entry.key as SettingKey),
   ).map((entry) => {
      const key = entry.key as SettingKey;
      const from = describeSource(settings.source(key));
      if (entry.kind === "structured") return `${entry.key} from ${from}`;
      let shown: string;
      try {
         shown =
            entry.secret || entry.masked
               ? "(set)"
               : JSON.stringify(
                    withoutUrlCredentials(settings.get(key) as unknown),
                 );
      } catch {
         shown = "(invalid)";
      }
      return `${entry.key}=${shown} from ${from}`;
   });
   return given.length === 0
      ? "Settings: every setting is at its default."
      : `Settings given: ${given.join(", ")}`;
}

/**
 * `https://user:pass@host` -> `https://***@host`, for a value or each value
 * of a list. Everything between the scheme and the last `@` goes, so a
 * password holding `/` or `@`, which `new URL` either refuses or splits at the
 * wrong `@`, is hidden too. A path with an `@` in it loses its host as well,
 * which only hides more.
 */
function withoutUrlCredentials(value: unknown): unknown {
   if (Array.isArray(value)) return value.map(withoutUrlCredentials);
   if (typeof value !== "string") return value;
   const scheme = /^[a-z][a-z0-9+.-]*:\/\//i.exec(value)?.[0];
   const at = value.lastIndexOf("@");
   if (scheme === undefined || at < scheme.length) return value;
   return `${scheme}***${value.slice(at)}`;
}

/**
 * `text` with each `{key}` naming a registered setting written for `style`:
 * the key in the table, and in `--help` the derived flag that sets it (its
 * derived variable, where it has no flag).
 */
function withReferences(text: string, style: "markdown" | "text"): string {
   return text.replace(/\{([a-zA-Z][a-zA-Z.]*)\}/g, (whole, key: string) => {
      const entry = REGISTRY.find((candidate) => candidate.key === key);
      if (!entry) return whole;
      if (style === "markdown") return code(key);
      const names = namesOf(entry);
      const named =
         names.flags.find(({ old }) => !old) ??
         names.env.find(({ old }) => !old);
      return named?.name ?? key;
   });
}

/** `--port <n>`, or a boolean's switches: `--serving-api-enabled`, `--no-...`. */
function flagSpecs(entry: RegisteredSetting): string[] {
   const flags = namesOf(entry)
      .flags.filter(({ old }) => !old)
      .map(({ name }) => name);
   if (entry.type instanceof BooleanType) return flags;
   return flags.map((flag) => `${flag} <${valueName(entry)}>`);
}

function valueName(entry: RegisteredSetting): string {
   if (entry.type instanceof IntegerType || entry.type instanceof NumberType) {
      return "n";
   }
   if (entry.type instanceof ListType) return "name";
   if (entry.key === "root") return "dir";
   if (entry.key === "config") return "path";
   if (entry.key.endsWith("host")) return "addr";
   return "value";
}

function defaultText(
   entry: RegisteredSetting,
   style: "markdown" | "text",
): string {
   // A row's names are the derived ones, which say what the key says, so the
   // key's default reads the right way round even where a deprecated name is
   // negated (`PUBLISHER_NO_MCP_CONFIG`).
   if (entry.defaultText !== undefined) {
      return style === "markdown"
         ? withReferences(entry.defaultText, style)
         : withReferences(entry.defaultText.replace(/[`_]/g, ""), style);
   }
   const fallback = entry.default;
   if (fallback === undefined) return style === "markdown" ? "_unset_" : "";
   if (typeof fallback === "boolean" && style === "text") {
      return fallback ? "on" : "off";
   }
   if (Array.isArray(fallback) && fallback.length === 0) {
      return style === "markdown" ? "_none_" : "";
   }
   const shown = Array.isArray(fallback)
      ? fallback.join(",")
      : String(fallback);
   return style === "markdown" ? code(shown) : shown;
}

function code(text: string): string {
   // malloy-text: markdown code formatting in a generated doc, not Malloy
   return `\`${text}\``;
}

/** A table cell: one line, with its own pipes escaped. */
function cell(text: string): string {
   return text.replace(/\n+/g, " ").replace(/(?<!\\)\|/g, "\\|");
}
