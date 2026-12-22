// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import fs from "fs";
import path from "path";
import { isMainThread, workerData } from "worker_threads";
import { PUBLISHER_CONFIG_NAME } from "../constants";
import { describeSource, SettingError, type SettingSource } from "./errors";
import {
   REGISTRY,
   type RegisteredSetting,
   type SettingKey,
   type SettingValue,
} from "./registry";
import {
   derivedEnvName,
   derivedFlagName,
   type Resolving,
   type Setting,
} from "./setting";
import { BooleanType, ListType, Mismatch } from "./types";
import {
   RETIRED_SETTINGS,
   retiredSettingRefusal,
   retiredSettingWarning,
   type RetiredSetting,
} from "./registry/retired";

export type Env = Readonly<Record<string, string | undefined>>;

/** One startup's sources. Settings never read anything else. */
export interface LoadInput {
   /** Command-line arguments, without the runtime and script. */
   argv?: readonly string[];
   /** The variables; this process's by default. */
   env?: Env;
   /** What `root` and a relative `config` resolve against; the process's cwd by default. */
   cwd?: string;
   /** The settings to read; the registry. A test passes it altered. */
   registry?: readonly RegisteredSetting[];
}

/** Something to say at startup about how a setting was read. */
export interface SettingWarning {
   key?: string;
   /**
    * `deprecated`: a deprecated name in use, an old variable, flag or file
    * key. `retired`: a removed setting's name still set, which is ignored and
    * never fails startup. `blank`: a variable or file key present but blank, of a
    * setting that says what being unset turns off (`blankWarning`). Every other
    * warning would be a refusal.
    */
   kind?: "deprecated" | "retired" | "blank";
   message: string;
}

/** A value a higher-precedence source hid, kept so it can be reported. */
export interface ShadowedValue {
   source: SettingSource;
   value: unknown;
}

type Slot =
   | { value: unknown; source: SettingSource; shadowed: ShadowedValue[] }
   | { error: Error; source: SettingSource };

/** The settings a package-load worker thread receives from the thread that started it. */
export interface SerializedSettings {
   slots: Array<
      [
         string,
         (
            | {
                 value: unknown;
                 source: SettingSource;
                 shadowed: ShadowedValue[];
              }
            | { error: string; source: SettingSource }
         ),
      ]
   >;
   configPath?: string;
}

let installed: Settings | undefined;

/**
 * Every Publisher setting, read once from one startup's flags, variables and
 * config file, through the registry (registry/). Code asks for a value by key
 * (`settings.get("mcp.port")`), never from `process.env`.
 *
 * The names read are the derived ones (`PUBLISHER_MCP_PORT`, `--mcp-port`,
 * the key in the file), with one precedence: flag, variable, file. The
 * deprecated names, kept on each entry's `aliases`, still work, each with a
 * deprecation warning.
 */
export class Settings {
   private constructor(
      private readonly slots: ReadonlyMap<string, Slot>,
      /** The config file read, if one was found. */
      readonly configPath: string | undefined,
      /** Why the config file could not be read, if it could not. */
      readonly fileError: Error | undefined,
      readonly warnings: readonly SettingWarning[],
      /** The deprecated names this startup used, for the deprecated-usage metric. */
      readonly deprecatedNames: readonly string[],
      /**
       * What fails startup without belonging to one setting: an unknown flag, a
       * flag with no value or with a value it does not take, a key the file
       * holds that no setting reads, and a removed setting's name it refuses.
       */
      private readonly refusals: readonly Error[] = [],
   ) {}

   static load(input: LoadInput = {}): Settings {
      const loaded = new Loader(input).load();
      return new Settings(
         loaded.slots,
         loaded.configPath,
         loaded.fileError,
         loaded.warnings,
         loaded.deprecated,
         loaded.refusals,
      );
   }

   /**
    * The settings this process started with: what `server.ts` installed, or,
    * in a package-load worker, what the pool passed, or else this process's
    * own variables and config file.
    */
   static current(): Settings {
      installed ??= Settings.fromProcess();
      return installed;
   }

   /** Make `next` the current settings; returns the ones it replaced. */
   static install(next: Settings | undefined): Settings | undefined {
      const previous = installed;
      installed = next;
      return previous;
   }

   private static fromProcess(): Settings {
      const passed = isMainThread
         ? undefined
         : (workerData as { settings?: SerializedSettings } | null)?.settings;
      return passed ? Settings.fromWorkerData(passed) : Settings.load();
   }

   /** The setting's value; throws the setting's error if it did not parse. */
   get<K extends SettingKey>(key: K): SettingValue<K> {
      const slot = this.slot(key);
      if ("error" in slot) throw slot.error;
      return slot.value as SettingValue<K>;
   }

   /** Where the value came from: a flag, a variable, the file, or the default. */
   source(key: SettingKey): SettingSource {
      return this.slot(key).source;
   }

   /** Whether a flag, variable or the file gave the setting, valid or not. */
   isSet(key: SettingKey): boolean {
      return this.slot(key).source.kind !== "default";
   }

   /** Values from lower-precedence sources that the value in force hid. */
   shadowed(key: SettingKey): readonly ShadowedValue[] {
      const slot = this.slot(key);
      return "shadowed" in slot ? slot.shadowed : [];
   }

   /**
    * Every setting that did not parse, each error once, then what failed
    * without belonging to one setting.
    */
   errors(): Error[] {
      return [
         ...new Set(
            [...this.slots.values()].flatMap((slot) =>
               "error" in slot ? [slot.error] : [],
            ),
         ),
         ...this.refusals,
      ];
   }

   toWorkerData(): SerializedSettings {
      return {
         slots: [...this.slots].map(([key, slot]) => [
            key,
            "error" in slot
               ? { error: slot.error.message, source: slot.source }
               : slot,
         ]),
         configPath: this.configPath,
      };
   }

   static fromWorkerData(data: SerializedSettings): Settings {
      return new Settings(
         new Map(
            data.slots.map(([key, slot]) => [
               key,
               "error" in slot
                  ? { error: new Error(slot.error), source: slot.source }
                  : slot,
            ]),
         ),
         data.configPath,
         undefined,
         [],
         [],
      );
   }

   private slot(key: string): Slot {
      const slot = this.slots.get(key);
      if (!slot) throw new Error(`No setting named ${key}`);
      return slot;
   }
}

const VAR_REFERENCE = /\$\{([A-Z_][A-Z0-9_]*)\}/g;
/** A value that is one `${VAR}` reference and nothing else, as a secret in the file must be. */
const WHOLE_REFERENCE = /^\$\{[A-Z_][A-Z0-9_]*\}$/;

/** A `${VAR}` in a file value whose variable is not set. */
class UnsetReference extends Error {}

/**
 * A raw value from one source, before it is read as the setting's type.
 * `old` marks a deprecated name; `today` marks a name read the way it was
 * read before the derived names: every deprecated name, and a name whose
 * spelling did not change.
 */
interface Candidate {
   kind: "flag" | "env" | "file";
   /** The flag or variable, or the file's path. */
   name: string;
   /** The key or old key in the file, for a file value. */
   path?: string;
   raw: unknown;
   old: boolean;
   today: boolean;
   /** A retired setting's name, read as `raw` of the setting it became; `was` is what the operator wrote. */
   legacy?: { was: unknown };
}

interface FlagName {
   entry: RegisteredSetting;
   old: boolean;
   /** The value a switch sets; undefined for a flag that takes one. */
   switches?: boolean;
}

type Parsed = { value: unknown } | { error: Error };

/** A name a setting is read under; `old` marks a deprecated one. */
export interface SettingName {
   name: string;
   old: boolean;
}

/**
 * Every name a setting is read under, current first: the derived variable,
 * flag (with `--no-` for a boolean) and file key; the short flags the design
 * keeps; and the deprecated names. A secret has no flag, nor has a setting the design gives none
 * (`noFlag`); a structured setting is file-only, and neither a launch
 * setting nor one the file must not carry (`fileForbidden`) has a file key.
 */
export function namesOf(entry: RegisteredSetting): {
   env: SettingName[];
   flags: SettingName[];
   file: Array<{ path: string; old: boolean }>;
} {
   const structured = entry.kind === "structured";
   const derivedEnv = derivedEnvName(entry.key);
   const derivedFlag = derivedFlagName(entry.key);
   const env = structured
      ? []
      : [
           { name: derivedEnv, old: false },
           ...(entry.aliases.env ?? [])
              .filter((name) => name !== derivedEnv)
              .map((name) => ({ name, old: true })),
        ];
   const flags: SettingName[] = [];
   const addFlag = (name: string, old: boolean) => {
      if (!flags.some((flag) => flag.name === name)) flags.push({ name, old });
   };
   if (!structured) {
      if (!entry.secret && !entry.noFlag) {
         addFlag(derivedFlag, false);
         if (entry.type instanceof BooleanType) {
            addFlag(`--no-${derivedFlag.slice(2)}`, false);
         }
      }
      for (const name of entry.shortFlags ?? []) addFlag(name, false);
      for (const name of entry.aliases.flags ?? []) addFlag(name, true);
   }
   const file =
      entry.kind === "launch" || entry.fileForbidden
         ? []
         : [
              { path: entry.key, old: false },
              ...(entry.aliases.file ?? [])
                 .filter((path) => path !== entry.key)
                 .map((path) => ({ path, old: true })),
           ];
   return { env, flags, file };
}

/**
 * The flags that take the argument after them as their value: every flag but
 * a boolean's, which is a switch, and each retired flag that took a value,
 * which still consumes the argument after it (see readFlags).
 * create-malloy-package keeps a copy of this list to tell which --host a start
 * script hands the server.
 */
export function flagsTakingAValue(
   registry: readonly RegisteredSetting[] = REGISTRY,
): string[] {
   return [
      ...registry.flatMap((entry) =>
         entry.type instanceof BooleanType
            ? []
            : namesOf(entry).flags.map((flag) => flag.name),
      ),
      ...RETIRED_SETTINGS.filter((retired) => retired.takesValue).flatMap(
         (retired) => retired.flags,
      ),
   ];
}

/** Reads one startup's sources into a {@link Settings}. */
class Loader {
   private readonly registry: readonly RegisteredSetting[];
   private readonly byKey: ReadonlyMap<string, RegisteredSetting>;
   private readonly byFlag = new Map<string, FlagName>();
   private readonly argv: readonly string[];
   private readonly env: Env;
   private readonly cwd: string;
   private readonly flags = new Map<string, Candidate[]>();
   private readonly slots = new Map<string, Slot>();
   private readonly resolving = new Set<string>();
   private readonly warnings: SettingWarning[] = [];
   private readonly refusals: Error[] = [];
   /** A retired setting's names, as candidates of the setting each became. */
   private readonly becoming = new Map<string, Candidate[]>();
   private readonly deprecated = new Set<string>();
   private readonly unknownFlags: string[] = [];
   private readonly flagsWithoutValue: string[] = [];
   /** A value flag given an empty value (`--watch-env ""`, as `"$UNSET"` gives). */
   private readonly emptyValues: string[] = [];
   /** An argument that is neither a flag nor a flag's value, by position and the flag before it. */
   private readonly strayArguments: Array<{
      position: number;
      after?: string;
   }> = [];
   /** Each retired flag given with a value (or as a switch), as written. */
   private readonly retiredFlags: Array<{
      retired: RetiredSetting;
      name: string;
   }> = [];
   /** A value flag that took a known flag's name as its value. */
   private readonly flagsAsValues: Array<{ name: string; value: string }> = [];
   private readonly valuesAfterSwitches: Array<{
      name: string;
      flag: FlagName;
      next: string;
   }> = [];
   /** A retired switch followed by `true` or `false` as its own argument. */
   private readonly valuesAfterRetiredSwitches: Array<{
      retired: RetiredSetting;
      name: string;
      next: string;
   }> = [];
   private file: Record<string, unknown> = {};
   private configPath: string | undefined;
   private fileError: Error | undefined;

   constructor(input: LoadInput) {
      this.registry = input.registry ?? REGISTRY;
      this.byKey = new Map(this.registry.map((entry) => [entry.key, entry]));
      for (const entry of this.registry) this.nameFlags(entry);
      this.argv = input.argv ?? [];
      this.env = input.env ?? { ...process.env };
      this.cwd = input.cwd ?? process.cwd();
   }

   load(): {
      slots: Map<string, Slot>;
      configPath: string | undefined;
      fileError: Error | undefined;
      warnings: SettingWarning[];
      refusals: Error[];
      deprecated: string[];
   } {
      this.readFlags();
      // The launch settings say which file to read and have no file key. One
      // that fails (an old and a new name that disagree) is reported with
      // every other setting's error, so startup still prints
      // PUBLISHER_INIT_FAILED; no file is read, since which one is unknown.
      const root = this.resolve(this.byKey.get("root")!);
      const config = this.resolve(this.byKey.get("config")!);
      if (!("error" in root) && !("error" in config)) {
         this.readFile(
            root.value as string,
            config.value as string | undefined,
         );
      }
      this.readRetiredAsCurrent();
      for (const entry of this.registry) this.resolve(entry);
      this.refuseFlags();
      this.refuseFileKeys();
      this.warnAboutRetired();
      return {
         slots: this.slots,
         configPath: this.configPath,
         fileError: this.fileError,
         warnings: this.warnings,
         refusals: this.refusals,
         deprecated: [...this.deprecated],
      };
   }

   private valueOf(key: string): unknown {
      const slot = this.resolve(this.byKey.get(key)!);
      if ("error" in slot) throw slot.error;
      return slot.value;
   }

   private nameFlags(entry: RegisteredSetting): void {
      const isSwitch = entry.type instanceof BooleanType;
      for (const { name, old } of namesOf(entry).flags) {
         if (this.byFlag.has(name)) continue;
         this.byFlag.set(name, {
            entry,
            old,
            ...(isSwitch ? { switches: !name.startsWith("--no-") } : {}),
         });
      }
   }

   /** Every variable the setting is read from; `today` where today's reading applies. */
   private envNames(
      entry: RegisteredSetting,
   ): Array<{ name: string; old: boolean; today: boolean }> {
      const aliases = entry.aliases.env ?? [];
      return namesOf(entry).env.map(({ name, old }) => ({
         name,
         old,
         today: old || aliases.includes(name),
      }));
   }

   private filePaths(
      entry: RegisteredSetting,
   ): Array<{ path: string; old: boolean }> {
      return namesOf(entry).file;
   }

   /** Whether `arg` names a flag this server reads, or one it retired. */
   private isFlagName(arg: string): boolean {
      // `--flag=value` names its flag by what precedes the first `=`.
      const joined = arg.indexOf("=");
      return (
         this.byFlag.has(arg) ||
         (joined !== -1 && this.byFlag.has(arg.slice(0, joined))) ||
         RETIRED_SETTINGS.some((r) => r.flags.some(namesFlag(arg)))
      );
   }

   /**
    * The argument after a value flag at `i`, consumed by one rule for every
    * value flag, live or retired: taken when it is not empty. Noted when it is
    * itself a flag's name, which the flag takes as its value all the same.
    */
   private valueAfter(name: string, i: number): string | undefined {
      const next = this.argv[i + 1];
      if (next === undefined) return undefined;
      if (this.isFlagName(next)) this.flagsAsValues.push({ name, value: next });
      return next;
   }

   /**
    * An exact flag name; a switch alone; any other flag with its `=value`, or
    * else the next argument as its value when there is one. A flag it does not know, and a flag with
    * nothing after it, fail startup (refuseFlags).
    */
   private readFlags(): void {
      // The last flag seen, to say where a stray argument sits.
      let lastFlag: string | undefined;
      for (let i = 0; i < this.argv.length; i++) {
         let name = this.argv[i];
         const eq = name.indexOf("=");
         if (name.startsWith("-"))
            lastFlag = eq === -1 ? name : name.slice(0, eq);
         let flag = this.byFlag.get(name);
         // `--flag=value` for a live value flag; its value is the text after the first `=`.
         let joinedValue: string | undefined;
         const joined = name.indexOf("=");
         if (!flag && joined !== -1) {
            const head = this.byFlag.get(name.slice(0, joined));
            if (head && head.switches === undefined) {
               flag = head;
               joinedValue = name.slice(joined + 1);
               name = name.slice(0, joined);
            } else if (head) {
               // `--switch=true` and `--switch=false`, and only those, as a retired switch reads them.
               const given = name.slice(joined + 1);
               name = name.slice(0, joined);
               if (head.switches && (given === "true" || given === "false")) {
                  const hits = this.flags.get(head.entry.key) ?? [];
                  hits.push({
                     kind: "flag",
                     name,
                     raw: given === "true",
                     old: head.old,
                     today: false,
                  });
                  this.flags.set(head.entry.key, hits);
               } else {
                  this.refusals.push(
                     new Error(
                        `${name}=${given} is refused: ${name} is a switch, and its joined form takes only true or false.`,
                     ),
                  );
               }
               continue;
            }
         }
         if (!flag) {
            // A retired flag, alone or as `flag=value`.
            const retired = RETIRED_SETTINGS.find((r) =>
               r.flags.some(namesFlag(name)),
            );
            if (retired) {
               if (this.readRetiredFlag(retired, name, i)) i++;
               continue;
            }
            if (!name.startsWith("-")) {
               // Named by position, not by its text, which may be a secret.
               this.strayArguments.push({ position: i + 1, after: lastFlag });
               continue;
            }
            if (name !== "--help" && name !== "-h") {
               // Named without its `=value`, which may be a secret.
               this.unknownFlags.push(
                  joined === -1 ? name : name.slice(0, joined),
               );
               // The word after it is likely its value: the unknown flag
               // already fails, so it is not reported again as stray.
               const next = this.argv[i + 1];
               if (
                  joined === -1 &&
                  next !== undefined &&
                  !next.startsWith("-")
               ) {
                  i++;
               }
            }
            continue;
         }
         let raw: unknown;
         if (flag.switches !== undefined) {
            raw = flag.switches;
            const next = this.argv[i + 1];
            // A boolean after a switch, or any other word that is no flag
            // (`--allow-proxy-connections flase`): the switch takes no value.
            if (
               next !== undefined &&
               (readsAsBoolean(next) !== undefined ||
                  (next.trim() !== "" && !next.startsWith("-")))
            ) {
               this.valuesAfterSwitches.push({ name, flag, next });
               i++;
            }
         } else if (joinedValue !== undefined) {
            if (joinedValue.trim() === "") {
               this.emptyValues.push(name);
               continue;
            }
            raw = joinedValue;
         } else {
            const value = this.valueAfter(name, i);
            if (value === undefined) {
               this.flagsWithoutValue.push(name);
               continue;
            }
            i++;
            if (value.trim() === "") {
               this.emptyValues.push(name);
               continue;
            }
            raw = value;
         }
         const hits = this.flags.get(flag.entry.key) ?? [];
         hits.push({ kind: "flag", name, raw, old: flag.old, today: false });
         this.flags.set(flag.entry.key, hits);
      }
   }

   /**
    * A retired flag at `i`. One that took a value takes it still, by the rule
    * every value flag follows, so the value is not read as an argument of its
    * own; `flag=value` carries it. It is set, and warned about as ignored,
    * when it is a switch, has nothing after it, or its value is not blank, as
    * a blank variable is unset. Returns whether it consumed the next argument.
    */
   private readRetiredFlag(
      retired: RetiredSetting,
      name: string,
      i: number,
   ): boolean {
      if (!retired.takesValue) {
         this.retiredFlags.push({ retired, name });
         const next = this.argv[i + 1];
         if (next !== undefined && readsAsBoolean(next) !== undefined) {
            this.valuesAfterRetiredSwitches.push({ retired, name, next });
            return true;
         }
         return false;
      }
      const joined = name.indexOf("=");
      if (joined !== -1) {
         if (name.slice(joined + 1).trim() !== "") {
            this.retiredFlags.push({ retired, name });
         }
         return false;
      }
      const value = this.valueAfter(name, i);
      if (value === undefined) {
         // A retired name never fails startup: alone, it is ignored with
         // the same warning as with a value.
         this.retiredFlags.push({ retired, name });
         return false;
      }
      if (value.trim() !== "") this.retiredFlags.push({ retired, name });
      return true;
   }

   private refuseFlags(): void {
      const current = [...this.byFlag]
         .filter(([, flag]) => !flag.old)
         .map(([name]) => name);
      for (const name of this.unknownFlags) {
         const suggestion = nearest(name, current);
         this.refusals.push(
            new Error(
               `Unknown flag ${name}.${suggestion ? ` Did you mean ${suggestion}?` : ""}`,
            ),
         );
      }
      for (const name of this.flagsWithoutValue) {
         this.refusals.push(new Error(`${name} has no value after it.`));
      }
      for (const name of this.emptyValues) {
         this.refusals.push(
            new Error(
               `${name} was given an empty value; if it came from a variable, that variable is unset or blank. Give ${name} a value, or leave it out.`,
            ),
         );
      }
      for (const { position, after } of this.strayArguments) {
         this.refusals.push(
            new Error(
               `Argument ${position}${after ? `, after ${after},` : ""} is neither a flag nor a flag's value. Remove it, or put its flag before it.`,
            ),
         );
      }
      for (const { name, value } of this.flagsAsValues) {
         this.refusals.push(
            new Error(
               `${name} is followed by ${value.split("=")[0]}, a flag, not a value. Write ${name}'s value right after it.`,
            ),
         );
      }
      for (const { retired, name, next } of this.valuesAfterRetiredSwitches) {
         const off = retired.flags.find((flag) => flag.startsWith("--no-"));
         this.warnings.push({
            kind: "retired",
            message:
               `${name} takes no value, so the "${next}" after it is ignored.` +
               (retired.becomes && off
                  ? ` To say false, write ${off}, or better --${retired.becomes.key} ${retired.becomes.value}: ${retired.key} is deprecated.`
                  : ""),
         });
      }
      for (const { name, flag, next } of this.valuesAfterSwitches) {
         const on = flag.switches!;
         const opposite = namesOf(flag.entry).flags.find(
            (other) =>
               !other.old &&
               this.byFlag.get(other.name)?.switches === !on &&
               this.byFlag.get(other.name)?.entry === flag.entry,
         );
         this.refusals.push(
            new Error(
               `${name} takes no value, so it cannot be given ${readsAsBoolean(next) !== undefined ? `"${next}"` : "a value"}: ${name} alone turns ${flag.entry.key} ${on ? "on" : "off"}.` +
                  (opposite
                     ? ` To turn it ${on ? "off" : "on"}, write ${opposite.name}.`
                     : ""),
            ),
         );
      }
   }

   /**
    * Each name of a retired setting that is still set, as a variable, a flag
    * (alone or as `--flag=value`) or a file key, as a candidate whose `raw` is
    * the value it was given. A block or a list is set when anything in it is,
    * so the example config's block of null leaves, `{}` and `[]` are not.
    */
   private retiredNames(retired: RetiredSetting): Candidate[] {
      const isSet = (value: unknown): boolean => {
         if (value === undefined || value === null) return false;
         if (typeof value === "string") return value.trim() !== "";
         if (typeof value === "object") {
            return Object.values(value).some(isSet);
         }
         return true;
      };
      const filed = valueAt(this.file, retired.file).value;
      const given = (
         kind: Candidate["kind"],
         name: string,
         raw: unknown,
      ): Candidate => ({ kind, name, raw, old: true, today: false });
      return [
         ...retired.env
            .filter((name) => isSet(this.env[name]))
            .map((name) => given("env", name, this.env[name])),
         ...this.retiredFlags
            .filter((hit) => hit.retired === retired)
            .map((hit) => given("flag", hit.name, flagValue(hit.name))),
         ...(isSet(filed)
            ? [
                 {
                    ...given(
                       "file",
                       this.configPath ?? PUBLISHER_CONFIG_NAME,
                       // `${VAR}` is read as the config's own substitution reads it.
                       typeof filed === "string"
                          ? filed.replace(
                               VAR_REFERENCE,
                               (match, name: string) => this.env[name] ?? match,
                            )
                          : filed,
                    ),
                    path: retired.file,
                 },
              ]
            : []),
      ];
   }

   /**
    * The name of a retired setting that wins when several are set, by the
    * registry's own precedence: a flag over a variable over the file, and the
    * last of those a source repeats.
    */
   private winningRetired(retired: RetiredSetting): Candidate | undefined {
      const rank = { flag: 0, env: 1, file: 2 } as const;
      return this.retiredNames(retired).reduce<Candidate | undefined>(
         (winner, hit) =>
            !winner || rank[hit.kind] <= rank[winner.kind] ? hit : winner,
         undefined,
      );
   }

   /**
    * A retired switch's winning `false` is the value of the setting it became,
    * deprecated; a `true` that wins maps to nothing (the default stands), so a
    * `false` a flag or variable overrides is not read.
    */
   private readRetiredAsCurrent(): void {
      for (const retired of RETIRED_SETTINGS) {
         if (!retired.becomes) continue;
         const hit = this.winningRetired(retired);
         if (!hit || readsAsBoolean(hit.raw) !== false) continue;
         const mapped = this.becoming.get(retired.becomes.key) ?? [];
         mapped.push({
            ...hit,
            raw: retired.becomes.value,
            legacy: { was: hit.raw },
         });
         this.becoming.set(retired.becomes.key, mapped);
      }
   }

   /**
    * Each name of a retired setting that is still set: ignored, and said so,
    * rather than dropped in silence. A switch that `becomes` another setting
    * is read as that when `false` (see readRetiredAsCurrent); a value that is
    * neither true nor false, or a `true` where that setting holds its value,
    * fails startup.
    */
   private warnAboutRetired(): void {
      for (const retired of RETIRED_SETTINGS) {
         const { becomes } = retired;
         const winner = this.winningRetired(retired);
         for (const hit of this.retiredNames(retired)) {
            const name = nameOf(hit);
            const value = becomes ? readsAsBoolean(hit.raw) : undefined;
            // As a registered setting's is, a file's unresolved ${VAR} gives nothing once a flag or variable does.
            if (
               becomes &&
               value === undefined &&
               hit.kind === "file" &&
               winner?.kind !== "file" &&
               typeof hit.raw === "string" &&
               new RegExp(VAR_REFERENCE.source).test(hit.raw)
            ) {
               continue;
            }
            if (becomes && value === undefined) {
               this.refusals.push(
                  new Error(retiredSettingRefusal(name, retired)),
               );
               continue;
            }
            // The winning `false` is read as the setting it became, and warns
            // there; a `false` another name overrides is ignored, and said so.
            if (value === false && nameOf(hit) === nameOf(winner!)) continue;
            if (value === false) {
               this.warnings.push({
                  kind: "retired",
                  message: retiredSettingWarning(name, retired),
               });
               continue;
            }
            const slot = becomes ? this.slots.get(becomes.key) : undefined;
            if (
               becomes &&
               slot &&
               "value" in slot &&
               slot.value === becomes.value &&
               nameOf(hit) === nameOf(winner!)
            ) {
               this.refusals.push(
                  new Error(
                     `${name} is true, but ${becomes.key} is ${becomes.value} (from ${describeSource(slot.source)}): they disagree, so remove \`${retired.key}\`.`,
                  ),
               );
               continue;
            }
            this.warnings.push({
               kind: "retired",
               message: retiredSettingWarning(name, retired),
            });
         }
      }
   }

   /**
    * A key the file holds that no setting reads: a typo (`adminApiEnable`), or
    * a launch or `fileForbidden` setting, which the file cannot give. Checked at the top level and
    * in each section that holds settings; a structured setting's own keys are
    * its parser's to check.
    */
   private refuseFileKeys(): void {
      const read = this.registry.flatMap((entry) =>
         this.filePaths(entry).map(({ path }) => path),
      );
      const whole = new Set(
         this.registry
            .filter((entry) => entry.kind === "structured")
            .flatMap((entry) => this.filePaths(entry).map(({ path }) => path)),
      );
      const file = this.configPath ?? PUBLISHER_CONFIG_NAME;
      // Settings with no file key, so `read` holds none of them. A section
      // holding one is still visited, so the key is reported as one the file
      // cannot give rather than its whole section as unknown.
      const unfiled = this.registry
         .filter((entry) => entry.kind === "launch" || entry.fileForbidden)
         .map((entry) => entry.key);
      // The names that do set it: its variable, and its flag where it has one.
      const otherNames = (entry: RegisteredSetting): string =>
         entry.noFlag
            ? `a variable only (${derivedEnvName(entry.key)})`
            : `a variable or a flag only (${derivedEnvName(entry.key)}, ${derivedFlagName(entry.key)})`;
      const visit = (node: Record<string, unknown>, prefix: string) => {
         for (const [name, value] of Object.entries(node)) {
            // `$schema`, `$comment` and the like are for editors and JSON
            // Schema; no setting's key starts with `$`.
            if (name.startsWith("$")) continue;
            const key = prefix ? `${prefix}.${name}` : name;
            // A dotted name is no path to the reader, so the nesting advice is for one whose nested path is read; others fall through.
            if (name.includes(".")) {
               const retired = RETIRED_SETTINGS.find((r) => r.file === key);
               if (retired) {
                  this.warnings.push({
                     kind: "retired",
                     message: retiredSettingWarning(
                        `"${key}" in ${file}`,
                        retired,
                     ),
                  });
                  continue;
               }
               if (
                  whole.has(key) ||
                  read.some(
                     (path) => path === key || path.startsWith(`${key}.`),
                  )
               ) {
                  const nested = name
                     .split(".")
                     .reduceRight(
                        (inner, part) => `{${JSON.stringify(part)}: ${inner}}`,
                        "…",
                     );
                  this.refusals.push(
                     new Error(
                        `"${name}" in ${file}${prefix ? ` (under "${prefix}")` : ""} cannot be read: a dotted name is not a path; nest it as ${nested}`,
                     ),
                  );
                  continue;
               }
            }
            if (whole.has(key) || read.includes(key)) continue;
            if (RETIRED_SETTINGS.some((r) => r.file === key)) continue;
            // A section holding settings, or one a retired setting lived in.
            if (
               read.some((path) => path.startsWith(`${key}.`)) ||
               unfiled.some((path) => path.startsWith(`${key}.`)) ||
               RETIRED_SETTINGS.some((r) => r.file.startsWith(`${key}.`))
            ) {
               if (
                  value &&
                  typeof value === "object" &&
                  !Array.isArray(value)
               ) {
                  visit(value as Record<string, unknown>, key);
               } else if (
                  value !== null &&
                  (read.some((path) => path.startsWith(`${key}.`)) ||
                     unfiled.some((path) => path.startsWith(`${key}.`)))
               ) {
                  // A section of live settings, also one whose only settings
                  // the file cannot give (`"snowflake": 1`); a block that only
                  // a retired setting lived in is left to its warning.
                  this.notAnObject(key);
               }
               continue;
            }
            const launch = this.byKey.get(key);
            if (launch?.kind === "launch") {
               this.refusals.push(
                  new Error(
                     `"${key}" in ${file} cannot be set there: it decides which file is read, or must not come from one, so it is ${otherNames(launch)}.`,
                  ),
               );
               continue;
            }
            if (launch?.fileForbidden) {
               this.refusals.push(
                  new Error(
                     `"${key}" in ${file} cannot be set there: it is never read from a config file, so it is ${otherNames(launch)}.`,
                  ),
               );
               continue;
            }
            const siblings = read
               .filter((path) => parentOf(path) === prefix)
               .map((path) => path.slice(prefix ? prefix.length + 1 : 0));
            const suggestion = nearest(name, siblings);
            this.refusals.push(
               new Error(
                  `${file} has "${key}", which no setting reads.${suggestion ? ` Did you mean "${prefix ? `${prefix}.` : ""}${suggestion}"?` : ""}`,
               ),
            );
         }
      };
      visit(this.file, "");
   }

   private readFile(root: string, config: string | undefined): void {
      const file = config
         ? path.resolve(this.cwd, config)
         : path.join(path.resolve(this.cwd, root), PUBLISHER_CONFIG_NAME);
      // A missing file is the config code's to report: it falls back or says
      // the named path is missing.
      if (!fs.existsSync(file)) return;
      this.configPath = file;
      try {
         const parsed: unknown = JSON.parse(fs.readFileSync(file, "utf8"));
         if (parsed && typeof parsed === "object" && !Array.isArray(parsed)) {
            this.file = parsed as Record<string, unknown>;
         }
      } catch (error) {
         const message = error instanceof Error ? error.message : String(error);
         this.fileError = new Error(`Failed to parse ${file}: ${message}`);
      }
   }

   private resolve(entry: RegisteredSetting): Slot {
      const done = this.slots.get(entry.key);
      if (done) return done;
      if (this.resolving.has(entry.key)) {
         throw new Error(`The default of ${entry.key} depends on itself`);
      }
      this.resolving.add(entry.key);
      const slot = this.read(entry);
      this.resolving.delete(entry.key);
      this.slots.set(entry.key, slot);
      return slot;
   }

   /**
    * One precedence for every setting: flag, then variable, then file, then
    * the default. A value given under an old name and a different one under a
    * new name fails, rather than one silently winning.
    */
   private read(entry: RegisteredSetting): Slot {
      const parsed: Array<{ candidate: Candidate; value: unknown }> = [];
      for (const candidate of this.candidates(entry)) {
         const result = this.parseCandidate(entry, candidate);
         if ("error" in result) {
            // A file value whose ${VAR} is unset gives nothing. It fails
            // startup only when no flag or variable gives the setting.
            if (
               result.error instanceof UnsetReference &&
               parsed.some(({ candidate }) => candidate.kind !== "file")
            ) {
               continue;
            }
            return { error: result.error, source: sourceOf(candidate) };
         }
         parsed.push({ candidate, value: result.value });
      }
      for (const { candidate } of parsed) {
         if (candidate.old) this.warnDeprecated(entry, candidate);
      }
      // A repeated flag builds one list, so that list is what is compared.
      const compared =
         entry.type instanceof ListType ? joinListFlags(parsed) : parsed;
      const olds = compared.filter(({ candidate }) => candidate.old);
      const currents = compared.filter(({ candidate }) => !candidate.old);
      for (const old of olds) {
         const differing = currents.find(
            (current) => !sameValue(entry, current.value, old.value),
         );
         if (differing) {
            return {
               error: conflict(entry, old, differing),
               source: sourceOf(differing.candidate),
            };
         }
      }
      for (const kind of ["flag", "env", "file"] as const) {
         const given = parsed.filter(
            ({ candidate }) => candidate.kind === kind,
         );
         if (given.length === 0) continue;
         // A repeated flag adds to a list; elsewhere the last one wins, and a
         // current name over an old one that agrees with it.
         const winner =
            [...given].reverse().find(({ candidate }) => !candidate.old) ??
            given[given.length - 1];
         return {
            value:
               entry.type instanceof ListType && kind === "flag"
                  ? given.flatMap(({ value }) => value as string[])
                  : winner.value,
            source: sourceOf(winner.candidate),
            shadowed: parsed
               .filter(({ candidate }) => candidate.kind !== kind)
               .map(({ candidate, value }) => ({
                  source: sourceOf(candidate),
                  value,
               })),
         };
      }
      try {
         return {
            value: this.defaultOf(entry),
            source: { kind: "default" },
            shadowed: [],
         };
      } catch (error) {
         // A default that reads another setting carries that setting's error.
         return { error: error as Error, source: { kind: "default" } };
      }
   }

   /** Every source that gave the setting: flags, variables, the file. */
   private candidates(entry: RegisteredSetting): Candidate[] {
      const flags = this.flags.get(entry.key) ?? [];
      const env: Candidate[] = [];
      const blank: string[] = [];
      for (const { name, old, today } of this.envNames(entry)) {
         const raw = this.env[name];
         // Blank is unset, so `-e NAME=` undoes a value an image sets.
         if (raw === undefined) continue;
         if (raw.trim() === "") {
            blank.push(name);
            continue;
         }
         env.push({ kind: "env", name, raw, old, today });
      }
      const file: Candidate[] = [];
      for (const { path: key, old } of this.filePaths(entry)) {
         const { value: raw, notObject } = valueAt(this.file, key);
         if (notObject !== undefined) this.notAnObject(notObject);
         if (raw === undefined || raw === null) continue;
         if (typeof raw === "string" && raw.trim() === "") {
            blank.push(`${key} in ${this.configPath ?? PUBLISHER_CONFIG_NAME}`);
            continue;
         }
         file.push({
            kind: "file",
            name: this.configPath ?? PUBLISHER_CONFIG_NAME,
            path: key,
            raw,
            old,
            // Only a deprecated file key keeps its old reading.
            today: (entry.aliases.file ?? []).includes(key),
         });
      }
      const given = [
         ...flags,
         ...env,
         ...file,
         ...(this.becoming.get(entry.key) ?? []),
      ];
      // Only when nothing else gives a value: otherwise it is not unset.
      if (entry.blankWarning !== undefined && given.length === 0) {
         for (const name of blank) {
            this.warnings.push({
               key: entry.key,
               kind: "blank",
               message: `${name} is set but blank, which reads as unset: ${entry.blankWarning}`,
            });
         }
      }
      return given;
   }

   /** Read one source's value; a name read as it always was keeps that reading. */
   private parseCandidate(
      entry: RegisteredSetting,
      candidate: Candidate,
   ): Parsed {
      const today = entry.aliases.today ?? {};
      const source = sourceOf(candidate);
      if (
         entry.secret &&
         candidate.kind === "file" &&
         !(
            typeof candidate.raw === "string" &&
            WHOLE_REFERENCE.test(candidate.raw.trim())
         )
      ) {
         return {
            error: new Error(
               `${entry.key} from ${source.kind === "default" ? "" : source.name}: a secret in the file must be one \${VAR} reference and nothing else, not the value itself or part of it`,
            ),
         };
      }
      const readsAsToday =
         candidate.today &&
         entry.type instanceof BooleanType &&
         (candidate.kind === "file"
            ? today.file !== undefined
            : candidate.kind === "env" && today.reads !== undefined);
      if (readsAsToday) return this.readBoolean(entry, candidate);
      try {
         const value =
            candidate.kind === "file"
               ? this.parseFileValue(entry, candidate.raw, candidate.today)
               : typeof candidate.raw === "boolean"
                 ? candidate.raw
                 : entry.type.fromString(candidate.raw as string);
         return { value: this.negate(entry, candidate, value) };
      } catch (error) {
         if (!(error instanceof Mismatch)) return { error: error as Error };
         return {
            error: new SettingError(
               entry.key,
               source,
               this.typeExpected(entry, candidate),
               candidate.raw,
               entry.secret,
               serviceLinkHint(candidate),
            ),
         };
      }
   }

   /**
    * The rule for a boolean whose old names read it their own way: a value the
    * common reader does not accept fails; one the old reader refuses is
    * refused; and one the two read differently is refused too, so it cannot
    * change meaning when the old name goes.
    */
   private readBoolean(entry: RegisteredSetting, candidate: Candidate): Parsed {
      const source = sourceOf(candidate);
      const refusal = (expected: string): Parsed => ({
         error: new SettingError(
            entry.key,
            source,
            expected,
            candidate.raw,
            entry.secret,
         ),
      });
      let common: boolean;
      let today: boolean;
      try {
         common = this.commonBoolean(entry, candidate);
      } catch (error) {
         if (!(error instanceof Mismatch)) return { error: error as Error };
         return refusal(this.typeExpected(entry, candidate));
      }
      try {
         today = this.parseToday(entry, candidate) as boolean;
      } catch (error) {
         if (!(error instanceof Mismatch)) return { error: error as Error };
         return refusal(this.expected(entry, candidate));
      }
      if (today !== common) {
         return {
            error: new Error(disagreement(entry.key, candidate, today, common)),
         };
      }
      return { value: this.negate(entry, candidate, today) };
   }

   /** The value as every boolean setting without a reading of its own reads it. */
   private commonBoolean(
      entry: RegisteredSetting,
      candidate: Candidate,
   ): boolean {
      const type = entry.type as BooleanType;
      return candidate.kind === "file"
         ? type.fromJson(
              typeof candidate.raw === "string"
                 ? this.substitute(entry, candidate.raw)
                 : candidate.raw,
           )
         : type.fromString(candidate.raw as string);
   }

   /** A boolean's value as today's reader reads it, before any negation. */
   private parseToday(entry: RegisteredSetting, candidate: Candidate): unknown {
      if (candidate.kind === "file") {
         return this.parseFileValue(entry, candidate.raw, true);
      }
      const raw = candidate.raw as string;
      switch (entry.aliases.today?.reads) {
         case "exactly-true":
            return raw === "true";
         case "true-or-1":
            return raw === "true" || raw === "1";
         case "on-off": {
            const spelled = raw.trim().toLowerCase();
            if (spelled === "on") return true;
            if (spelled === "off") return false;
            throw new Mismatch();
         }
         default:
            return entry.type.fromString(raw);
      }
   }

   /** An old negated variable (`PUBLISHER_NO_MCP_CONFIG`) says the opposite of its setting. */
   private negate(
      entry: RegisteredSetting,
      candidate: Candidate,
      value: unknown,
   ): unknown {
      return entry.aliases.negated && candidate.kind === "env" && candidate.old
         ? !value
         : value;
   }

   private warnDeprecated(
      entry: RegisteredSetting,
      candidate: Candidate,
   ): void {
      const name = candidate.kind === "file" ? candidate.path! : candidate.name;
      if (this.deprecated.has(name)) return;
      this.deprecated.add(name);
      const instead =
         candidate.kind === "flag"
            ? `use ${derivedFlagName(entry.key)}${candidate.legacy ? ` ${candidate.raw}` : ""}`
            : candidate.kind === "env"
              ? `set ${derivedEnvName(entry.key)}${candidate.legacy ? `=${candidate.raw}` : ""}`
              : `write "${entry.key}"${candidate.legacy ? `: ${JSON.stringify(candidate.raw)}` : ""}`;
      this.warnings.push({
         key: entry.key,
         kind: "deprecated",
         message: `${nameOf(candidate)} is deprecated: ${instead} instead (${entry.key}). A later release stops reading it.`,
      });
   }

   /** A section of the file that should hold settings but is not an object. */
   private notAnObject(section: string): void {
      const message = `Invalid "${section}" in ${PUBLISHER_CONFIG_NAME}: expected an object.`;
      if (!this.refusals.some((problem) => problem.message === message)) {
         this.refusals.push(new Error(message));
      }
   }

   private parseFileValue(
      entry: RegisteredSetting,
      raw: unknown,
      today: boolean,
   ): unknown {
      const substituted =
         typeof raw === "string" ? this.substitute(entry, raw) : raw;
      switch (today ? entry.aliases.today?.file : undefined) {
         case "truthy":
            return Boolean(substituted);
         case "boolean-or-reference":
            if (typeof raw === "boolean") return raw;
            if (
               typeof raw === "string" &&
               new RegExp(VAR_REFERENCE.source).test(raw)
            ) {
               return entry.type.fromString(substituted as string);
            }
            throw new Mismatch();
         case "json-boolean":
            if (typeof raw === "boolean") return raw;
            throw new Mismatch();
         default:
            return entry.type.fromJson(substituted);
      }
   }

   /** `${VAR}` in a file value, from this startup's variables. */
   private substitute(entry: RegisteredSetting, raw: string): string {
      return raw.replace(VAR_REFERENCE, (_match, name: string) => {
         const value = this.env[name];
         if (value === undefined) {
            throw new UnsetReference(
               `${entry.key} from ${this.configPath ?? PUBLISHER_CONFIG_NAME}: \${${name}} is not set`,
            );
         }
         return value;
      });
   }

   private defaultOf(entry: RegisteredSetting): unknown {
      const fallback = (entry as Setting).default;
      if (typeof fallback !== "function") return fallback;
      const resolving: Resolving = {
         get: (key) => this.valueOf(key),
         isSet: (key) =>
            this.resolve(this.byKey.get(key)!).source.kind !== "default",
         env: (name) => this.env[name],
      };
      return (fallback as (resolving: Resolving) => unknown)(resolving);
   }

   /**
    * What an old name's reading accepts, where it is narrower than the type:
    * the common reader's spellings would name values this reading refuses.
    */
   private expected(entry: RegisteredSetting, candidate: Candidate): string {
      const today = entry.aliases.today;
      if (candidate.kind === "file" && today?.file === "json-boolean") {
         return "true or false as a JSON boolean, not a string";
      }
      if (candidate.kind === "file" && today?.file === "boolean-or-reference") {
         return "true or false as a JSON boolean, or a ${VAR} reference to one";
      }
      return today?.reads === "on-off"
         ? 'one of "on" or "off"'
         : this.typeExpected(entry, candidate);
   }

   /**
    * What the setting's type expects of this value. A string in the file is
    * read as a variable is; any other JSON value is held to the file's own
    * spelling, so `"frozenConfig": 1` is told `true or false`.
    */
   private typeExpected(
      entry: RegisteredSetting,
      candidate: Candidate,
   ): string {
      return candidate.kind === "file" && typeof candidate.raw !== "string"
         ? (entry.type.expectedInFile ?? entry.type.expected)
         : entry.type.expected;
   }
}

/**
 * Whether two parsed values are the same setting value. An unordered list's
 * are compared as sets: `a,b` and `b,a` agree.
 */
function sameValue(entry: RegisteredSetting, a: unknown, b: unknown): boolean {
   if (
      entry.type instanceof ListType &&
      !entry.type.ordered &&
      Array.isArray(a) &&
      Array.isArray(b)
   ) {
      const members = (list: unknown[]) => [...new Set(list)].sort();
      return JSON.stringify(members(a)) === JSON.stringify(members(b));
   }
   return JSON.stringify(a) === JSON.stringify(b);
}

/**
 * A list's flags as the one list they build, once for its current names and
 * once for its old ones, beside its variables and file values.
 */
function joinListFlags(
   parsed: Array<{ candidate: Candidate; value: unknown }>,
): Array<{ candidate: Candidate; value: unknown }> {
   const joined: Array<{ candidate: Candidate; value: unknown }> = [];
   for (const old of [true, false]) {
      const flags = parsed.filter(
         ({ candidate }) => candidate.kind === "flag" && candidate.old === old,
      );
      if (flags.length === 0) continue;
      joined.push({
         candidate: {
            ...flags[0].candidate,
            name: [
               ...new Set(flags.map(({ candidate }) => candidate.name)),
            ].join(", "),
         },
         value: flags.flatMap(({ value }) => value as string[]),
      });
   }
   return [
      ...joined,
      ...parsed.filter(({ candidate }) => candidate.kind !== "flag"),
   ];
}

/** The boolean a switch's value reads as (`--x false`, a retired switch's flag or file value); undefined for anything else. */
function readsAsBoolean(raw: unknown): boolean | undefined {
   if (typeof raw === "boolean") return raw;
   if (typeof raw !== "string") return undefined;
   try {
      return new BooleanType().fromString(raw);
   } catch {
      return undefined;
   }
}

/**
 * Kubernetes gives every pod a `<SERVICE>_PORT=tcp://<ip>:<port>` variable for
 * each Service in its namespace unless the pod sets `enableServiceLinks:
 * false`, so a Service named `publisher-mcp` sets `PUBLISHER_MCP_PORT`. "Expected
 * an integer" alone would not lead anyone there.
 */
function serviceLinkHint(candidate: Candidate): string | undefined {
   if (candidate.kind !== "env" || !candidate.name.endsWith("_PORT")) {
      return undefined;
   }
   if (
      typeof candidate.raw !== "string" ||
      !/^tcp:\/\/[^\s/]+:\d+$/.test(candidate.raw.trim())
   ) {
      return undefined;
   }
   const service = candidate.name
      .slice(0, -"_PORT".length)
      .toLowerCase()
      .replace(/_/g, "-");
   return `That is the variable Kubernetes sets for a Service named "${service}" in the pod's namespace: set enableServiceLinks: false in the pod spec, or rename the Service.`;
}

/** The failure for a setting given different values under an old and a new name. */
function conflict(
   entry: RegisteredSetting,
   old: { candidate: Candidate; value: unknown },
   current: { candidate: Candidate; value: unknown },
): Error {
   const shown = (side: { candidate: Candidate; value: unknown }) => {
      const where = nameOf(side.candidate);
      if (entry.secret) return where;
      const was = side.candidate.legacy
         ? `${JSON.stringify(side.candidate.legacy.was)}, so `
         : "";
      return `${where} (${was}${JSON.stringify(side.value)})`;
   };
   return new Error(
      `${entry.key} is given different values under its old and new names: ${shown(old)} and ${shown(current)}. Remove the old one.`,
   );
}

/**
 * The warning for a boolean today reads differently from every other boolean
 * setting: `INITIALIZE_STORAGE=1`, `"frozenConfig": "false"`.
 */
function disagreement(
   key: string,
   candidate: Candidate,
   today: boolean,
   common: boolean,
): string {
   const raw = JSON.stringify(candidate.raw);
   const given =
      candidate.kind === "file"
         ? `"${key}": ${raw} in ${candidate.name}`
         : `${candidate.name}=${typeof candidate.raw === "string" ? candidate.raw : raw}`;
   const onOff = (value: boolean) => (value ? "on" : "off");
   return (
      `${key}: ${given} is refused: it has always been read as ${onOff(today)} ` +
      `here, but every other boolean setting reads ${raw} as ${onOff(common)}. ` +
      `Write true or false.`
   );
}

function parentOf(key: string): string {
   const dot = key.lastIndexOf(".");
   return dot < 0 ? "" : key.slice(0, dot);
}

/**
 * The closest of `names` to `name`, if one is close enough to be a typo of it:
 * a few edits away, or the start of it (`includeHiddenFiles`).
 */
function nearest(name: string, names: readonly string[]): string | undefined {
   const lower = name.toLowerCase();
   const prefixed = names.find(
      (candidate) =>
         lower.length >= 4 && candidate.toLowerCase().startsWith(lower),
   );
   if (prefixed) return prefixed;
   let best: string | undefined;
   let bestDistance = Infinity;
   for (const candidate of names) {
      const d = distance(lower, candidate.toLowerCase());
      if (d < bestDistance) {
         best = candidate;
         bestDistance = d;
      }
   }
   return bestDistance <= Math.max(2, Math.floor(name.length / 3))
      ? best
      : undefined;
}

/** Edit distance: insertions, deletions and substitutions. */
function distance(a: string, b: string): number {
   const row = Array.from({ length: b.length + 1 }, (_, i) => i);
   for (let i = 1; i <= a.length; i++) {
      let diagonal = row[0];
      row[0] = i;
      for (let j = 1; j <= b.length; j++) {
         const above = row[j];
         row[j] = Math.min(
            row[j] + 1,
            row[j - 1] + 1,
            diagonal + (a[i - 1] === b[j - 1] ? 0 : 1),
         );
         diagonal = above;
      }
   }
   return row[b.length];
}

/** How a message names where a candidate came from: the flag, the variable, or `"key" in file`. */
function nameOf(candidate: Candidate): string {
   return candidate.kind === "file"
      ? `"${candidate.path}" in ${candidate.name}`
      : candidate.name;
}

/** A retired switch's flag value: `--no-x` is off whatever follows it, `--x=v` is v, `--x` is on. */
function flagValue(name: string): string {
   if (name.startsWith("--no-")) return "false";
   const joined = name.indexOf("=");
   return joined === -1 ? "true" : name.slice(joined + 1);
}

function sourceOf(candidate: Candidate): SettingSource {
   return { kind: candidate.kind, name: candidate.name };
}

/**
 * The value at a dotted path of the config file, or undefined. `notObject`
 * names the section on the way that holds something other than an object.
 */
function valueAt(
   file: Record<string, unknown>,
   key: string,
): { value: unknown; notObject?: string } {
   let node: unknown = file;
   const parts = key.split(".");
   for (const [i, part] of parts.entries()) {
      if (node === undefined || node === null) return { value: undefined };
      if (typeof node !== "object" || Array.isArray(node)) {
         return { value: undefined, notObject: parts.slice(0, i).join(".") };
      }
      node = (node as Record<string, unknown>)[part];
   }
   return { value: node };
}

/** How a source reads in a message; re-exported for the config code's notices. */
export { describeSource };

/** Whether a command-line argument names `flag`: alone, or as `flag=value`. */
function namesFlag(arg: string): (flag: string) => boolean {
   return (flag) => arg === flag || arg.startsWith(`${flag}=`);
}
