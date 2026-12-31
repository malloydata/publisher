// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The value types in the configuration design's table
 * (docs/publisher-v1.md, Appendix C, "Types, read the same way from every
 * source"). Each one reads a value as a variable or flag spells it
 * (`fromString`) and as the config file holds it (`fromJson`), and says what it
 * expects in the words a message uses.
 *
 * A type never sees a blank variable: blank is unset, and the loader handles
 * it before a type is asked.
 */
export abstract class SettingType<T> {
   /** What a value must be: "an integer from 0 to 65535". */
   abstract readonly expected: string;

   /** What a JSON value in the file that is not a string must be, where narrower than {@link expected}. */
   readonly expectedInFile?: string;

   /** A variable, a flag, or a string from the config file. */
   abstract fromString(raw: string): T;

   /** A value from the config file; a string goes to {@link fromString}. */
   fromJson(value: unknown): T {
      if (typeof value === "string") return this.fromString(value);
      throw new Mismatch();
   }

   /** Whether a value already read is one this type allows. */
   allows(_value: unknown): boolean {
      return true;
   }
}

/** Thrown by a type for a value it does not read; the loader names the setting. */
export class Mismatch extends Error {
   constructor() {
      super("value does not match the setting's type");
   }
}

const TRUE_SPELLINGS = ["1", "true", "yes", "on"];
const FALSE_SPELLINGS = ["0", "false", "no", "off"];

/** `true/false`, `1/0`, `yes/no`, `on/off`, any case; a JSON boolean in the file. */
export class BooleanType extends SettingType<boolean> {
   readonly expected = "a boolean (true/false, 1/0, yes/no or on/off)";
   readonly expectedInFile = "true or false";

   fromString(raw: string): boolean {
      const spelled = raw.trim().toLowerCase();
      if (TRUE_SPELLINGS.includes(spelled)) return true;
      if (FALSE_SPELLINGS.includes(spelled)) return false;
      throw new Mismatch();
   }

   fromJson(value: unknown): boolean {
      return typeof value === "boolean" ? value : super.fromJson(value);
   }
}

interface Range {
   /** Inclusive lower bound. */
   min?: number;
   /** Inclusive upper bound. */
   max?: number;
   /** Exclusive lower bound. */
   above?: number;
   /** Exclusive upper bound. */
   below?: number;
}

function inRange(value: number, range: Range): boolean {
   return (
      (range.min === undefined || value >= range.min) &&
      (range.max === undefined || value <= range.max) &&
      (range.above === undefined || value > range.above) &&
      (range.below === undefined || value < range.below)
   );
}

/** "from 0 to 65535", "of at least 1", "greater than 0 and less than 1". */
function describeRange(range: Range): string {
   if (range.min !== undefined && range.max !== undefined) {
      return ` from ${range.min} to ${range.max}`;
   }
   const parts = [
      range.min !== undefined ? `of at least ${range.min}` : undefined,
      range.above !== undefined ? `greater than ${range.above}` : undefined,
      range.max !== undefined ? `of at most ${range.max}` : undefined,
      range.below !== undefined ? `less than ${range.below}` : undefined,
   ].filter((part) => part !== undefined);
   return parts.length > 0 ? ` ${parts.join(" and ")}` : "";
}

/** A base-10 integer, as written: no sign but `-`, no leading zeros, no exponent. */
const INTEGER = /^(0|-?[1-9]\d*)$/;

/** Whole numbers in a range; in the file, a JSON number. */
export class IntegerType extends SettingType<number> {
   readonly expected: string;

   constructor(private readonly range: Range = {}) {
      super();
      this.expected = `an integer${describeRange(range)}`;
   }

   fromString(raw: string): number {
      const trimmed = raw.trim();
      if (!INTEGER.test(trimmed)) throw new Mismatch();
      return this.checked(Number(trimmed));
   }

   fromJson(value: unknown): number {
      return typeof value === "number"
         ? this.checked(value)
         : super.fromJson(value);
   }

   allows(value: unknown): boolean {
      return (
         typeof value === "number" &&
         Number.isInteger(value) &&
         inRange(value, this.range)
      );
   }

   private checked(value: number): number {
      if (!this.allows(value)) throw new Mismatch();
      return value;
   }
}

/**
 * A decimal number, matched whole (`0.5abc` is not `0.5`); `.5`, `0.50` and
 * `1e-3` are fine.
 */
const DECIMAL = /^[+-]?(\d+\.?\d*|\.\d+)([eE][+-]?\d+)?$/;

/** Finite numbers in a range; in the file, a JSON number. */
export class NumberType extends SettingType<number> {
   readonly expected: string;

   constructor(private readonly range: Range = {}) {
      super();
      this.expected = `a number${describeRange(range)}`;
   }

   fromString(raw: string): number {
      const trimmed = raw.trim();
      if (!DECIMAL.test(trimmed)) throw new Mismatch();
      return this.checked(Number.parseFloat(trimmed));
   }

   fromJson(value: unknown): number {
      return typeof value === "number"
         ? this.checked(value)
         : super.fromJson(value);
   }

   allows(value: unknown): boolean {
      return (
         typeof value === "number" &&
         Number.isFinite(value) &&
         inRange(value, this.range)
      );
   }

   private checked(value: number): number {
      if (!this.allows(value)) throw new Mismatch();
      return value;
   }
}

/** One of a fixed set of strings, any case, read as the registered spelling. */
export class EnumType<V extends string> extends SettingType<V> {
   readonly expected: string;

   constructor(readonly values: readonly V[]) {
      super();
      const quoted = values.map((value) => JSON.stringify(value));
      this.expected =
         quoted.length === 1
            ? quoted[0]
            : `one of ${quoted.slice(0, -1).join(", ")} or ${quoted[quoted.length - 1]}`;
   }

   fromString(raw: string): V {
      const spelled = raw.trim().toLowerCase();
      const match = this.values.find(
         (value) => value.toLowerCase() === spelled,
      );
      if (match === undefined) throw new Mismatch();
      return match;
   }
}

/** Strings, comma-separated in a variable; in the file, a JSON array of strings. */
export class ListType extends SettingType<string[]> {
   readonly expected: string;

   /**
    * @param ordered whether the order means something, as it does for
    *    `watchEnvironments` (only the first auto-reloads). An unordered list
    *    (`mcp.corsOrigins`) given as `a,b` under one name and `b,a` under
    *    another says the same thing.
    * @param item what each item must match, and how to say so.
    */
   constructor(
      readonly ordered = true,
      readonly item?: { pattern: RegExp; expected: string },
   ) {
      super();
      this.expected = item ? `a list of ${item.expected}` : "a list of strings";
   }

   private checked(items: string[]): string[] {
      if (this.item && !items.every((i) => this.item!.pattern.test(i))) {
         throw new Mismatch();
      }
      return items;
   }

   fromString(raw: string): string[] {
      return this.checked(
         raw
            .split(",")
            .map((item) => item.trim())
            .filter((item) => item.length > 0),
      );
   }

   fromJson(value: unknown): string[] {
      if (
         !Array.isArray(value) ||
         !value.every((item) => typeof item === "string")
      ) {
         throw new Mismatch();
      }
      return this.checked(
         value.map((item) => item.trim()).filter((item) => item.length > 0),
      );
   }

   allows(value: unknown): boolean {
      return (
         Array.isArray(value) &&
         value.every(
            (i) =>
               typeof i === "string" &&
               (this.item === undefined || this.item.pattern.test(i)),
         )
      );
   }
}

/**
 * Any text, trimmed unless the spaces are part of it, and matching `pattern`
 * where one is given.
 */
class StringType extends SettingType<string> {
   readonly expected: string;

   /**
    * @param trim false for text whose edges matter: an embedding prefix
    *    (`"search_query: "`) is sent as written.
    * @param pattern what the whole value must match, after any trim.
    * @param expected what a message says the value must be, where a
    *    pattern makes "a string" too loose.
    * @param accepts what a value that matches `pattern` must also pass, for
    *    what a pattern cannot say.
    */
   constructor(
      readonly trim = true,
      readonly pattern?: RegExp,
      expected?: string,
      readonly accepts?: (value: string) => boolean,
   ) {
      super();
      this.expected = expected ?? "a string";
   }

   private matches(value: string): boolean {
      return (
         (this.pattern?.test(value) ?? true) && (this.accepts?.(value) ?? true)
      );
   }

   fromString(raw: string): string {
      const value = this.trim ? raw.trim() : raw;
      if (!this.matches(value)) throw new Mismatch();
      return value;
   }

   allows(value: unknown): boolean {
      return typeof value !== "string" || this.matches(value);
   }
}

/**
 * A setting the file holds as a whole object or array (`environments`,
 * `theme`, `retrieval`), validated by the code that reads it. It has no
 * variable or flag, so it is only ever read from JSON.
 */
class StructuredType extends SettingType<unknown> {
   readonly expected = "a JSON value";

   fromString(): unknown {
      throw new Mismatch();
   }

   fromJson(value: unknown): unknown {
      return value;
   }
}

export const boolean = () => new BooleanType();
export const integer = (range?: Range) => new IntegerType(range);
export const number = (range?: Range) => new NumberType(range);
export const oneOf = <const V extends string>(values: readonly V[]) =>
   new EnumType(values);
export const list = (options?: {
   ordered?: boolean;
   item?: { pattern: RegExp; expected: string };
}) => new ListType(options?.ordered ?? true, options?.item);
export const string = (options?: {
   trim?: boolean;
   pattern?: RegExp;
   expected?: string;
   accepts?: (value: string) => boolean;
}) =>
   new StringType(
      options?.trim ?? true,
      options?.pattern,
      options?.expected,
      options?.accepts,
   );
export const structured = () => new StructuredType();
