// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { pathToFileURL } from "url";
import { canonicalJson } from "../service/address/digest";

/**
 * `value` with the names Malloy draws at random numbered as they come, so two
 * compiles of one text can be compared. What it shares it still shares.
 */
export function withSteadyNames(value: unknown): unknown {
   const drawn = new Map<string, string>();
   return renamed(value, (id) => {
      if (!drawn.has(id)) drawn.set(id, `#${drawn.size}`);
      return drawn.get(id)!;
   });
}

/**
 * `value` with one name for all that Malloy draws at random. Where one compiles a file
 * again that the other reads from its save, the two draw different numbers of names.
 */
export const withOneDrawnName = (value: unknown): unknown =>
   renamed(value, () => "#");

function renamed(value: unknown, nameOf: (id: string) => string): unknown {
   const steady = (text: string) =>
      text.replace(/[0-9a-f]{8}(-[0-9a-f]{4}){3}-[0-9a-f]{12}/g, nameOf);
   const copies = new Map<object, object>();
   const copy = (value: unknown): unknown => {
      if (typeof value === "string") return steady(value);
      if (typeof value !== "object" || value === null) return value;
      const known = copies.get(value);
      if (known) return known;
      const made: Record<string, unknown> = Array.isArray(value)
         ? ([] as unknown as Record<string, unknown>)
         : {};
      copies.set(value, made);
      for (const [key, inner] of Object.entries(value)) {
         made[steady(key)] = copy(inner);
      }
      return made;
   };
   return copy(value);
}

/** `value` as text, with `folder`, which a system spells its own way, left out. */
export function withoutFolder(value: unknown, folder: string): string {
   const url = pathToFileURL(folder).href;
   // An ID counts the letters of the URL it holds.
   return canonicalJson(value)
      .replaceAll(new RegExp(`\\d+:(?=${url})`, "g"), "")
      .replaceAll(url, "")
      .replaceAll(JSON.stringify(folder).slice(1, -1), "");
}
