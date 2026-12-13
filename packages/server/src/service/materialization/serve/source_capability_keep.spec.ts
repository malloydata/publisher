// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import {
   type FieldCapability,
   fieldKey,
   keepingLastRead,
   type StringCapabilities,
} from "./source_capability";

const caps = (
   fields: Record<string, FieldCapability>,
   connection = true,
): StringCapabilities => ({
   connections: new Map(
      connection
         ? [["pg", { dialect: "postgres", defaultCollation: "binary" }]]
         : [],
   ),
   sources: new Map([
      [
         "s",
         {
            connectionName: "pg",
            fields: new Map(
               Object.entries(fields).map(([k, v]) => [fieldKey([k]), v]),
            ),
         },
      ],
   ]),
});

const field = (caps: StringCapabilities, name: string) =>
   caps.sources.get("s")?.fields.get(fieldKey([name]));

describe("keepingLastRead", () => {
   it("keeps the last read of a field whose statement failed now (an upstream dropped since)", () => {
      const last = caps({ a: { collation: "binary", identity: "C" } });
      const next = caps({ a: { collation: "unknown", unread: true } });
      expect(field(keepingLastRead(last, next), "a")).toEqual({
         collation: "binary",
         identity: "C",
      });
   });

   it("keeps a field and a connection a failed read left absent", () => {
      const last = caps({ a: { collation: "deterministic" } });
      const next = caps({}, false);
      const kept = keepingLastRead(last, next);
      expect(field(kept, "a")).toEqual({ collation: "deterministic" });
      expect(kept.connections.get("pg")?.defaultCollation).toBe("binary");
   });

   it("replaces the last read with whatever this one read, a change to unknown included", () => {
      const last = caps({ a: { collation: "binary" } });
      const next = caps({ a: { collation: "unknown", identity: "nd" } });
      expect(field(keepingLastRead(last, next), "a")).toEqual({
         collation: "unknown",
         identity: "nd",
      });
   });

   it("keeps nothing from a last read that failed too, or when there is no last read", () => {
      const failed = caps({ a: { collation: "unknown", unread: true } });
      expect(field(keepingLastRead(failed, caps({})), "a")).toBeUndefined();
      const next = caps({ a: { collation: "unknown", unread: true } });
      expect(keepingLastRead(undefined, next)).toBe(next);
   });
});
