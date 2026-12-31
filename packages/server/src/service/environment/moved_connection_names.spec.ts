// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { movedConnectionNames } from "../connections/connection_public_view";
import { changedConnectionNames } from "./environment";

type Connection = Parameters<typeof movedConnectionNames>[0][number];

const named = (config: object) =>
   [{ name: "w", ...config }] as unknown as Connection[];
const moved = (before: object, after: object) => [
   ...movedConnectionNames(named(before), named(after)),
];

const postgres = (fields: object, extra: object = {}) => ({
   type: "postgres",
   postgresConnection: {
      host: "h1",
      port: 5432,
      databaseName: "d1",
      userName: "u",
      password: "p",
      ...fields,
   },
   ...extra,
});
const duckdb = (duckdbConnection: object) => ({
   type: "duckdb",
   duckdbConnection,
});
const motherduck = (motherduckConnection: object) => ({
   type: "motherduck",
   motherduckConnection,
});

describe("movedConnectionNames", () => {
   it("names a connection whose host or database changed", () => {
      expect(moved(postgres({}), postgres({ host: "h2" }))).toEqual(["w"]);
      expect(moved(postgres({}), postgres({ databaseName: "d2" }))).toEqual([
         "w",
      ]);
   });

   it("names one whose fingerprint was kept over such an edit", () => {
      const fingerprint = "same";
      expect(
         moved(
            postgres({}, { fingerprint }),
            postgres({ host: "h2" }, { fingerprint }),
         ),
      ).toEqual(["w"]);
   });

   it("names neither a rotated credential, another user nor a new fingerprint", () => {
      expect(moved(postgres({}), postgres({ password: "p2" }))).toEqual([]);
      expect(moved(postgres({}), postgres({ userName: "u2" }))).toEqual([]);
      expect(
         moved(
            postgres({}, { fingerprint: "1" }),
            postgres({}, { fingerprint: "2" }),
         ),
      ).toEqual([]);
   });

   it("reads the target and not the password out of a connection string", () => {
      const uri = (connectionString: string) => ({
         type: "postgres",
         postgresConnection: { connectionString },
      });
      const base = uri("postgresql://u:p@h1:5432/d1");
      expect(moved(base, uri("postgresql://u:p2@h1:5432/d1"))).toEqual([]);
      expect(moved(base, uri("postgresql://u:p@h2:5432/d1"))).toEqual(["w"]);
   });

   it("names a renamed attached database, and not an edit to setupSQL alone", () => {
      const attached = (name: string, setupSQL?: string) =>
         duckdb({ attachedDatabases: [{ name, type: "s3" }], setupSQL });
      expect(moved(attached("a"), attached("b"))).toEqual(["w"]);
      expect(moved(attached("a", "SET x=1"), attached("a", "SET x=2"))).toEqual(
         [],
      );
      expect(moved(attached("a", "SET x=1"), attached("b", "SET x=1"))).toEqual(
         ["w"],
      );
   });

   it("names a MotherDuck connection whose database changed, and not its token", () => {
      const base = motherduck({ accessToken: "t1", database: "d1" });
      expect(
         moved(base, motherduck({ accessToken: "t2", database: "d1" })),
      ).toEqual([]);
      expect(
         moved(base, motherduck({ accessToken: "t1", database: "d2" })),
      ).toEqual(["w"]);
   });

   it("names none for a targetTag alone, nor does a changed connection", () => {
      for (const config of [
         postgres({}),
         motherduck({ accessToken: "t1", database: "d1" }),
         duckdb({ setupSQL: "SET x=1" }),
      ]) {
         const tagged = { ...config, targetTag: "db-b" };
         expect(moved(config, tagged)).toEqual([]);
         expect(changedConnectionNames(named(config), named(tagged)).size).toBe(
            0,
         );
      }
   });

   it("names one added, one removed, and one whose type changed", () => {
      expect([...movedConnectionNames([], named(postgres({})))]).toEqual(["w"]);
      expect([...movedConnectionNames(named(postgres({})), [])]).toEqual(["w"]);
      expect(moved(postgres({}), duckdb({}))).toEqual(["w"]);
   });
});
