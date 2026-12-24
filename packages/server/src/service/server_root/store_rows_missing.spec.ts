// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { BUILTIN_MARKER } from "../logs/builtin_environment";
import {
   configuredOnThisBoot,
   findRowlessPackageFolders,
   looksReset,
   lostRowFolders,
   type RowlessPackageFolder,
} from "./store_rows_missing";

const root = fs.mkdtempSync(path.join(os.tmpdir(), "store-rows-missing-"));
afterAll(() => fs.rmSync(root, { recursive: true, force: true }));

function put(file: string) {
   const full = path.join(root, "publisher_data", file);
   fs.mkdirSync(path.dirname(full), { recursive: true });
   fs.writeFileSync(full, "{}");
}

put("api_env/sales/1.0.0/publisher.json");
put("api_env/sales/1.1.0/publisher.json");
put("cfg/configured/1.0.0/publisher.json");
put("cfg/added/publisher.json");
put("cfg/stored/1.0.0/publisher.json");
put("cfg/.retired/old-1234/publisher.json");
put("cfg/not_a_package/notes.txt");
put("logs/logs/publisher.json");
put(`logs/${BUILTIN_MARKER}`);
fs.symlinkSync(
   path.join(root, "publisher_data", "cfg", "added"),
   path.join(root, "publisher_data", "cfg", "mounted"),
);

describe("package folders the store has no row for (#2345)", () => {
   it("names each, and whether its environment is gone too", async () => {
      const found = await findRowlessPackageFolders(
         root,
         new Map([["cfg", new Set(["stored"])]]),
         new Map([["cfg", new Set(["configured"])]]),
      );
      expect(found).toEqual([
         {
            environment: "api_env",
            package: "sales",
            environmentMissing: true,
            versionFolders: 2,
         },
         {
            environment: "cfg",
            package: "added",
            environmentMissing: false,
            versionFolders: 0,
         },
      ]);
   });

   it("skips the built-in directory by its marker, not a user's `logs` by its name", async () => {
      const userRoot = path.join(root, "user-logs");
      const file = path.join(
         userRoot,
         "publisher_data",
         "logs",
         "sales",
         "1.0.0",
         "publisher.json",
      );
      fs.mkdirSync(path.dirname(file), { recursive: true });
      fs.writeFileSync(file, "{}");
      expect(
         await findRowlessPackageFolders(userRoot, new Map(), new Map()),
      ).toEqual([
         {
            environment: "logs",
            package: "sales",
            environmentMissing: true,
            versionFolders: 1,
         },
      ]);
   });

   it("counts a configured package only when this boot registers it from the config", () => {
      const config = [
         { name: "cfg", packages: [{ name: "p" }] },
         { name: "logs", packages: [{ name: "l" }] },
      ];
      // From the config: every configured package.
      expect(configuredOnThisBoot(config, false, [])).toEqual(
         new Map([
            ["cfg", new Set(["p"])],
            ["logs", new Set(["l"])],
         ]),
      );
      // A restore registers stored packages only; a configured `logs` with
      // no stored row of the name is still added from the config.
      expect(configuredOnThisBoot(config, true, ["cfg"])).toEqual(
         new Map([["logs", new Set(["l"])]]),
      );
      expect(configuredOnThisBoot(config, true, ["cfg", "logs"])).toEqual(
         new Map(),
      );
   });

   it("reads one versioned folder with no other sign as a crashed first publish", () => {
      const one: RowlessPackageFolder = {
         environment: "e",
         package: "p",
         environmentMissing: false,
         versionFolders: 1,
      };
      expect(looksReset([], "no_wal")).toBe(false);
      expect(looksReset([one], "unclean")).toBe(false);
      // A crash always leaves a log: none, after one, is a lost log.
      expect(looksReset([one], "no_wal")).toBe(true);
      expect(looksReset([one, { ...one, package: "q" }], "unclean")).toBe(true);
      expect(looksReset([{ ...one, versionFolders: 2 }], "unclean")).toBe(true);
      expect(
         looksReset([{ ...one, environmentMissing: true }], "unclean"),
      ).toBe(true);
   });

   it("never reads a deleted unversioned package's kept folder as a loss", () => {
      // A package in the layout before versions that failed to load and was
      // then deleted: the delete keeps its folder, after a clean stop too.
      const kept: RowlessPackageFolder = {
         environment: "e",
         package: "legacy",
         environmentMissing: false,
         versionFolders: 0,
      };
      expect(looksReset([kept], "no_wal")).toBe(false);
      expect(looksReset([kept, { ...kept, package: "old" }], "no_wal")).toBe(
         false,
      );
      // Beside a real loss it is reported only if its environment is gone.
      const lost: RowlessPackageFolder = {
         ...kept,
         package: "p",
         versionFolders: 1,
      };
      expect(looksReset([kept, lost], "unclean")).toBe(false);
      expect(looksReset([kept, lost], "no_wal")).toBe(true);
      expect(lostRowFolders([kept, lost])).toEqual([lost]);
      const gone = { ...kept, environmentMissing: true };
      expect(looksReset([gone], "unclean")).toBe(true);
      expect(lostRowFolders([gone])).toEqual([gone]);
   });
});
