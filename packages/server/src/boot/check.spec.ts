// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it, spyOn } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import { pathToFileURL } from "url";
import {
   type CheckFinding,
   type CheckReport,
   checkConfigPath,
   checkExitCode,
   checkSummaryLine,
   couldNotCheck,
   displayPath,
   formatFinding,
   githubAnnotation,
   materializationNotes,
   MAX_NOTE_ANNOTATIONS,
   printCheckReport,
   problemFinding,
} from "./check";
import {
   checkErrorLine,
   checkRequested,
   githubErrorCommand,
} from "./check_signals";
import {
   guardTempRoot,
   pinnedLoadSettings,
   sweepStaleRoots,
} from "./load_and_exit";
import { Settings } from "../settings";

const report = (over: Partial<CheckReport> = {}): CheckReport => ({
   findings: [],
   environments: 1,
   packages: 2,
   loadErrors: 0,
   ...over,
});
const error: CheckFinding = {
   severity: "error",
   environment: "e",
   package: "p",
   message: "boom",
};
const warning: CheckFinding = { ...error, severity: "warning" };
const lenient = { failOnWarnings: false };
const strict = { failOnWarnings: true };

describe("check mode settings", () => {
   const read = (argv: string[], env: Record<string, string> = {}) => {
      const loaded = Settings.load({ argv, env });
      expect(loaded.errors()).toEqual([]);
      return {
         check: loaded.get("check"),
         failOnWarnings: loaded.get("checkFailOnWarnings"),
      };
   };

   it("is off unless asked for", () => {
      expect(read([])).toEqual({ check: false, failOnWarnings: false });
   });

   it("--check turns it on, and leaves warnings non-fatal", () => {
      expect(read(["--check"])).toEqual({ check: true, failOnWarnings: false });
   });

   it("PUBLISHER_CHECK turns it on", () => {
      expect(read([], { PUBLISHER_CHECK: "true" }).check).toBe(true);
   });

   it("--check-fail-on-warnings and its variable turn warnings fatal", () => {
      expect(read(["--check", "--check-fail-on-warnings"])).toEqual({
         check: true,
         failOnWarnings: true,
      });
      expect(
         read([], { PUBLISHER_CHECK_FAIL_ON_WARNINGS: "true" }).failOnWarnings,
      ).toBe(true);
   });

   it("a value that is not a boolean fails startup", () => {
      const loaded = Settings.load({
         argv: [],
         env: { PUBLISHER_CHECK: "maybe" },
      });
      expect(
         loaded
            .errors()
            .map((e) => e.message)
            .join("\n"),
      ).toContain("PUBLISHER_CHECK");
   });
});

describe("check exit code", () => {
   it("is 0 when everything loaded and nothing is an error", () => {
      expect(checkExitCode(report(), lenient)).toBe(0);
   });

   it("is 1 when a package failed to load", () => {
      expect(
         checkExitCode(report({ loadErrors: 1, findings: [error] }), lenient),
      ).toBe(1);
   });

   it("is 1 when a load error came with no finding of its own", () => {
      expect(checkExitCode(report({ loadErrors: 1 }), lenient)).toBe(1);
   });

   it("is 1 on an error finding of a package that loaded", () => {
      expect(checkExitCode(report({ findings: [error] }), lenient)).toBe(1);
   });

   it("is 2 when the check could not look (storage failed, no config)", () => {
      expect(checkExitCode(couldNotCheck("no config"), lenient)).toBe(2);
      expect(checkExitCode(couldNotCheck("no config"), strict)).toBe(2);
   });

   it("is 0 on warnings, unless warnings are fatal", () => {
      expect(checkExitCode(report({ findings: [warning] }), lenient)).toBe(0);
      expect(checkExitCode(report({ findings: [warning] }), strict)).toBe(1);
   });
});

describe("check summary line", () => {
   it("reads OK with the counts", () => {
      expect(checkSummaryLine(report({ findings: [warning] }), lenient)).toBe(
         "PUBLISHER_CHECK_OK environments=1 packages=2 load_errors=0 errors=0 warnings=1",
      );
   });

   it("reads FAILED with the counts", () => {
      expect(
         checkSummaryLine(
            report({ packages: 1, loadErrors: 1, findings: [error, error] }),
            lenient,
         ),
      ).toBe(
         "PUBLISHER_CHECK_FAILED environments=1 packages=1 load_errors=1 errors=2 warnings=0",
      );
   });
});

describe("could not check", () => {
   it("prints PUBLISHER_CHECK_ERROR with the reason on one line", () => {
      expect(checkSummaryLine(couldNotCheck("no\nconfig"), lenient)).toBe(
         'PUBLISHER_CHECK_ERROR error="no / config"',
      );
      expect(checkErrorLine('bad "x"')).toBe(
         'PUBLISHER_CHECK_ERROR error="bad \\"x\\""\n',
      );
   });

   it("is asked for by --check even when the settings did not parse", () => {
      const fails = () => {
         throw new Error("PUBLISHER_CHECK: not a boolean");
      };
      expect(checkRequested([], fails)).toBe(true);
      expect(checkRequested(["--check"], () => false)).toBe(true);
      expect(checkRequested([], () => true)).toBe(true);
      expect(checkRequested([], () => false)).toBe(false);
   });
});

describe("the config check mode reads", () => {
   const dir = fs.mkdtempSync(path.join(os.tmpdir(), "check-config-"));
   const load = (argv: string[]) => Settings.load({ argv, env: {}, cwd: dir });

   it("is never the bundled default: with no config there is nothing to check", () => {
      const empty = fs.mkdtempSync(path.join(os.tmpdir(), "check-empty-"));
      const found = checkConfigPath(
         Settings.load({ argv: ["--check"], env: {}, cwd: empty }),
         empty,
      );
      expect(found).toEqual({
         missing: expect.stringContaining(
            `No publisher.config.json at ${path.join(empty, "publisher.config.json")}`,
         ),
      });
   });

   it("names a --config path that does not exist", () => {
      const found = checkConfigPath(load(["--config", "nope.json"]), dir);
      expect(found).toEqual({
         missing: expect.stringContaining(path.join(dir, "nope.json")),
      });
   });

   it("is the --config file, or the root's", () => {
      const file = path.join(dir, "publisher.config.json");
      fs.writeFileSync(file, JSON.stringify({ environments: [] }));
      expect(checkConfigPath(load([]), dir)).toEqual({ path: file });
      expect(checkConfigPath(load(["--config", file]), dir)).toEqual({
         path: file,
      });
   });

   it("loads under a temporary root, pinned to that config, with no stored state or symlinks", () => {
      const file = path.join(dir, "publisher.config.json");
      fs.writeFileSync(file, JSON.stringify({ environments: [] }));
      const pinned = pinnedLoadSettings(
         load(["--check", "--init", "--watch-env", "e", "--root", dir]),
         "/tmp/check-root",
         file,
      );
      expect(pinned.get("root")).toBe("/tmp/check-root");
      expect(pinned.get("config")).toBe(file);
      expect(pinned.get("useBundledDefault")).toBe(false);
      expect(pinned.get("initializeStorage")).toBe(false);
      expect(pinned.get("watchEnvironments")).toEqual([]);
      expect(pinned.get("check")).toBe(true);
   });

   it("never opens the Postgres catalog the startup names: that is a running server's", () => {
      const file = path.join(dir, "publisher.config.json");
      fs.writeFileSync(file, JSON.stringify({ environments: [] }));
      const startup = Settings.load({
         argv: ["--check", "--root", dir],
         env: {
            PUBLISHER_STORE_BACKEND: "postgres",
            PUBLISHER_STORE_POSTGRES_URL: "postgres://u:p@db.example/catalog",
         },
         cwd: dir,
      });
      expect(startup.get("store.postgresUrl")).toBe(
         "postgres://u:p@db.example/catalog",
      );
      const pinned = pinnedLoadSettings(startup, "/tmp/check-root", file);
      expect(pinned.get("store.backend")).toBe("duckdb");
      expect(pinned.get("store.postgresUrl")).toBeUndefined();
   });

   it("never opens the store directory the startup names: that is a running server's", () => {
      const file = path.join(dir, "publisher.config.json");
      fs.writeFileSync(file, JSON.stringify({ environments: [] }));
      const startup = Settings.load({
         argv: ["--check", "--root", dir],
         env: { PUBLISHER_STORE_DIRECTORY: path.join(dir, "store") },
         cwd: dir,
      });
      expect(startup.get("store.directory")).toBe(path.join(dir, "store"));
      const pinned = pinnedLoadSettings(startup, "/tmp/check-root", file);
      expect(pinned.get("store.directory")).toBeUndefined();
   });
});

describe("stale temporary roots", () => {
   it("removes a root whose process is gone, and keeps a live one's", () => {
      const dir = fs.mkdtempSync(path.join(os.tmpdir(), "check-sweep-"));
      // Far above any pid in use: no such process.
      const dead = path.join(dir, "publisher-check-2147483646-abc");
      const live = path.join(dir, `publisher-check-${process.ppid}-abc`);
      const other = path.join(dir, "unrelated-123-abc");
      for (const d of [dead, live, other]) fs.mkdirSync(d);
      expect(sweepStaleRoots("publisher-check-", dir)).toEqual([
         "publisher-check-2147483646-abc",
      ]);
      expect(fs.existsSync(dead)).toBe(false);
      expect(fs.existsSync(live)).toBe(true);
      expect(fs.existsSync(other)).toBe(true);
      fs.rmSync(dir, { recursive: true, force: true });
   });
});

describe("the temporary root's signal guard", () => {
   const mode = {
      name: "Check mode",
      errorLine: (message: string) => `publisher: error: ${message}\n`,
      crashCode: 70,
   };

   /** Emit `signal` to the guard's handler with exit and stderr stubbed; the exit code it asked for. */
   const signalled = (signal: NodeJS.Signals): unknown => {
      const exit = spyOn(process, "exit").mockImplementation(
         (() => undefined) as never,
      );
      const stderr = spyOn(process.stderr, "write").mockImplementation(
         () => true,
      );
      try {
         process.emit(signal);
         return exit.mock.calls[0]?.[0];
      } finally {
         exit.mockRestore();
         stderr.mockRestore();
      }
   };

   it("exits 128 + n on a signal that arrives before the root exists", () => {
      const unguard = guardTempRoot(() => undefined, mode);
      try {
         expect(signalled("SIGTERM")).toBe(143);
      } finally {
         unguard();
      }
   });

   it("removes a root created after it was installed", () => {
      let root: string | undefined;
      const unguard = guardTempRoot(() => root, mode);
      try {
         root = fs.mkdtempSync(path.join(os.tmpdir(), "check-guard-"));
         expect(signalled("SIGINT")).toBe(130);
         expect(fs.existsSync(root)).toBe(false);
      } finally {
         unguard();
         if (root !== undefined)
            fs.rmSync(root, { recursive: true, force: true });
      }
   });
});

describe("GitHub Actions annotations", () => {
   it("never prints a secret a message quotes", () => {
      const quoted =
         'PUBLISHER_PORT: "postgres://u:s3cretPW@h/d" is not a port number';
      expect(githubErrorCommand(quoted)).not.toContain("s3cretPW");
      expect(checkErrorLine(quoted)).not.toContain("s3cretPW");
      const finding = { ...error, file: "a.malloy", message: quoted };
      expect(formatFinding(finding)).not.toContain("s3cretPW");
      expect(githubAnnotation(finding)).not.toContain("s3cretPW");
   });

   it("a settings failure is a bare ::error with escaped lines", () => {
      expect(githubErrorCommand("bad\nvalue 5%")).toBe(
         "::error title=Malloy check::bad%0Avalue 5%25\n",
      );
   });

   it("land on the file, line and column", () => {
      expect(
         githubAnnotation({
            ...error,
            file: "models/p/a.malloy",
            line: 3,
            column: 7,
            message: "unexpected '}'",
            code: "syntax-error",
         }),
      ).toBe(
         "::error file=models/p/a.malloy,line=3,col=7,title=Malloy check%3A e/p::unexpected '}' (syntax-error)",
      );
   });

   it("escape what GitHub reads as syntax", () => {
      expect(
         githubAnnotation({
            severity: "warning",
            file: "a,b:c.malloy",
            message: "100% wrong",
         }),
      ).toBe("::warning file=a%2Cb%3Ac.malloy::100%25 wrong");
   });

   it("name the file with / separators on Windows; the line keeps \\", () => {
      const finding: CheckFinding = {
         severity: "error",
         file: "pkgs\\p\\orders.malloy",
         line: 2,
         message: "bad",
      };
      expect(githubAnnotation(finding, "\\")).toBe(
         "::error file=pkgs/p/orders.malloy,line=2::bad",
      );
      expect(formatFinding(finding)).toStartWith("pkgs\\p\\orders.malloy:2:");
      // On POSIX a backslash is part of a file name, so it stays.
      expect(githubAnnotation(finding, "/")).toBe(
         "::error file=pkgs\\p\\orders.malloy,line=2::bad",
      );
   });
});

describe("check finding lines", () => {
   it("leads with file:line:col and ends with the package", () => {
      expect(
         formatFinding({
            ...error,
            file: "pkgs/p/a.malloy",
            line: 3,
            column: 7,
            code: "syntax-error",
         }),
      ).toBe("pkgs/p/a.malloy:3:7: error: boom (syntax-error) [e/p]");
   });

   it("names the package where there is no file", () => {
      expect(formatFinding(error)).toBe("e/p: error: boom");
      expect(formatFinding({ severity: "error", message: "no storage" })).toBe(
         "publisher: error: no storage",
      );
   });

   it("keeps a multi-line load error on one line", () => {
      expect(
         formatFinding({
            ...error,
            message: "Error(s) compiling model:\nFILE: a.malloy\nline 3: x\n",
         }),
      ).toBe(
         "e/p: error: Error(s) compiling model: / FILE: a.malloy / line 3: x",
      );
   });
});

describe("a Malloy problem as a finding", () => {
   const cwd = path.join(path.sep, "repo");
   const packageDir = path.join(cwd, "models", "p");
   const where = {
      environment: "e",
      package: "p",
      packageDir,
      modelPath: "a.malloy",
      cwd,
   };

   it("is one-based, at the file its url names, relative to the cwd", () => {
      const finding = problemFinding(
         {
            severity: "error",
            message: "'nope' is not defined",
            code: "field-not-found",
            at: {
               url: pathToFileURL(path.join(packageDir, "b.malloy")).toString(),
               range: { start: { line: 0, character: 66 } },
            },
         },
         where,
      );
      expect(finding).toEqual({
         severity: "error",
         environment: "e",
         package: "p",
         file: path.join("models", "p", "b.malloy"),
         line: 1,
         column: 67,
         message: "'nope' is not defined",
         code: "field-not-found",
      });
   });

   it("falls back to the model it was reported on, with no position", () => {
      const finding = problemFinding({ message: "odd" }, where);
      expect(finding.file).toBe(path.join("models", "p", "a.malloy"));
      expect(finding.line).toBeUndefined();
      expect(finding.severity).toBe("warning");
   });

   it("names a file outside the cwd absolutely", () => {
      const outside = path.join(path.sep, "elsewhere", "x.malloy");
      expect(displayPath(cwd, outside)).toBe(outside);
   });
});

describe("materialization notes", () => {
   const summary = {
      mode: "local" as const,
      counts: {
         bound: 0,
         awaiting_build: 1,
         not_buildable: 0,
         refused: 1,
         failed: 0,
      },
      items: [
         {
            name: "orders",
            kind: "materialize" as const,
            sourceID: "orders@orders.malloy",
            modelPath: "orders.malloy",
            tier: "database" as const,
            mode: "local" as const,
            state: "awaiting_build" as const,
            serves: "after_build" as const,
         },
         {
            name: "by_region",
            kind: "view" as const,
            source: "orders",
            sourceID: "orders__by_region__view@x.malloy",
            modelPath: "orders.malloy",
            tier: "database" as const,
            mode: "local" as const,
            state: "refused" as const,
            serves: "not_judged" as const,
            reason: "reads_given",
         },
         {
            name: "recent",
            kind: "materialize" as const,
            sourceID: "recent@orders.malloy",
            modelPath: "orders.malloy",
            tier: "database" as const,
            mode: "local" as const,
            state: "refused" as const,
            serves: "extract" as const,
            reason: "extract_reader_stored",
         },
      ],
   };

   it("prints one note per item, at its model, that never fails the check", () => {
      const cwd = path.join(path.sep, "repo");
      const notes = materializationNotes(
         "e",
         "p",
         summary,
         path.join(cwd, "pkgs", "p"),
         cwd,
      );
      // Relative to the cwd in the platform's own separators, as every
      // finding's file is (displayPath).
      const file = path.join("pkgs", "p", "orders.malloy");
      expect(notes.map(formatFinding)).toEqual([
         `${file}: note: materialize orders (database): awaiting build; served from its table once built (materialization-summary) [e/p]`,
         `${file}: note: view orders -> by_region (database): refused; serving not judged, reason reads_given (materialization-summary) [e/p]`,
         `${file}: note: materialize recent (database): refused; answered from the extract it reads, reason extract_reader_stored (materialization-summary) [e/p]`,
      ]);
      // The annotation names it with / on every platform (githubAnnotation).
      expect(githubAnnotation(notes[0])).toStartWith(
         "::notice file=pkgs/p/orders.malloy,title=",
      );
      expect(
         checkExitCode(report({ findings: notes }), { failOnWarnings: true }),
      ).toBe(0);
   });

   it("annotates at most MAX_NOTE_ANNOTATIONS notes on GitHub, then says how many more", async () => {
      const many = Array.from({ length: MAX_NOTE_ANNOTATIONS + 3 }, (_, i) => ({
         ...summary.items[0],
         name: `t${i}`,
      }));
      const notes = materializationNotes(
         "e",
         "p",
         { ...summary, items: many },
         undefined,
         "/repo",
      );
      const written: string[] = [];
      const out = spyOn(process.stdout, "write").mockImplementation(((
         text: string,
         done?: () => void,
      ) => {
         written.push(text);
         done?.();
         return true;
      }) as never);
      const err = spyOn(process.stderr, "write").mockImplementation(((
         _text: string,
         done?: () => void,
      ) => {
         done?.();
         return true;
      }) as never);
      try {
         await printCheckReport(
            report({ findings: notes }),
            { failOnWarnings: false },
            true,
         );
      } finally {
         out.mockRestore();
         err.mockRestore();
      }
      const lines = written.join("").split("\n");
      expect(lines.filter((l) => l.startsWith("::notice file="))).toHaveLength(
         MAX_NOTE_ANNOTATIONS,
      );
      expect(lines).toContain(
         "::notice title=Malloy check::3 more materialization notes are in the log.",
      );
      expect(lines.filter((l) => l.includes(": note: "))).toHaveLength(
         MAX_NOTE_ANNOTATIONS + 3,
      );
   });
});
