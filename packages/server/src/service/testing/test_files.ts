// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The skip rule (testing design, open question 4). A package's test files
 * (`*.test.malloy`) and its `tests/` directory are not part of what it
 * serves: a load compiles neither, lists neither, and never takes a fixture
 * file for a database. So a test broken by a model change fails the test run
 * and CI, never the package's load, and a fixture never shows up in
 * discovery or `search_database_schema`.
 *
 * A test run (`--check --check-tests`) loads the test models too: it is the
 * one load that runs them. Fixture files stay out of every load; the runner
 * reads them itself.
 */

import { settings } from "../../settings";

/** The directory, at the package root, that holds fixtures and expectations. */
export const TESTS_DIRECTORY = "tests";

/** A test file's suffix. */
export const TEST_FILE_SUFFIX = ".test.malloy";

/** Whether a package-relative path (with `/`) is under the `tests/` directory. */
export function isUnderTestsDirectory(relative: string): boolean {
   return (
      relative === TESTS_DIRECTORY || relative.startsWith(`${TESTS_DIRECTORY}/`)
   );
}

/** Whether a package-relative path (with `/`) is a test file or under `tests/`. */
export function isTestPath(relative: string): boolean {
   return (
      relative.endsWith(TEST_FILE_SUFFIX) || isUnderTestsDirectory(relative)
   );
}

/**
 * A model's annotation findings less the `#(test)` ones, when the model is
 * under the package's `tests/` directory: those are the test run's to
 * report, as a `*.test.malloy` file's are (annotation_near_miss.ts), so a
 * malformed test note there never fails the load its sibling tests run in.
 * Every consumer of a model's load findings applies it: the worker's load
 * refusal, the build planner and `Model.annotationNearMisses`.
 */
export function withoutTestRunFindings<T extends { route: string }>(
   modelPath: string,
   findings: readonly T[],
): readonly T[] {
   return isUnderTestsDirectory(modelPath.split("\\").join("/"))
      ? findings.filter((f) => f.route !== "test")
      : findings;
}

/** Whether this process is a test run, which loads test models. */
export function loadsTestModels(): boolean {
   try {
      return settings.get("check") && settings.get("checkTests");
   } catch {
      // No settings installed (a unit test's bare worker): not a test run.
      return false;
   }
}

/**
 * Whether a load compiles the model at `relative`: every model, except a test
 * model outside a test run.
 */
export function loadsModelPath(relative: string): boolean {
   return !isTestPath(relative) || loadsTestModels();
}

/**
 * Whether a note's document URL is a test file (`…/x.test.malloy`). Judged by
 * the suffix alone: the URL is absolute, so a `tests/` in it may be any
 * folder above the package. A model under the package's own `tests/` is
 * judged by its package-relative path instead (Model.annotationNearMisses).
 */
export function isTestFileUrl(url: string | undefined): boolean {
   return url !== undefined && url.endsWith(TEST_FILE_SUFFIX);
}
