// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** What a run's record lists of the files and the sources that it went without. */

import { expect, it } from "bun:test";
import { compileURL } from "../../core/compile_root";
import { omittedInRun } from "./omitted_in_run";

const at = (file: string) => compileURL(file).href;
const refused = (file: string) =>
   ["", ".persist-view.malloy", ".preaggregate.malloy"].map((suffix) => ({
      file: `${at(file)}${suffix}`,
      reason: "model_refused",
   }));

it("lists nothing where nothing was left out", () => {
   expect(omittedInRun([], null)).toEqual({});
   expect(omittedInRun([], { omittedFiles: [], omittedSources: [] })).toEqual(
      {},
   );
});

it("lists each model file once, by its path in the package, and not one that declares no stored table", () => {
   expect(
      omittedInRun(
         [
            {
               path: "models/b.malloy",
               why: "no such field",
               doesNotCompile: true,
               canRetry: false,
            },
            {
               path: "a.malloy",
               why: "gone",
               doesNotCompile: false,
               canRetry: true,
            },
         ],
         {
            omittedFiles: [
               ...refused("a.malloy"),
               ...refused("models/b.malloy"),
               ...refused("report.malloy"),
            ],
         },
      ),
   ).toEqual({
      omittedFiles: [
         { file: "a.malloy", reason: "model_refused", retryable: true },
         { file: "models/b.malloy", reason: "model_refused", retryable: false },
      ],
   });
});

it("lists what the plan lost of a file that compiles, by name where it is known", () => {
   expect(
      omittedInRun([], {
         omittedFiles: [
            {
               file: `${at("a.malloy")}.preaggregate.malloy`,
               reason: "rollup_companion_failed",
            },
         ],
         omittedSources: [
            {
               sourceID: `one@${at("a.malloy")}`,
               reason: "upstream_check_incomplete",
            },
            { sourceID: `two@${at("a.malloy")}`, reason: "unkeyable" },
         ],
      }),
   ).toEqual({
      omittedFiles: [{ file: "a.malloy", reason: "rollup_companion_failed" }],
      omittedSources: [
         {
            sourceID: "one@a.malloy",
            reason: "upstream_check_incomplete",
            retryable: true,
         },
         { sourceID: "two@a.malloy", reason: "unkeyable" },
      ],
   });
});
