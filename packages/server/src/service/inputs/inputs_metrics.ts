// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Metrics of the binding check and the refusal provider (docs/inputs.md,
 * §4 and §5).
 */

import {
   lazyCounter,
   lazyHistogram,
   lazyInstrument,
   publisherMeter,
} from "../../telemetry";

const sourceRefused = lazyCounter(
   "publisher_source_refused_total",
   "Queries answered 409 SOURCE_REFUSED: they read a source refused because an " +
      "input it reads fails its binding check. Label: queryClass, the query's class " +
      "as its caller set it ('unknown' when it set none).",
);

/** Record a query answered `SOURCE_REFUSED`. */
export function recordSourceRefused(queryClass: string | undefined): void {
   sourceRefused().add(1, { queryClass: queryClass ?? "unknown" });
}

const checkDuration = lazyHistogram(
   "publisher_input_check_duration_seconds",
   "How long a binding check took, from its first read to its findings. Label: " +
      "trigger ('load': one a load waits for, a publish's; 'recheck': any " +
      "other, the background check after a load included).",
   { unit: "s" },
);

/** Record one binding check's duration. */
export function recordInputCheckDuration(
   trigger: "load" | "recheck",
   seconds: number,
): void {
   checkDuration().record(seconds, { trigger });
}

const checkIncomplete = lazyCounter(
   "publisher_input_check_incomplete_total",
   "Inputs a binding check could not fully read by its deadline, or whose " +
      "read failed without saying the table is gone or not permitted " +
      "(load-check-incomplete); each kept the verdict it had.",
);

/** Record `count` inputs whose check did not finish. */
export function recordInputCheckIncomplete(count: number): void {
   if (count > 0) checkIncomplete().add(count);
}

/** Where the refused-handles gauge reads its count, set once by the store. */
let refusedHandles: () => number = () => 0;

const refusedHandlesGauge = lazyInstrument(() => {
   const gauge = publisherMeter().createObservableGauge(
      "publisher_input_refused_handles",
      {
         description:
            "Inputs of the loaded published versions bound to the refusal provider: " +
            "their binding check fails, so the sources that read them answer " +
            "SOURCE_REFUSED.",
      },
   );
   gauge.addCallback((observation) => {
      try {
         observation.observe(refusedHandles());
      } catch {
         observation.observe(-1);
      }
   });
   return gauge;
});

/** Read the refused-handles gauge from `count`, observed per scrape. */
export function observeRefusedHandles(count: () => number): void {
   refusedHandles = count;
   refusedHandlesGauge();
}
