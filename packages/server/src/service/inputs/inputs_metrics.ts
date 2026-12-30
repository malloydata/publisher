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
      "input it reads fails its binding check, or one that must not be answered " +
      "live while no stored table serves it, also when none can ever be built. Label: queryClass, the query's class " +
      "as its caller set it ('unknown' when it set none).",
);

/** Record a query answered `SOURCE_REFUSED`. */
export function recordSourceRefused(queryClass: string | undefined): void {
   sourceRefused().add(1, { queryClass: queryClass ?? "unknown" });
}

const checkDuration = lazyHistogram(
   "publisher_input_check_duration_seconds",
   "How long a check of one connection's inputs took, from its start until " +
      "what it read was recorded. Label: trigger, always 'recheck': what a " +
      "publish reads to capture its inputs is no check of its own.",
   { unit: "s" },
);

/** Record how long one check took. */
export function recordInputCheckDuration(seconds: number): void {
   checkDuration().record(seconds, { trigger: "recheck" });
}

const checkWait = lazyHistogram(
   "publisher_input_check_wait_seconds",
   "Each wait of a query of a published version for its inputs' check before " +
      "it ran, while it held its query slot: about 0 where no check had to come " +
      "first, 5 seconds at most. Label: outcome ('permitted', 'refused', " +
      "'pending': answered 503, or 'left': its caller went away or its time was up).",
   { unit: "s" },
);

/** Record how long a query waited for its permit to run, and what came of it. */
export function recordInputCheckWait(
   outcome: "permitted" | "refused" | "pending" | "left",
   seconds: number,
): void {
   checkWait().record(seconds, { outcome });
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
