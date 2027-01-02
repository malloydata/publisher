// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * The judge's last verdict on each input. Every query and every `/status` poll
 * asks how inputs stand, and to compare all the columns of each again costs
 * more than all the rest of a poll.
 *
 * Nothing tells this of a change, and nothing has to: a verdict is kept under
 * all that it was worked out from, and a check's result is a new observation.
 * It goes when the observation or the contract is dropped.
 */

import type { ContractRelease, InputContract } from "./contract";
import { type ConnectionNow, judge, type Observation } from "./judge";

type Verdict = ReturnType<typeof judge>;
type Settings = Exclude<ConnectionNow, { removed: true }>;

interface Kept {
   now: Settings;
   /** By the release that captured the contract. Versions of two may share one. */
   verdicts: Map<string, Verdict>;
}

export class KeptVerdicts {
   private readonly kept = new WeakMap<
      Observation,
      WeakMap<InputContract, Kept>
   >();

   /** What {@link judge} says of the same. */
   of(
      input: InputContract,
      seen: Observation | undefined,
      now: Settings,
      capturedBy: ContractRelease | undefined,
   ): Verdict {
      // Nothing to compare the contract with.
      if (!seen) return judge(input, seen, now, capturedBy);
      let ofSeen = this.kept.get(seen);
      if (!ofSeen) this.kept.set(seen, (ofSeen = new WeakMap()));
      let kept = ofSeen.get(input);
      if (!kept || !isSame(kept.now, now)) {
         ofSeen.set(input, (kept = { now, verdicts: new Map() }));
      }
      const release = JSON.stringify(capturedBy) ?? "";
      let verdict = kept.verdicts.get(release);
      if (!verdict) {
         verdict = judge(input, seen, now, capturedBy);
         kept.verdicts.set(release, verdict);
      }
      return verdict;
   }
}

const isSame = (a: Settings, b: Settings): boolean =>
   a.identity === b.identity &&
   a.dialect === b.dialect &&
   a.readerVersion === b.readerVersion;
