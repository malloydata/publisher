// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * `work`, or what `late` answers once `ms` pass first: a value it returns,
 * or an error it throws. The one timer race every bounded read here runs;
 * each caller keeps its own meaning of late (a typed timeout error, a
 * sentinel, an abandoned read).
 *
 * The work is never cancelled: a caller that must cancel it does so in
 * `late`, or waits for it to settle. Its late outcome is ignored, a
 * rejection included. The timer is cleared once either settles; `unref`
 * keeps it from holding the process open.
 */
export function within<T, L>(
   work: Promise<T>,
   ms: number,
   late: () => L,
   options: { unref?: boolean } = {},
): Promise<T | L> {
   work.catch(() => undefined);
   let timer: ReturnType<typeof setTimeout> | undefined;
   const timedOut = new Promise<L>((resolve, reject) => {
      timer = setTimeout(() => {
         try {
            resolve(late());
         } catch (err) {
            reject(err);
         }
      }, ms);
      if (options.unref) timer.unref?.();
   });
   return Promise.race([work, timedOut]).finally(() => clearTimeout(timer));
}
