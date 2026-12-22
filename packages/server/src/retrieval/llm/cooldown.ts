// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/** A call refused because the provider failed repeatedly a moment ago. */
export class ProviderCooldownError extends Error {
   constructor(
      readonly provider: string,
      readonly retryInMs: number,
   ) {
      super(
         `${provider} is cooling down after repeated failures; retrying in ${Math.ceil(retryInMs / 1000)}s`,
      );
      this.name = "ProviderCooldownError";
   }
}

/**
 * After `threshold` failed calls in a row, refuse further calls for
 * `windowMs` so a down or misconfigured endpoint costs a few timeouts, not
 * one per entity. A success resets the count. The same idea as the
 * per-package cooldown the embedding index keeps, for chat calls.
 *
 * The count and the window belong to the credential the calls failed under
 * (`credential`, a digest): a call under another one is let through, and its
 * failures are counted from zero.
 */
export class FailureCooldown {
   private consecutive = 0;
   private until = 0;
   private failedWith: string | undefined;

   constructor(
      private readonly provider: string,
      private readonly threshold = 3,
      private readonly windowMs = 60_000,
      private readonly now: () => number = Date.now,
      private readonly credential: () => string = () => "",
   ) {}

   /**
    * Throws {@link ProviderCooldownError} while the window is open. Returns
    * the credential the call starts under, for {@link failure}.
    */
   check(): string {
      const credential = this.credential();
      const left = this.until - this.now();
      if (left > 0 && credential === this.failedWith) {
         throw new ProviderCooldownError(this.provider, left);
      }
      return credential;
   }

   success(): void {
      this.consecutive = 0;
   }

   /** `credential` is what {@link check} returned when the call started. */
   failure(credential = ""): void {
      if (credential !== this.failedWith) {
         this.failedWith = credential;
         this.consecutive = 0;
         this.until = 0;
      }
      this.consecutive++;
      if (this.consecutive >= this.threshold) {
         this.until = this.now() + this.windowMs;
         this.consecutive = 0;
      }
   }
}
