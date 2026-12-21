// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterEach, beforeEach, describe, expect, it } from "bun:test";
import {
   BYPASS_AUTHORIZE_HEADER,
   BYPASS_AUTHORIZE_PREVIOUS_SECRET_ENV,
   BYPASS_AUTHORIZE_SECRET_ENV,
   readBypassAuthorize,
} from "./authorize_bypass_header";
import { installSettings, withSettings } from "../test_helpers/settings_env";

const withHeaders = (
   headers: Record<string, string | string[] | undefined>,
) => ({
   headers,
});

const SECRET = "s3cret-bypass-value";

describe("readBypassAuthorize", () => {
   describe("with a secret configured", () => {
      let restore: () => void;

      beforeEach(() => {
         restore = installSettings({
            env: { [BYPASS_AUTHORIZE_SECRET_ENV]: SECRET },
         }).restore;
      });

      afterEach(() => restore());

      it("grants the bypass when the header presents the secret", () => {
         expect(
            readBypassAuthorize(
               withHeaders({ [BYPASS_AUTHORIZE_HEADER]: SECRET }),
            ),
         ).toBe(true);
      });

      it("returns undefined when the header is absent", () => {
         expect(readBypassAuthorize(withHeaders({}))).toBeUndefined();
      });

      // `"true"` is the value that used to be sufficient on its own. It must
      // now read as just another wrong secret.
      it.each(["true", " True ", "false", "1", "yes", "", "TRUEISH"])(
         "returns undefined for the non-secret value %p",
         (value) => {
            expect(
               readBypassAuthorize(
                  withHeaders({ [BYPASS_AUTHORIZE_HEADER]: value }),
               ),
            ).toBeUndefined();
         },
      );

      // A secret is an exact value; a padded variant is not it.
      it("returns undefined for the secret with surrounding whitespace", () => {
         expect(
            readBypassAuthorize(
               withHeaders({ [BYPASS_AUTHORIZE_HEADER]: ` ${SECRET} ` }),
            ),
         ).toBeUndefined();
      });

      // Guards the hash-then-compare: a differing length must deny rather than
      // throw out of `timingSafeEqual`.
      it.each([`${SECRET}x`, SECRET.slice(0, -1)])(
         "returns undefined for the wrong-length value %p without throwing",
         (value) => {
            expect(
               readBypassAuthorize(
                  withHeaders({ [BYPASS_AUTHORIZE_HEADER]: value }),
               ),
            ).toBeUndefined();
         },
      );

      // What Node actually does with a duplicated custom header: joins the
      // values into one comma-separated string, which cannot equal the secret.
      // (The array arm below is reachable only for set-cookie, but the type
      // allows it, so pin it too rather than leave a shape unhandled.)
      it("returns undefined for a duplicated header, as Node joins it", () => {
         expect(
            readBypassAuthorize(
               withHeaders({
                  [BYPASS_AUTHORIZE_HEADER]: `${SECRET}, ${SECRET}`,
               }),
            ),
         ).toBeUndefined();
      });

      it("returns undefined for an array-valued header", () => {
         expect(
            readBypassAuthorize(
               withHeaders({ [BYPASS_AUTHORIZE_HEADER]: [SECRET, SECRET] }),
            ),
         ).toBeUndefined();
      });

      // THE safety pin for the whole header design. If this ever returns true,
      // a gate-disabling control is settable from the router's public
      // QueryRequest body, which is the `bypassFilters` mistake repeated on
      // #(authorize).
      it("ignores a bypassAuthorize field on the request body", () => {
         const req = {
            headers: {},
            body: { bypassAuthorize: true },
         };
         expect(readBypassAuthorize(req)).toBeUndefined();
      });
   });

   // A rotation: callers holding either secret are admitted until the previous
   // one is unset, so callers and servers never have to change at once.
   describe("with a previous secret configured", () => {
      const PREVIOUS = "previous-bypass-value";
      let restore: () => void;

      beforeEach(() => {
         restore = installSettings({
            env: {
               [BYPASS_AUTHORIZE_SECRET_ENV]: SECRET,
               [BYPASS_AUTHORIZE_PREVIOUS_SECRET_ENV]: PREVIOUS,
            },
         }).restore;
      });

      afterEach(() => restore());

      it.each([SECRET, PREVIOUS])("grants the bypass for %p", (value) => {
         expect(
            readBypassAuthorize(
               withHeaders({ [BYPASS_AUTHORIZE_HEADER]: value }),
            ),
         ).toBe(true);
      });

      it.each(["true", `${PREVIOUS} `, `${SECRET}, ${PREVIOUS}`])(
         "returns undefined for %p",
         (value) => {
            expect(
               readBypassAuthorize(
                  withHeaders({ [BYPASS_AUTHORIZE_HEADER]: value }),
               ),
            ).toBeUndefined();
         },
      );
   });

   // Fail-closed. With no secret configured the bypass is unavailable, so even
   // a caller that guesses the old `"true"` opt-in is refused.
   describe("with no secret configured", () => {
      it.each([undefined, "", "   "])(
         "refuses the bypass when the secret env is %p",
         (configured) => {
            withSettings(
               {
                  env:
                     configured === undefined
                        ? {}
                        : { [BYPASS_AUTHORIZE_SECRET_ENV]: configured },
               },
               () => {
                  expect(
                     readBypassAuthorize(
                        withHeaders({ [BYPASS_AUTHORIZE_HEADER]: "true" }),
                     ),
                  ).toBeUndefined();
                  expect(
                     readBypassAuthorize(
                        withHeaders({ [BYPASS_AUTHORIZE_HEADER]: SECRET }),
                     ),
                  ).toBeUndefined();
               },
            );
         },
      );
   });
});
