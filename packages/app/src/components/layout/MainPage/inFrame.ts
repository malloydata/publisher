// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Whether the Console is drawn inside a frame (a presenter page that frames
 * Console pages, say). Reading `top` from a cross-origin frame can throw; a
 * page that cannot read it is framed.
 */
export function inFrame(
   win: { readonly self: unknown; readonly top: unknown } = window,
): boolean {
   try {
      return win.self !== win.top;
   } catch {
      return true;
   }
}
