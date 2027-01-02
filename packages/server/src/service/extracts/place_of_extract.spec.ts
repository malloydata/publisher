// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it } from "bun:test";
import { isPlaceOfExtract } from "./extract_scan";

it.each<[asked: string, held: string, isExtracts: boolean]>([
   ["orders", '"extract target".orders', true],
   ["lake.main.Orders", '"extract target".orders', true],
   ["orders", "credible.main.orders__x0123456789abcdef", true],
   // Of another target, or asked for in a schema that has none.
   ["orders", '"extract target".customers', false],
   ["d.orders", '"extract target".orders', false],
   ["orders", 'lake."extract target".orders', false],
   ["orders", "lake.main.extract target", false],
   ["orders", "orders", false],
])("says of %s at %s whether it is an extract's: %s", (asked, held, is) => {
   expect(isPlaceOfExtract("lake", asked, held)).toBe(is);
});
