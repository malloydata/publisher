// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { expect, it } from "bun:test";
import { contractFileHash, contractFileOf } from "./contract_file";
import { sha256Hex } from "./digest";

it("a contract's file holds it word for word, and its hash is of the bytes", () => {
   const { file, hash } = contractFileOf('{ "b": 1, "a": "é" }');
   expect(file).toBe('{"schema":{ "b": 1, "a": "é" }}');
   expect(hash).toBe(sha256Hex(file));
   // Equal content in other bytes is another file.
   expect(contractFileHash(JSON.stringify(JSON.parse(file)))).not.toBe(hash);
});
