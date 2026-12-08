// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Characterization of the gate-note walk over compiled IR: whether a gate is
 * beneath a definition, which routes the gates take, and whether every gate
 * is reachable without crossing a join. These three answers decide freeze
 * and refusal verdicts, so each fixture pins all three together.
 */

import { describe, expect, it } from "bun:test";
import {
   gateRoutesOf,
   irCarriesAGate,
   isAuthorizeAttributedToEntryPoint,
} from "./materialization_eligibility";

const lock = () => ({ text: "#(authorize) $USER_ROLE = 'admin'\n" });
const rowFilter = () => ({ text: "#(access_filter) region = $REGION\n" });

function nested(depth: number, leaf: unknown): unknown {
   let node: unknown = leaf;
   for (let i = 0; i < depth; i++) node = { fields: [node] };
   return node;
}

const shared = lock();
const cyclic: Record<string, unknown> = { blockNotes: [rowFilter()] };
cyclic.self = cyclic;

interface Row {
   name: string;
   def: unknown;
   gated: boolean;
   routes: string[];
   attributed: boolean;
}

const ROWS: Row[] = [
   {
      name: "no notes",
      def: { fields: [] },
      gated: false,
      routes: [],
      attributed: true,
   },
   {
      name: "a non-gate note",
      def: { blockNotes: [{ text: "# label='x'\n" }], notes: ["#(doc) hi\n"] },
      gated: false,
      routes: [],
      attributed: true,
   },
   {
      name: "own lock in blockNotes",
      def: { blockNotes: [lock()] },
      gated: true,
      routes: ["authorize"],
      attributed: true,
   },
   {
      name: "own row filter in notes",
      def: { notes: [rowFilter()] },
      gated: true,
      routes: ["access_filter"],
      attributed: true,
   },
   {
      name: "a string gate note is a gate but never attributed by identity",
      def: { notes: ["#(authorize) $R = 'a'\n"] },
      gated: true,
      routes: ["authorize"],
      attributed: true,
   },
   {
      name: "both kinds",
      def: { blockNotes: [lock()], fields: [{ notes: [rowFilter()] }] },
      gated: true,
      routes: ["authorize", "access_filter"],
      attributed: true,
   },
   {
      name: "a gate only beneath a join",
      def: { fields: [{ join: "one", blockNotes: [rowFilter()] }] },
      gated: true,
      routes: ["access_filter"],
      attributed: false,
   },
   {
      name: "a gate reached both through a join and directly",
      def: {
         blockNotes: [shared],
         fields: [{ join: "many", blockNotes: [shared] }],
      },
      gated: true,
      routes: ["authorize"],
      attributed: true,
   },
   {
      name: "a malformed gate (empty body) reads as a lock",
      def: { blockNotes: [{ text: "#(access_filter)\n" }] },
      gated: true,
      routes: ["authorize"],
      attributed: true,
   },
   {
      name: "a cycle",
      def: cyclic,
      gated: true,
      routes: ["access_filter"],
      attributed: true,
   },
   {
      name: "past the depth limit with no gate fails closed",
      def: nested(400, { fields: [] }),
      gated: true,
      routes: ["authorize"],
      attributed: false,
   },
   {
      name: "past the depth limit keeps the routes seen before it",
      def: { blockNotes: [rowFilter()], fields: [nested(400, {})] },
      gated: true,
      routes: ["access_filter", "authorize"],
      attributed: false,
   },
   {
      name: "a gate just inside the depth limit",
      def: nested(95, { blockNotes: [rowFilter()] }),
      gated: true,
      routes: ["access_filter"],
      attributed: true,
   },
];

describe("gate-note walk", () => {
   for (const row of ROWS) {
      it(row.name, () => {
         expect(irCarriesAGate(row.def)).toBe(row.gated);
         expect([...gateRoutesOf({ _sourceDef: row.def })].sort()).toEqual(
            [...row.routes].sort(),
         );
         expect(
            isAuthorizeAttributedToEntryPoint({ _sourceDef: row.def }),
         ).toBe(row.attributed);
      });
   }
});
