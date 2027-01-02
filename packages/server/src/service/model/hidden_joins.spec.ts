// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { describe, expect, it } from "bun:test";
import { compileModelFiles } from "../../test_helpers/get_context_join_fixture";
import { parseSourceID } from "../core/source_identity";
import type { Package } from "../package/package";
import {
   copiedFromHidden,
   hiddenJoinOn,
   infoWithoutHiddenTargets,
   joinTargetIds,
   joinTreesOf,
} from "./hidden_joins";

/** Hides the sources of these names. */
const hiding =
   (...names: string[]) =>
   (id: string) =>
      names.includes(parseSourceID(id)?.name ?? "");

async function modelOf(text: string, others: Record<string, string> = {}) {
   const { pkg } = await compileModelFiles({ "m.malloy": text, ...others });
   const model = (pkg as Package).getModel("m.malloy")!;
   const contents = model.getModelDef()!.contents as Record<string, unknown>;
   const treeOf = joinTreesOf(contents);
   return { model, contents, tree: (name: string) => treeOf(contents[name]) };
}

const TARGET = `
#(doc) Target words.
source: tgt is duckdb.sql("select 1 as id, 'x' as m") extend {
  #(doc) Field words.
  dimension: fld is concat(m, 'SECRET')
}
`;

describe("the sources a join points at", () => {
   it("are, for one written in the join, what it is made from", async () => {
      const { contents } = await modelOf(`##! experimental.composite_sources
${TARGET}
source: other is duckdb.sql("select 1 as id, 'x' as m, 2 as n")
source: v is duckdb.sql("select 1 as id") extend {
  join_one: plain is tgt on plain.id = id
  join_one: extended is tgt extend { dimension: q is 1 } on extended.id = id
  join_one: queried is tgt -> { select: id } on queried.id = id
  join_one: composed is compose(tgt, other) on composed.id = id
  join_one: raw is duckdb.sql("select 1 as id") on raw.id = id
}
`);
      const { fields } = contents.v as { fields: { as?: string }[] };
      const named = (alias: string) =>
         joinTargetIds(fields.find(({ as }) => as === alias)).map(
            (id) => parseSourceID(id)?.name,
         );
      expect(named("plain")).toEqual(["tgt"]);
      expect(named("extended")).toEqual(["tgt"]);
      expect(named("queried")).toEqual(["tgt"]);
      expect(named("composed")).toEqual(["tgt", "other"]);
      expect(named("raw")).toEqual([]);
   });

   it("are a bare name, which no source has for an identity, when that is all a join holds", () => {
      const ids = joinTargetIds({ join: "one", query: { structRef: "tgt" } });
      expect(ids).toEqual(["tgt"]);
      expect(parseSourceID(ids[0])).toBeUndefined();
   });
});

describe("the lines written on a join", () => {
   const notesOn = async (
      text: string,
      source: string,
      path: string,
      others?: Record<string, string>,
   ) => {
      const { tree } = await modelOf(text, others);
      return hiddenJoinOn(tree(source), path, hiding("tgt"))?.join.notes;
   };
   const joining = (name: string, note = "") =>
      `source: ${name} is duckdb.sql("select 1 as id") extend {\n${note}  join_one: j is tgt on j.id = id\n}\n`;

   it("are told from those it copied, in one file", async () => {
      const text = TARGET + joining("v") + joining("w", "  #(doc) Mine.\n");
      expect(await notesOn(text, "v", "j")).toEqual([]);
      expect(await notesOn(text, "w", "j")).toEqual(["#(doc) Mine.\n"]);
   });

   it("are told from those it copied, across files and in a source built on the joining one", async () => {
      const text = `import "b.malloy"\nsource: more is w extend { dimension: q is 1 }\nsource: most is v extend { dimension: q is 1 }\n`;
      const others = {
         "t.malloy": TARGET,
         "b.malloy":
            'import "t.malloy"\n' +
            joining("v") +
            joining("w", "  #(doc) Mine.\n"),
      };
      expect(await notesOn(text, "more", "j", others)).toEqual([
         "#(doc) Mine.\n",
      ]);
      expect(await notesOn(text, "most", "j", others)).toEqual([]);
   });
});

describe("the path to a hidden join", () => {
   it("is followed through other joins and a quoted alias that holds a dot", async () => {
      const { tree } = await modelOf(`${TARGET}
source: mid is duckdb.sql("select 1 as id") extend {
  join_one: \`a.b\` is tgt on \`a.b\`.id = id
}
source: v is duckdb.sql("select 1 as id") extend {
  join_one: mid is mid on mid.id = id
}
`);
      const on = (path: string) =>
         hiddenJoinOn(tree("v"), path, hiding("tgt"))?.last;
      expect(on("mid")).toBeUndefined();
      expect(on("mid.id")).toBeUndefined();
      expect(on("mid.a.b")).toBe(true);
      expect(on("mid.`a.b`.fld")).toBe(false);
   });
});

describe("what the compiler copies from a joined field", () => {
   const MODEL = `${TARGET}
source: v is duckdb.sql("select 1 as id") extend {
  join_one: j is tgt on j.id = id
  #(doc) Own words.
  dimension: own is 'x'
  view: w is {
    group_by:
      j.fld
      own
      #(doc) Written here.
      again is j.id
    nest: n is { group_by: j.fld }
  }
  view: star is { select: j.* }
  view: staged is { group_by: j.fld } -> { select: fld }
}
source: returned is v -> w
source: renamed is returned extend { rename: f2 is fld }
source: joins_it is duckdb.sql("select 1 as id") extend {
  join_one: r is returned on true
}
`;

   it("is found on the outputs of a view and the fields of a query, however it gets there", async () => {
      const { tree } = await modelOf(MODEL);
      const left = (source: string, path: string) =>
         copiedFromHidden(tree(source), path, hiding("tgt"))?.lines;
      for (const [source, path] of [
         ["v", "w.fld"],
         ["v", "w.n.fld"],
         ["v", "star.fld"],
         ["v", "staged.fld"],
         ["returned", "fld"],
         ["returned", "n.fld"],
         ["renamed", "f2"],
         ["joins_it", "r.fld"],
      ]) {
         expect([source, path, left(source, path)]).toEqual([source, path, []]);
      }
      expect(left("v", "w.own")).toBeUndefined();
      expect(left("v", "w.again")).toBeUndefined();
      expect(left("returned", "own")).toBeUndefined();
   });

   it("is told from a doc the author wrote on the field itself, in the same words too", async () => {
      const { model, tree } = await modelOf(`${TARGET}
source: v is duckdb.sql("select 1 as id") extend {
  join_one: j is tgt on j.id = id
  #(doc) Field words.
  view: w is {
    group_by:
      #(doc) Field words.
      j.fld
      #(doc) Other words.
      j.m
  }
}
source: returned is v -> w
source: redeclared is v extend {
  #(doc) Field words.
  dimension: mine is j.fld
}
`);
      const told = (source: string) => {
         const info = model.getSourceInfos()!.find((i) => i.name === source)!;
         return JSON.stringify(
            infoWithoutHiddenTargets(info, tree(source), hiding("tgt")),
         );
      };
      const times = (source: string, words: string) =>
         told(source).split(words).length - 1;
      // The view's own and the output's own; not the one of `tgt`.
      expect(times("v", "Field words.")).toBe(2);
      expect(times("v", "Other words.")).toBe(1);
      expect(times("returned", "Field words.")).toBe(1);
      expect(times("returned", "Other words.")).toBe(1);
      expect(times("redeclared", "Field words.")).toBe(3);
      expect(
         copiedFromHidden(tree("returned"), "fld", hiding("tgt"))?.lines,
      ).toEqual(["#(doc) Field words.\n"]);
   });

   it("is followed through each stage of a view, and through a field defined as another", async () => {
      const { model, tree } = await modelOf(`${TARGET}
source: v is duckdb.sql("select 1 as id") extend {
  join_one: j is tgt on j.id = id
  view: staged is { group_by: j.fld } -> { aggregate: c is count() }
}
source: made is v -> { group_by: j.fld; nest: n is { group_by: j.fld } } extend {
  dimension: a is fld
  dimension: b is a
  dimension: c is n.fld
  #(doc) Own words.
  dimension: d is fld
}
source: far is duckdb.sql("select 1 as id") extend {
  join_one: k is made on k.fld = 'x'
  dimension: e is k.b
}
`);
      const info = model.getSourceInfos()!.find(({ name }) => name === "v")!;
      expect(JSON.stringify(info)).toContain("SECRET");
      const told = JSON.stringify(
         infoWithoutHiddenTargets(info, tree("v"), hiding("tgt")),
      );
      expect(told).not.toMatch(/SECRET|words/);
      const cut = (source: string, path: string, name = "tgt") =>
         copiedFromHidden(tree(source), path, hiding(name));
      for (const name of ["a", "b", "c"]) {
         expect(cut("made", name)).toMatchObject({ lines: [], lent: [] });
      }
      expect(cut("made", "d")?.lines).toEqual(["#(doc) Own words.\n"]);
      expect(cut("far", "e")).toMatchObject({ lines: [], lent: [] });
      expect(cut("made", "a", "other")).toBeUndefined();
   });

   it("is nothing when the joined source is shown", async () => {
      const { tree } = await modelOf(MODEL);
      expect(
         copiedFromHidden(tree("v"), "w.fld", hiding("other")),
      ).toBeUndefined();
   });

   it("is left out of a source's info, and nothing else is", async () => {
      const { model, tree } = await modelOf(MODEL);
      for (const info of model.getSourceInfos()!) {
         if (info.name === "tgt") continue;
         const cut = infoWithoutHiddenTargets(
            info,
            tree(info.name),
            hiding("tgt"),
         );
         const text = JSON.stringify(cut);
         expect(text).not.toContain("Field words.");
         expect(text).not.toContain("Target words.");
         expect(text).not.toContain("SECRET");
         const count = (what: string) =>
            text.split(what).length -
            1 -
            JSON.stringify(info).split(what).length +
            1;
         expect(count("Own words.")).toBe(0);
         expect(count("Written here.")).toBe(0);
         expect(
            infoWithoutHiddenTargets(info, tree(info.name), () => false),
         ).toBe(info);
      }
   });
});
