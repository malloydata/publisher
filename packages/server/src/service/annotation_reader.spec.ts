// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { OWNED_RESULT_TAGS } from "./annotation_reader";
import { invalidFindingLines } from "./materialization/plan/load_gate_text";
import { describe, expect, it } from "bun:test";
import { Annotations } from "@malloydata/malloy";
import {
   codedLine,
   codesOfLines,
   deprecatedRouteCode,
   findingSeverity,
   isIndexFamilyNote,
   isIndexNote,
   isOnRoute,
   marksAgentHidden,
   MATERIALIZE_V2_ROUTES,
   publisherRouteOf,
   persistAnnotationFindings,
   payloadOfNote,
   payloadsOnRoute,
   persistUnparseableFinding,
   PUBLISHER_ROUTES,
   readRouteList,
   readRouteTag,
   RECOGNIZED_PERSIST_KEYS,
   routeOfNote,
   marksSecure,
   routeDeletesKey,
   sigilLineNames,
   sigilLineOpens,
   tagPayloadKeys,
   persistKeysRetiredFindings,
} from "./annotation_reader";
import { GENERATOR_KEYS } from "./materialization/plan/materialize_plan";

function annotationsOf(lines: string[]): Annotations {
   return new Annotations({
      notes: lines.map((text, line) => ({
         text,
         at: {
            url: "file:///m.malloy",
            range: {
               start: { line, character: 0 },
               end: { line, character: text.length },
            },
         },
      })),
   } as ConstructorParameters<typeof Annotations>[0]);
}

describe("routeOfNote and payloadOfNote", () => {
   it("routes bracketed, sigil and MOTLY notes as Malloy does", () => {
      expect(routeOfNote("#(doc) Orders")).toBe("doc");
      expect(routeOfNote("  #(authorize) org_id = $ORG")).toBe("authorize");
      expect(routeOfNote("#@ persist")).toBe("@");
      expect(routeOfNote("##! experimental.persistence")).toBe("!");
      expect(routeOfNote("# label=Orders")).toBe("");
   });

   it("says a malformed prefix declares nothing", () => {
      expect(routeOfNote('#(classification "x")')).toBeUndefined();
   });

   // Malloy calls a prefix glued to its payload malformed. Publisher's readers
   // have always read one on their routes, and a `#(carries)` that stopped
   // counting would fail its leak check open, so isOnRoute and payloadsOnRoute
   // keep reading them.
   it("reads a glued prefix on a Publisher route as that route, as the replaced regexes did", () => {
      expect(routeOfNote('#(carries)["phi.clinical"]')).toBeUndefined();
      expect(isOnRoute('#(carries)["phi.clinical"]', "carries")).toBe(true);
      expect(
         payloadsOnRoute(['#(carries)["phi.clinical"]'], "carries"),
      ).toEqual(['["phi.clinical"]']);
      expect(isOnRoute("#(secure)x", "secure")).toBe(true);
      expect(isOnRoute("#(index)values=all", "index")).toBe(true);
      expect(payloadsOnRoute(['#"Orders, one row'], '"')).toEqual([
         "Orders, one row",
      ]);
   });

   it("does not read a different route, or a route Publisher does not own", () => {
      // `#(index-v2)` is its own route; the old `\b` regex matched it by accident.
      expect(isOnRoute("#(index-v2) x", "index")).toBe(false);
      expect(isOnRoute("#(docs) x", "doc")).toBe(false);
      expect(isOnRoute("#(someone_else)x", "someone_else")).toBe(false);
   });

   it("reads a block note's payload like a line note's", () => {
      expect(payloadOfNote("#(doc) One line").trim()).toBe("One line");
      // A compiled block note, as annotations carry it: dedented, no closer.
      const block = "#|(doc)\nFirst\nSecond";
      expect(routeOfNote(block)).toBe("doc");
      expect(payloadOfNote(block)).toBe("First\nSecond");
   });

   it("collects the payloads on one route, in order", () => {
      expect(
         payloadsOnRoute(
            ["#(doc) a", "# label=x", "#(doc) b", "#(index)"],
            "doc",
         ).map((p) => p.trim()),
      ).toEqual(["a", "b"]);
   });
});

describe("the #@ route's keys", () => {
   it("recognizes exactly the persist keys Publisher read before the registry", () => {
      expect([...RECOGNIZED_PERSIST_KEYS].sort()).toEqual(
         [
            "persist",
            "name",
            "storage",
            "realization",
            "refresh",
            "watermark",
            "merge_key",
            "lookback",
            "freshness",
            "query_metadata",
            "partition",
            "sharing",
            "schedule",
         ].sort(),
      );
   });

   it("takes none of the retired pre-aggregation directive's keys", () => {
      for (const key of ["preaggregate", "grain", "namespace"]) {
         expect(PUBLISHER_ROUTES["@"]?.keys?.has(key)).toBe(false);
      }
   });

   it("leaves the camelCase queryMetadata key to the old-form check, top level or inside persist", () => {
      const { findings } = readRouteTag(
         annotationsOf([
            `#@ persist { queryMetadata.team="ops" } queryMetadata.tier="gold" query_metadata.region="us"`,
         ]),
         "@",
         RECOGNIZED_PERSIST_KEYS,
      );
      expect(findings).toEqual([]);
   });

   it("#12: finds an unknown key in a freshness group, and leaves persist { … } to persistKeysRetiredFindings", () => {
      const annotations = annotationsOf([
         `#@ persist { nmae="t" } freshness.windw="1h"`,
      ]);
      const { findings } = readRouteTag(
         annotations,
         "@",
         RECOGNIZED_PERSIST_KEYS,
      );
      expect(findings.map((f) => [f.code, f.outcome, f.message])).toEqual([
         [
            "persist-unknown-key",
            "malformed",
            "`freshness.windw=` is not a key `#@` reads, so it does nothing (did you mean `#(materialize) freshness.window=`? Publisher's keys are written on `#(materialize)`, in place of the `#@ persist` line)",
         ],
      ]);
      // On a view or a named query; on a source it is an old key form
      // (old_key_forms.ts).
      const nested = annotationsOf([`#@ persist { nmae="t" }`]);
      expect(
         persistKeysRetiredFindings(nested, "view").map((f) => [
            f.code,
            f.message,
         ]),
      ).toEqual([
         [
            "persist-unknown-key",
            "`nmae=` is not a key `#@ persist { … }` reads, so it does nothing (did you mean `#(materialize) name=`? Publisher's keys are written on `#(materialize)`, in place of the `#@ persist` line)",
         ],
      ]);
      expect(persistKeysRetiredFindings(nested, "source")).toEqual([]);
   });

   it("#12: never suggests the retiring storage= for an unknown key: it names #(extract) into=", () => {
      const messages = persistKeysRetiredFindings(
         annotationsOf([`#@ persist { storag="lake" }`]),
         "view",
      ).map((f) => f.message);
      expect(messages).toEqual([
         '`storag=` is not a key `#@ persist { … }` reads, so it does nothing (to copy the result into a managed database, write `#(extract) into="<connection>.<table>"` in place of the `#@ persist` line)',
      ]);
   });

   it("finds an unknown key and a retired one, both malformed, and nothing else", () => {
      const { tag, findings } = readRouteTag(
         annotationsOf([
            `#@ persist name="orders" merge_keys="id" schedule="0 * * * *"`,
         ]),
         "@",
      );
      expect(tag.text("name")).toBe("orders");
      expect(
         findings.map((f) => [f.code, f.outcome, f.message.split("`")[1]]),
      ).toEqual([
         ["persist-unknown-key", "malformed", "merge_keys="],
         ["persist-retired-key", "malformed", "schedule="],
      ]);
      expect(findings[1]?.rewrite).toContain("materialization.schedule");
   });
});

describe("a key named after an Object.prototype member", () => {
   it("is an unknown key, never a retired one, at the top level and inside persist", () => {
      const { findings } = readRouteTag(
         annotationsOf([
            `#@ persist name="orders" constructor="x" toString="y" { hasOwnProperty="z" }`,
         ]),
         "@",
         RECOGNIZED_PERSIST_KEYS,
      );
      expect(findings.map((f) => [f.code, f.message.split("`")[1]])).toEqual([
         ["persist-unknown-key", "constructor="],
         ["persist-unknown-key", "toString="],
      ]);
      expect(findings.every((f) => f.rewrite === undefined)).toBe(true);
   });

   it("is an unknown key on #(materialize)", () => {
      const { findings } = readRouteTag(
         annotationsOf([`#(materialize) constructor="x" toString="y"`]),
         "materialize",
      );
      expect(findings.map((f) => [f.code, f.outcome])).toEqual([
         ["materialize-unknown-key", "malformed"],
         ["materialize-unknown-key", "malformed"],
      ]);
   });
});

describe("the retired partition= key", () => {
   it("is malformed on #@ persist, with a rewrite that says to remove it", () => {
      const { findings } = readRouteTag(
         annotationsOf([`#@ persist name="orders" partition="day"`]),
         "@",
         RECOGNIZED_PERSIST_KEYS,
      );
      expect(findings.map((f) => [f.code, f.outcome])).toEqual([
         ["persist-retired-key", "malformed"],
      ]);
      expect(findings[0]?.rewrite).toMatch(
         /^remove it: partition= is not supported/,
      );
   });

   it("is malformed written inside the persist key on a view too", () => {
      const findings = persistKeysRetiredFindings(
         annotationsOf([`#@ persist { name="orders" partition="day" }`]),
         "view",
      );
      expect(findings.map((f) => [f.code, f.outcome, f.key, f.nested])).toEqual(
         [
            ["persist-retired-key", "malformed", "partition", true],
            ["persist-retired-key", "malformed", "name", undefined],
         ],
      );
   });

   it("is retired on #(materialize), not a key it accepts", () => {
      expect(PUBLISHER_ROUTES["materialize"]?.keys?.has("partition")).toBe(
         false,
      );
      expect(PUBLISHER_ROUTES["materialize"]?.retiredKeys?.partition).toMatch(
         /^remove it: partition= is not supported/,
      );
   });
});

describe("the materialization v2 routes", () => {
   it("registers #(materialize) with the keys its generator reads", () => {
      expect([...(PUBLISHER_ROUTES["materialize"]?.keys ?? [])].sort()).toEqual(
         [...GENERATOR_KEYS].sort(),
      );
   });

   it("registers #(rollup) with its keys: grain, storage, name and freshness", () => {
      expect(PUBLISHER_ROUTES.rollup).toMatchObject({ payload: "tag" });
      expect([...(PUBLISHER_ROUTES.rollup?.keys ?? [])].sort()).toEqual([
         "freshness",
         "grain",
         "name",
         "storage",
      ]);
      // `#(preaggregate)` is its retired spelling: every note on it fails the
      // load as `preaggregate-retired`, with the rewrite to `#(rollup)`.
      expect(PUBLISHER_ROUTES.preaggregate).toMatchObject({
         aliasOf: "rollup",
         retired: true,
         deprecation: "fail",
      });
      expect(deprecatedRouteCode("preaggregate")).toBe("preaggregate-retired");
      expect([...MATERIALIZE_V2_ROUTES].sort()).toEqual([
         "materialize",
         "rollup",
      ]);
   });

   it("refuses an unknown key on a v2 route, where v1's #@ only warns", () => {
      for (const [route, line, key, near] of [
         [
            "materialize",
            '#(materialize) nmae="t" storage="lake"',
            "nmae=",
            "name",
         ],
         ["rollup", '#(rollup) grian=["a"]', "grian=", "grain"],
      ] as const) {
         const { findings } = readRouteTag(annotationsOf([line]), route);
         expect(findings.map((f) => [f.code, f.outcome])).toEqual([
            [
               `${route === "materialize" ? "materialize" : "rollup"}-unknown-key`,
               "malformed",
            ],
         ]);
         expect(findings[0]?.message).toContain(`\`${key}\``);
         expect(findings[0]?.message).toContain(`did you mean \`${near}=\`?`);
         // Named as it is written, `#(route)`.
         expect(findings[0]?.message).toContain(`\`#(${route})\` reads`);
      }
      expect(
         readRouteTag(
            annotationsOf(['#(materialize) name="t" inline=["c"]']),
            "materialize",
         ).findings,
      ).toEqual([]);
   });

   it("does not read a v2 route glued to its payload, which Malloy routes nowhere", () => {
      expect(publisherRouteOf('#(materialize)name="t"')).toBeUndefined();
      expect(publisherRouteOf('#(rollup)grain=["a"]')).toBeUndefined();
      expect(publisherRouteOf('#(materialize) name="t"')).toBe("materialize");
      // The routes that were always read glued still are.
      expect(publisherRouteOf('#(carries)["none"]')).toBe("carries");
   });
});

describe("persist annotation findings", () => {
   it("#12: suggests the key an unknown one is a near miss of", () => {
      const [finding] = persistAnnotationFindings(
         annotationsOf(['#@ persist name="t" mergekey="id"']),
         "daily",
      );
      expect(finding?.message).toContain(
         "did you mean `#(materialize) merge_key=`?",
      );
      // Nothing near: no suggestion.
      const [far] = persistAnnotationFindings(
         annotationsOf(['#@ persist name="t" colour="red"']),
         "daily",
      );
      expect(far?.message).not.toContain("did you mean");
   });

   it("says what an unknown key costs on an incremental source", () => {
      const [finding] = persistAnnotationFindings(
         annotationsOf(['#@ persist name="t" mergekey="id"']),
         "daily",
         "m.malloy",
         { incremental: true },
      );
      expect(finding?.message).toContain("range replace");
      expect(finding?.message).toContain("row identity");
   });

   it("names the recovered source when a broken #@ line sits beside a good one", () => {
      const planned = persistUnparseableFinding(
         { message: "unterminated string" },
         "m.malloy",
         { subject: "daily", line: '#@ refresh="incremental" watermark="x' },
      );
      expect(planned.message).toContain('#@ persist source "daily"');
      expect(planned.message).toContain("does not parse");
      expect(planned.outcome).toBe("malformed");
      expect(planned.subject).toBe("daily");
      const dropped = persistUnparseableFinding(
         { message: "unterminated string" },
         "m.malloy",
      );
      expect(dropped.message).toContain("Fix the annotation's syntax");
      expect(dropped.outcome).toBe("malformed");
   });

   it("checks a persist source against the persist keys, not the preaggregate ones", () => {
      const findings = persistAnnotationFindings(
         annotationsOf(['#@ persist grain="x"']),
         "daily",
         "m.malloy",
      );
      expect(findings).toEqual([
         expect.objectContaining({
            code: "persist-unknown-key",
            outcome: "malformed",
            subject: "daily",
            model: "m.malloy",
         }),
      ]);
      // It fails the load, so it is never a warning on a serving package.
      expect(findingSeverity(findings[0])).toBe("error");
   });

   it("builds the unparseable finding Malloy's build log reports, at its line", () => {
      const finding = persistUnparseableFinding(
         {
            message: "Unterminated string",
            at: {
               url: "file:///m.malloy",
               range: {
                  start: { line: 4, character: 0 },
                  end: { line: 4, character: 9 },
               },
            },
         },
         "m.malloy",
      );
      expect(finding).toMatchObject({
         code: "persist-unparseable",
         outcome: "malformed",
         model: "m.malloy",
      });
      // The line is the finding's `at`; the load line puts it after the file.
      expect(finding.message).not.toContain("line");
      expect(finding.at?.range.start.line).toBe(4);
      expect(invalidFindingLines([finding])[0]).toStartWith(
         "m.malloy line 5: a #@ annotation does not parse",
      );
      expect(findingSeverity(finding)).toBe("error");
   });
});

describe("readRouteList", () => {
   it("reads a quoted string or a quoted list, as a sorted set", () => {
      expect(
         readRouteList("classification", ' ["b", "a", "a"]', {
            list: "optional",
         }),
      ).toEqual({ values: ["a", "b"] });
      expect(
         readRouteList("classification", '"x"', { list: "optional" }),
      ).toEqual({ values: ["x"] });
   });

   it("refuses an unquoted value, a non-list where one is required, and an environment read", () => {
      expect(
         readRouteList("classification", "x", { list: "optional" }).malformed,
      ).toContain("is not quoted");
      expect(
         readRouteList("carries", '"x"', { list: "required" }).malformed,
      ).toContain("is not a list");
      expect(
         readRouteList("carries", '["@env.X"]', { list: "required" }).malformed,
      ).toContain("reads the environment");
   });
});

describe("marksAgentHidden", () => {
   // The matchers the catalog, the plan and the source extraction each wrote
   // by hand before the one reader; the reader must hide everything they hid.
   const OLD_SOURCE = /^#\|?\s*[([{<]?\s*agent-hidden\b/;
   const OLD_FILE = /^##\|?\s*[([{<]?\s*agent-hidden\b/;
   const notes = [
      "#(agent-hidden)",
      "#[agent-hidden]",
      "#<agent-hidden>",
      "#{agent-hidden}",
      "#|(agent-hidden)\n",
      "#|(agent-hidden) because\n",
      "#(agent-hidden)x",
      '#(agent-hidden)["x"]',
      "#( agent-hidden )",
      "#agent-hidden",
      "# agent-hidden",
      "# (agent-hidden)",
      "#(agent-hidden-v2)",
      "#(Agent-Hidden)",
      "#(agent_hidden)",
      "#(agenthidden)",
      "#(doc) agent-hidden",
      "# hidden",
      "  #(agent-hidden)",
      "",
   ];
   const all = [...notes, ...notes.map((n) => (n ? `#${n}` : n))];

   it("hides exactly what the hand-written matchers hid, at each level", () => {
      for (const text of all) {
         expect([text, marksAgentHidden(text, "source")]).toEqual([
            text,
            OLD_SOURCE.test(text),
         ]);
         expect([text, marksAgentHidden(text, "file")]).toEqual([
            text,
            OLD_FILE.test(text),
         ]);
      }
   });

   it("hides at least what the hand-written matchers hid, over a grid", () => {
      // Every prefix, opener, spelling and closer combined. A miss here
      // exposes a source the author meant to withhold. The one shape the
      // reader hides past the old matchers is a `###(agent-hidden)` file
      // note, which Malloy routes to `agent-hidden`.
      const prefixes = [
         ...["#", "##", "###", "#|", "##|", "# ", "#\t", "#\n"],
         ...["#| ", "#|\n", " #", "#  |"],
      ];
      const opens = ["", "(", "[", "{", "<", " (", "( ", "(\n", ")", "|"];
      const words = [
         "agent-hidden",
         "AGENT-HIDDEN",
         "agent-hidden-x",
         "agent-hiddenx",
         "agent-hidden=1",
         "agent-hidden.x",
      ];
      const closes = ["", ")", "]", "}", ">", " )", ")x", ")\n|#", "=true"];
      const missed: string[] = [];
      for (const p of prefixes)
         for (const o of opens)
            for (const w of words)
               for (const c of closes) {
                  const text = p + o + w + c;
                  if (
                     OLD_SOURCE.test(text) &&
                     !marksAgentHidden(text, "source")
                  )
                     missed.push(`source ${JSON.stringify(text)}`);
                  if (OLD_FILE.test(text) && !marksAgentHidden(text, "file"))
                     missed.push(`file ${JSON.stringify(text)}`);
               }
      expect(missed).toEqual([]);
      expect(marksAgentHidden("###(agent-hidden)", "file")).toBe(true);
   });

   it("reads a block note, a glued prefix and a malformed prefix", () => {
      expect(marksAgentHidden("#|(agent-hidden)\n", "source")).toBe(true);
      expect(marksAgentHidden("##|(agent-hidden)\n", "file")).toBe(true);
      expect(marksAgentHidden("#(agent-hidden)x", "source")).toBe(true);
      expect(marksAgentHidden("#( agent-hidden )", "source")).toBe(true);
      expect(marksAgentHidden("##agent-hidden", "file")).toBe(true);
   });

   it("keeps the levels apart", () => {
      expect(marksAgentHidden("##(agent-hidden)", "source")).toBe(false);
      expect(marksAgentHidden("#(agent-hidden)", "file")).toBe(false);
   });
});

describe("index notes", () => {
   it("reads `#(index)`, spelled exactly, and no other spelling", () => {
      for (const text of [
         "#(index)",
         "#(index) refresh=full",
         '  #(index) freshness.window="6h"',
      ]) {
         expect([text, isIndexNote(text)]).toEqual([text, true]);
      }
      for (const text of [
         "#(index_values) n=200",
         "#( index_values n=200 )",
         "# (index) n=1",
         "#(index)n=1",
         "#(index n=5)",
         "#|(index)\n",
         "#[index]",
         "##(index)",
         "#(indexer)",
         "#(doc) index",
      ]) {
         expect([text, isIndexNote(text)]).toEqual([text, false]);
      }
   });

   it("counts every spelling that reaches for the index as one of the family", () => {
      for (const text of [
         "#(index)",
         "#(index_values) n=200",
         "#( index_values n=200 )",
         "# (index) n=1",
         "#(index)n=1",
         "#(index n=5)",
         "#[index]",
         "#|(index) |#",
      ]) {
         expect([text, isIndexFamilyNote(text)]).toEqual([text, true]);
      }
      for (const text of [
         "##(index)",
         "#(indexer)",
         "#(doc) index",
         "# index",
      ]) {
         expect([text, isIndexFamilyNote(text)]).toEqual([text, false]);
      }
   });
});

describe("tagPayloadKeys", () => {
   it("reads top-level keys as a tag, folded to lower case", () => {
      expect(tagPayloadKeys('n=200 Sharing=x freshness.window="1h"')).toEqual([
         "n",
         "sharing",
         "freshness",
      ]);
      expect(tagPayloadKeys("a { sharing=x }")).toEqual(["a"]);
      expect(tagPayloadKeys("sharing=x -sharing")).toEqual([]);
      expect(tagPayloadKeys("")).toEqual([]);
   });

   it("never hydrates an @env. value into the result", () => {
      expect(tagPayloadKeys("sharing=@env.HOME")).toEqual(["sharing"]);
   });

   it("reads an unparseable payload word by word", () => {
      expect(tagPayloadKeys("sharing=private n=")).toEqual(["sharing", "n"]);
      expect(tagPayloadKeys('"sharing=x"')).toEqual([]);
   });

   it("names the key of a word that does not parse on its own", () => {
      expect(tagPayloadKeys("sharing=")).toEqual(["sharing"]);
      expect(tagPayloadKeys('n=1 Sharing="a b" m=')).toEqual([
         "n",
         "sharing",
         "m",
      ]);
      expect(tagPayloadKeys("n=(1 sharing=x)")).toEqual(["n", "sharing"]);
      expect(tagPayloadKeys("'sharing'=x")).toEqual(["sharing"]);
      expect(tagPayloadKeys("@env.X= n=")).toEqual(["n"]);
   });
});

describe("codesOfLines", () => {
   it("reads each coded line's code, in order, each once", () => {
      const message = [
         codedLine("orders: storage= names nothing", "persist-invalid"),
         "a line with no code",
         codedLine("daily: unknown key merge_keys=", "persist-unknown-key"),
         codedLine("again", "persist-invalid"),
      ].join("\n");
      expect(codesOfLines(message)).toEqual([
         "persist-invalid",
         "persist-unknown-key",
      ]);
   });

   it("reads nothing from a message with no coded line", () => {
      expect(codesOfLines("the model does not compile [see the log]")).toEqual(
         [],
      );
   });
});

describe("sigilLineNames", () => {
   it.each([
      ['#@ name="t" preaggregate', true],
      ["#@ {preaggregate}", true],
      ["  #@ x preaggregate", true],
      ["#@ preaggregate", true],
      ["#@preaggregate", false],
      ["#@ preaggregated", false],
      ["#@ x\npreaggregate", true],
      ["# x preaggregate", false],
      ["##@ x preaggregate", false],
      ["#|@ x\npreaggregate", true],
      ["#|@ preaggregate\n|#", true],
   ] as const)("%p: %p", (text, names) => {
      expect(sigilLineNames(text, "@", "preaggregate")).toBe(names);
   });
});

describe("sigilLineOpens", () => {
   // As the compiler routes the note: a block note is read, a key glued to
   // the sigil declares nothing.
   it.each([
      ['#@ persist name="t"', "persist", true],
      ['#|@ persist\nname="t"', "persist", true],
      ['#|@ persist name="t"\n|#', "persist", true],
      ['#@persist name="t"', "persist", false],
      ["#@ -persist", "-persist", true],
      ["#|@ -persist\n|#", "-persist", true],
      ["#@-persist", "-persist", false],
      ['#@ name="t" persist', "persist", false],
      ["##@ persist", "persist", false],
      ["#(materialize) persist", "persist", false],
   ] as const)("%p opens with %p: %p", (text, key, opens) => {
      expect(sigilLineOpens(text, "@", key)).toBe(opens);
   });
});

describe("routeDeletesKey", () => {
   // Malloy deletes a key wherever on the route it is written.
   it.each([
      [["#@ -persist"], true],
      [['#@ name="t" -persist'], true],
      [["#|@ -persist\n|#"], true],
      [["#|@\n-persist"], true],
      [["#@ persist", "#@ -persist"], true],
      [["#@-persist"], false],
      [["#@ persist"], false],
      [["#(materialize) -persist"], false],
      [[], false],
   ] as const)("%p: %p", (texts, deletes) => {
      expect(routeDeletesKey(texts, "@", "persist")).toBe(deletes);
   });
});

describe("marksSecure", () => {
   it.each([
      ["#(secure)", true],
      ["#(secure)x", true],
      ["#[secure]", true],
      ["#|(secure)", true],
      ["##(secure)", true],
      ["#( secure )", true],
      ["#(SECURE)", true],
      ["#(Secure)", true],
      ["# (secure)", true],
      ["#(secure_ish)", false],
      ["#(insecure)", false],
      ["#(doc) not secure", false],
   ] as const)("%p: %p", (text, secure) => {
      expect(marksSecure([text])).toBe(secure);
   });
});

describe("OWNED_RESULT_TAGS", () => {
   it("lists only the owned tags a query's result carries, never a model-level one", () => {
      expect([...OWNED_RESULT_TAGS].sort()).toEqual(["artifact", "drill"]);
   });
});
