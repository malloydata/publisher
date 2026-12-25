// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

/**
 * Chains of up to four definitions over a stored source with a parameter
 * default (#3195). Each definition is one of the ways to build a source on
 * another: an extension, a rename, a field dropped, kept or hidden, a join, an
 * import, a query's rows, a parameter passed on, and a parameter of the same
 * name, passed on or not; each with no argument, the default and another one.
 */

const DEPTH = 4;

interface Chained {
   name: string;
   /** The parameter it declares, if any. */
   param?: string;
   /** The path from it to the stored source's fields. */
   path: string;
   /** Which file declares it: each import hop starts the next. */
   file: number;
   joined: boolean;
   /** How many definitions it is over the stored source. */
   depth: number;
   /** Whether it still has the field an `except:` can drop. */
   spare: boolean;
   /** Whether a definition of the chain passes, or may pass, an argument other than the default. */
   other: boolean;
}

/** The ways to read `of`: plainly, at its default and at another argument. */
export const callsOf = (of: Chained): { call: string; other: boolean }[] =>
   of.param === undefined
      ? [{ call: of.name, other: of.other }]
      : [
           { call: of.name, other: of.other },
           { call: `${of.name}(${of.param} is 'A')`, other: of.other },
           { call: `${of.name}(${of.param} is 'B')`, other: true },
        ];

export const chainFile = (file: number) => `m${file}.malloy`;
const HEAD = "##! experimental { parameters access_modifiers }\n";

/**
 * The chains over `s`, whose rows `raw` holds (`id`, `category`, `spare`), and
 * the files that declare them: every one of a single definition, and those over
 * `perLevel` of each length.
 */
export function argumentChains(
   raw: string,
   perLevel: number,
): {
   chains: Chained[];
   files: Record<string, string>;
} {
   const files: string[][] = Array.from({ length: DEPTH + 1 }, () => []);
   const imported: Set<string>[] = files.map(() => new Set());
   let minted = 0;

   /** The definitions one hop over `of`, each written to its file. */
   const hopsOver = (of: Chained): Chained[] => {
      const out: Chained[] = [];
      const add = (text: (name: string) => string, over: Partial<Chained>) => {
         const next = {
            ...of,
            param: undefined,
            depth: of.depth + 1,
            ...over,
            name: `c${minted++}`,
         };
         files[next.file].push(text(next.name));
         out.push(next);
      };
      for (const { call, other } of callsOf(of)) {
         add(
            (n) => `source: ${n} is ${call} extend { dimension: d_${n} is 1 }`,
            { other },
         );
         add((n) => `source: ${n} is ${call}`, { other });
         add(
            (n) =>
               `source: ${n} is raw extend { join_one: j is ${call} on j.id = id }`,
            { path: `j.${of.path}`, joined: true, spare: true, other },
         );
         add((n) => `source: ${n} is ${call}`, { file: of.file + 1, other });
         imported[of.file + 1].add(of.name);
         if (!of.spare) continue;
         add((n) => `source: ${n} is ${call} extend { except: spare }`, {
            spare: false,
            other,
         });
         add(
            (n) =>
               `source: ${n} is ${call} include { public: *; private: spare }`,
            {
               spare: false,
               other,
            },
         );
         if (!of.joined) {
            for (const params of ["", "(cat::string is 'B')"]) {
               add(
                  (n) =>
                     `source: ${n}${params} is ${call} -> { group_by: id, category, is_cat, spare }`,
                  {
                     param: params ? "cat" : undefined,
                     other: other || params !== "",
                  },
               );
            }
            add(
               (n) =>
                  `source: ${n} is ${call} extend { accept: id, category, is_cat }`,
               { spare: false, other },
            );
         }
         for (const at of ["A", "B"]) {
            add(
               (n) =>
                  `source: ${n}(cat::string is '${at}') is ${call} extend { except: spare }`,
               { param: "cat", spare: false, other: other || at === "B" },
            );
         }
      }
      // A joining source's parameter of the same name, and one it passes on.
      add(
         (n) =>
            `source: ${n}(cat::string is 'B') is raw extend { join_one: j is ${of.name} on j.id = id }`,
         {
            param: "cat",
            path: `j.${of.path}`,
            joined: true,
            spare: true,
            other: true,
         },
      );
      if (of.param !== undefined) {
         add(
            (n) =>
               `source: ${n}(cat::string is 'A') is raw extend { join_one: j is ${of.name}(${of.param === "cat" ? "cat" : `${of.param} is cat`}) on j.id = id }`,
            {
               param: "cat",
               path: `j.${of.path}`,
               joined: true,
               spare: true,
               other: true,
            },
         );
         add(
            (n) =>
               `source: ${n}(q::string is 'A') is ${of.name}(${of.param} is q) extend { dimension: d_${n} is 1 }`,
            { param: "q", other: true },
         );
         add(
            (n) =>
               `source: ${n}(cat::string is 'A') is ${of.name}(${of.param} is cat) extend { dimension: d_${n} is 1 }`,
            { param: "cat", other: true },
         );
      }
      return out;
   };

   const root: Chained = {
      name: "s",
      param: "cat",
      path: "",
      file: 0,
      joined: false,
      depth: 0,
      spare: true,
      other: false,
   };
   const chains = [root];
   for (let depth = 1, level = [root]; depth <= DEPTH; depth++) {
      level = level
         .filter((_, i) => i % Math.ceil(level.length / perLevel) === 0)
         .flatMap(hopsOver);
      chains.push(...level);
   }

   const base = `${HEAD}source: raw is ${raw}
#(materialize)
source: s(cat::string is 'A') is raw extend {
  where: category = cat
  dimension: is_cat is category = cat
  #(materialize)
  view: v is { group_by: category; aggregate: n is count() }
}
`;
   const textOf = (lines: string[], file: number): string =>
      file === 0
         ? base + lines.join("\n")
         : `${HEAD}import { raw } from "${chainFile(0)}"
${imported[file].size ? `import { ${[...imported[file]].join(", ")} } from "${chainFile(file - 1)}"` : ""}
${lines.join("\n")}
`;
   return {
      chains,
      files: Object.fromEntries(
         files.map((lines, i) => [chainFile(i), textOf(lines, i)]),
      ),
   };
}
