#!/usr/bin/env node
// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// Writes a `.d.cts` beside every `.d.ts` in dist/, for the exports map's
// `require` conditions.
//
// The package is `"type": "module"`, so TypeScript reads each `.d.ts` in it
// as ESM. A CommonJS consumer compiled with `module: node16` (or nodenext)
// that imports the SDK then fails with TS1479, "The current file is a
// CommonJS module whose imports will produce 'require' calls; however, the
// referenced file is an ECMAScript module", although the `require` target,
// `index.cjs`, loads. A `.d.cts` is CommonJS whatever the package type, so
// the `require` conditions name these instead.
//
// Each copy's relative specifiers are rewritten to the `.cjs` file beside
// it (`./components` to `./components/index.cjs`), since a specifier with no
// extension would resolve back to the ESM `.d.ts`. A relative specifier that
// names no type file fails the build, so a copy never points at nothing.
//
//   node scripts/emit-cjs-types.mjs [distDir]

import {
   existsSync,
   readdirSync,
   readFileSync,
   statSync,
   writeFileSync,
} from "node:fs";
import path from "node:path";
import process from "node:process";

const dist = path.resolve(process.argv[2] ?? "dist");

/** Every `.d.ts` under `dir`. */
function declarations(dir) {
   const out = [];
   for (const name of readdirSync(dir)) {
      const full = path.join(dir, name);
      if (statSync(full).isDirectory()) out.push(...declarations(full));
      else if (name.endsWith(".d.ts")) out.push(full);
   }
   return out;
}

/**
 * `specifier`, relative to `file`, as the `.cjs` path of the declaration it
 * names, or undefined when it names none.
 */
function toCjs(file, specifier) {
   const base = path.resolve(path.dirname(file), specifier);
   const stem = specifier.replace(/\.(js|ts)$/, "");
   const stemBase = path.resolve(path.dirname(file), stem);
   if (existsSync(`${stemBase}.d.ts`)) return `${stem}.cjs`;
   if (existsSync(path.join(base, "index.d.ts"))) {
      return `${specifier.replace(/\/$/, "")}/index.cjs`;
   }
   return undefined;
}

// `from "./x"`, `import "./x"`, `import("./x")`, `require("./x")`.
const SPECIFIER =
   /(\bfrom\s*|\bimport\s*\(\s*|\bimport\s+|\brequire\s*\(\s*)(["'])(\.{1,2}\/[^"']*|\.{1,2})\2/g;

const unresolved = [];
let written = 0;
for (const file of declarations(dist)) {
   const text = readFileSync(file, "utf8")
      .split("\n")
      .map((line) => {
         // A doc comment quotes code (`import "../givens.malloy"`); only a
         // statement must resolve.
         const comment = /^\s*(\*|\/\/|\/\*)/.test(line);
         return line.replace(SPECIFIER, (match, lead, quote, specifier) => {
            const cjs = toCjs(file, specifier);
            if (cjs === undefined) {
               if (!comment) {
                  unresolved.push(`${path.relative(dist, file)}: ${specifier}`);
               }
               return match;
            }
            return `${lead}${quote}${cjs}${quote}`;
         });
      })
      .join("\n");
   writeFileSync(file.replace(/\.d\.ts$/, ".d.cts"), text);
   written++;
}
if (unresolved.length > 0) {
   console.error(
      `emit-cjs-types: ${unresolved.length} relative specifier(s) name no declaration:\n  ` +
         unresolved.slice(0, 20).join("\n  "),
   );
   process.exit(1);
}
console.log(`emit-cjs-types: wrote ${written} .d.cts files in ${dist}`);
