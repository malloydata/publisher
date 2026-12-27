---
"@malloy-publisher/sdk": patch
---

A CommonJS TypeScript consumer of the SDK compiles under `module: node16`

**[fix] Each SDK entry's `require` condition names CommonJS type files (`.d.cts`).** The package is `"type": "module"`, so TypeScript read its `.d.ts` files as ESM, and a CommonJS project compiled with `module: node16` or `nodenext` failed on `import … from "@malloy-publisher/sdk"` (and `/client`, `/builder`, `/text`) with TS1479, though the `require()` target loads. The build now writes a `.d.cts` beside every `.d.ts`, and each entry's `require` condition reads `{ "types": "./dist/….d.cts", "default": "./dist/….cjs" }`; its `import` condition reads the `.d.ts` beside the same `.es.js` as before. The `./client/*` pattern and every runtime target are unchanged. **What to do:** nothing; a tool that reads the exports map expecting each condition to be a string reads the nested `default`.
