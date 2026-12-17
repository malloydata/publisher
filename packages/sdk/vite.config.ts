// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import react from "@vitejs/plugin-react";
import { defineConfig } from "vite";
import dts from "vite-plugin-dts";
import svgr from "vite-plugin-svgr";
import { peerDependencies } from "./package.json";

export default ({ mode }) => {
   return defineConfig({
      define: {
         // This is REQUIRED for React and other libraries to eliminate debug code
         "process.env.NODE_ENV": JSON.stringify(mode),
         "process.env.NODE_DEBUG": "false",
         // Custom defines for your own code (optional)
         __DEV__: JSON.stringify(mode !== "production"),
         __PROD__: JSON.stringify(mode === "production"),
      },
      build: {
         minify: mode === "production",
         lib: {
            entry: {
               index: "./src/index.ts",
               "client/index": "./src/client-entry.ts",
               // The dashboard builder, and with it the Malloy parser: its own
               // entry so a host loads it only when someone opens the builder.
               "builder/index": "./src/builder-entry.ts",
               // Dependency-free text helpers, for a host that cannot load the main entry.
               "text/index": "./src/text-entry.ts",
            },
            name: "@malloy-publisher/sdk",
            // The package is "type": "module", so Node reads every `.js` file
            // as ESM. A CommonJS file must end in `.cjs` or `require()` throws
            // (#1775). The rollup outputs below set the same names.
            fileName: (format, entryName) =>
               format === "cjs" ? `${entryName}.cjs` : `${entryName}.es.js`,
            formats: ["cjs", "es"],
         },
         rollupOptions: {
            onwarn(warning, warn) {
               if (
                  warning.code === "MODULE_LEVEL_DIRECTIVE" ||
                  warning.code === "SOURCEMAP_ERROR"
               ) {
                  return;
               }
               warn(warning);
            },
            // Externalize ALL React ecosystem and large dependencies
            external: [
               // React core
               "react",
               "react-dom",
               "react/jsx-runtime",
               "react-dom/client",

               // React ecosystem
               "@emotion/react",
               "@emotion/styled",

               // MUI (Material-UI) - these are huge
               "@mui/material",
               "@mui/icons-material",
               "@mui/system",

               // Other large React libraries
               "@tanstack/react-query",

               // Malloy dependencies (should be provided by host)
               "@malloydata/malloy-explorer",
               "@malloydata/malloy-interfaces",
               "@malloydata/malloy-query-builder",
               "@malloydata/render",

               // Utility libraries
               "axios",
               "markdown-to-jsx",

               // All peer dependencies
               ...Object.keys(peerDependencies),
            ],
            output: [
               // ES modules build - bundled to avoid resolution issues with external dependencies
               {
                  format: "es",
                  exports: "named",
                  entryFileNames: "[name].es.js",
                  chunkFileNames: "[name]-[hash].es.js",
                  // Don't preserve modules to avoid node_modules path issues
                  preserveModules: false,
               },
               // CommonJS build bundled (not preserved) to avoid resolution issues
               {
                  format: "cjs",
                  exports: "named",
                  // A dependency's CommonJS build often sets `__esModule` and
                  // puts its default export on `.default` (@emotion/styled,
                  // markdown-to-jsx). "auto" reads `.default` there; rollup's
                  // own default calls the module object, and require() throws.
                  interop: "auto",
                  entryFileNames: "[name].cjs",
                  chunkFileNames: "[name]-[hash].cjs",
                  // Don't preserve modules for CJS to avoid resolution issues
                  preserveModules: false,
               },
            ],
         },
         sourcemap: mode !== "production",
         emptyOutDir: true,
         chunkSizeWarningLimit: 1000,
         target: "esNext",
      },
      plugins: [
         dts({
            outDir: "dist",
            entryRoot: "src",
            include: ["src/**/*.ts", "src/**/*.tsx"],
            exclude: ["src/**/__test__/**", "src/**/__docs__/**"],
            staticImport: true,
            insertTypesEntry: true,
         }),
         svgr(),
         react(),
      ],
   });
};
