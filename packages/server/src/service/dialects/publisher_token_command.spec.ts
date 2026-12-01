// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { afterAll, beforeAll, describe, expect, it } from "bun:test";
import fs from "fs";
import os from "os";
import path from "path";
import {
   createTokenCommandProvider,
   describeTokenCommand,
   OPAQUE_TOKEN_TTL_MS,
   TOKEN_EXPIRY_MARGIN_MS,
   tokenReuseDeadline,
   TokenCommandError,
   type CommandRunner,
} from "./publisher_token_command";

/** An unsigned JWT whose payload is `claims`; only `exp` is read. */
function jwt(claims: Record<string, unknown>): string {
   const part = (value: unknown) =>
      Buffer.from(JSON.stringify(value)).toString("base64url");
   return `${part({ alg: "none" })}.${part(claims)}.signature`;
}

/** A runner that hands out each of `tokens` in turn, counting its runs. */
function scriptedRunner(tokens: string[]): CommandRunner & { runs: number } {
   const runner = Object.assign(
      async () => {
         const token = tokens[runner.runs++];
         return { stdout: `${token}\n`, stderr: "" };
      },
      { runs: 0 },
   );
   return runner;
}

describe("tokenReuseDeadline", () => {
   it("is a minute before a JWT's exp", () => {
      expect(tokenReuseDeadline(jwt({ exp: 1_000 }), 0)).toBe(
         1_000_000 - TOKEN_EXPIRY_MARGIN_MS,
      );
   });

   it("is five minutes from now for a token that is not a JWT", () => {
      expect(tokenReuseDeadline("opaque-token", 42)).toBe(
         42 + OPAQUE_TOKEN_TTL_MS,
      );
   });

   it("treats a three-part token whose payload is not JSON, or has no numeric exp, as opaque", () => {
      expect(tokenReuseDeadline("a.b.c", 0)).toBe(OPAQUE_TOKEN_TTL_MS);
      expect(tokenReuseDeadline(jwt({ exp: "soon" }), 0)).toBe(
         OPAQUE_TOKEN_TTL_MS,
      );
   });
});

describe("describeTokenCommand", () => {
   it("shortens absolute paths to their basename and keeps other arguments", () => {
      expect(
         describeTokenCommand([
            "/opt/node/bin/node",
            "/home/u/tool/cli.js",
            "token",
            "--profile",
            "dev",
         ]),
      ).toBe("node cli.js token --profile dev");
   });
});

describe("a token command provider's cache", () => {
   it("reuses a JWT until a minute before its exp, then runs the command again", async () => {
      let now = 0;
      const first = jwt({ exp: 600 }); // reused until 540 s
      const runner = scriptedRunner([first, "second"]);
      const provider = createTokenCommandProvider(["cmd"], {
         now: () => now,
         run: runner,
      });

      expect(await provider()).toBe(first);
      now = 539_999;
      expect(await provider()).toBe(first);
      expect(runner.runs).toBe(1);
      now = 540_000;
      expect(await provider()).toBe("second");
      expect(runner.runs).toBe(2);
   });

   it("reuses a token that is not a JWT for five minutes", async () => {
      let now = 1_000;
      const runner = scriptedRunner(["opaque-1", "opaque-2"]);
      const provider = createTokenCommandProvider(["cmd"], {
         now: () => now,
         run: runner,
      });

      expect(await provider()).toBe("opaque-1");
      now = 1_000 + OPAQUE_TOKEN_TTL_MS - 1;
      expect(await provider()).toBe("opaque-1");
      now = 1_000 + OPAQUE_TOKEN_TTL_MS;
      expect(await provider()).toBe("opaque-2");
   });

   it("runs the command again on forceRefresh even while the cached token is valid", async () => {
      const runner = scriptedRunner(["opaque-1", "opaque-2"]);
      const provider = createTokenCommandProvider(["cmd"], {
         now: () => 0,
         run: runner,
      });

      expect(await provider()).toBe("opaque-1");
      expect(await provider({ forceRefresh: true })).toBe("opaque-2");
      // The refreshed token is what later callers get.
      expect(await provider()).toBe("opaque-2");
      expect(runner.runs).toBe(2);
   });

   it("trims the newline the command prints after the token", async () => {
      const provider = createTokenCommandProvider(["cmd"], {
         run: async () => ({ stdout: "  tok\r\n", stderr: "" }),
      });
      expect(await provider()).toBe("tok");
   });

   it("refuses empty output, and output that is more than a token, without echoing it", async () => {
      const empty = createTokenCommandProvider(["cmd"], {
         run: async () => ({ stdout: "\n", stderr: "" }),
      });
      await expect(empty()).rejects.toThrow(
         "`cmd` exited 0 but printed no token",
      );

      const chatty = createTokenCommandProvider(["cmd"], {
         run: async () => ({ stdout: "Token: s3cret-token\n", stderr: "" }),
      });
      const failure = chatty();
      await expect(failure).rejects.toThrow("printed more than a token");
      await expect(failure).rejects.not.toThrow(/s3cret-token/);
   });

   it("does not cache a failure: the next call runs the command again", async () => {
      let runs = 0;
      const provider = createTokenCommandProvider(["cmd"], {
         run: async () => {
            runs++;
            if (runs === 1) throw new TokenCommandError("`cmd` exited 1");
            return { stdout: "tok\n", stderr: "" };
         },
      });
      await expect(provider()).rejects.toThrow("`cmd` exited 1");
      expect(await provider()).toBe("tok");
      expect(runs).toBe(2);
   });
});

/**
 * The provider against a real command: a Node script that counts its runs in
 * a file, waits a moment so concurrent callers overlap it, and prints a token
 * or fails as told.
 */
describe("a token command run as a process", () => {
   let dir: string;
   let script: string;
   let counter: string;

   beforeAll(() => {
      dir = fs.mkdtempSync(path.join(os.tmpdir(), "token-command-"));
      script = path.join(dir, "token.js");
      counter = path.join(dir, "runs");
      fs.writeFileSync(
         script,
         `
const fs = require("fs");
const [counter, mode] = process.argv.slice(2);
const runs = (fs.existsSync(counter) ? Number(fs.readFileSync(counter, "utf8")) : 0) + 1;
fs.writeFileSync(counter, String(runs));
setTimeout(() => {
   if (mode === "fail") {
      process.stdout.write("leaked-token-value\\n");
      process.stderr.write("not signed in\\n");
      process.exit(3);
   }
   process.stdout.write("token-" + runs + "\\n");
}, 200);
`,
      );
   });

   afterAll(() => {
      fs.rmSync(dir, { recursive: true, force: true });
   });

   const runs = () => Number(fs.readFileSync(counter, "utf8"));

   it("shares one run between 20 concurrent callers", async () => {
      fs.rmSync(counter, { force: true });
      const provider = createTokenCommandProvider([
         process.execPath,
         script,
         counter,
      ]);

      const tokens = await Promise.all(
         Array.from({ length: 20 }, () => provider()),
      );

      expect(new Set(tokens)).toEqual(new Set(["token-1"]));
      expect(runs()).toBe(1);
   });

   it("shares one run between concurrent forced refreshes, too", async () => {
      fs.rmSync(counter, { force: true });
      const provider = createTokenCommandProvider([
         process.execPath,
         script,
         counter,
      ]);
      expect(await provider()).toBe("token-1");

      const tokens = await Promise.all(
         Array.from({ length: 20 }, () => provider({ forceRefresh: true })),
      );

      expect(new Set(tokens)).toEqual(new Set(["token-2"]));
      expect(runs()).toBe(2);
   });

   it("names the command, its exit code and its stderr when it fails, and never its stdout", async () => {
      fs.rmSync(counter, { force: true });
      const provider = createTokenCommandProvider([
         process.execPath,
         script,
         counter,
         "fail",
      ]);

      const failure = provider();

      await expect(failure).rejects.toBeInstanceOf(TokenCommandError);
      await expect(failure).rejects.toThrow(
         `\`${path.basename(process.execPath)} token.js runs fail\` exited 3: not signed in. ` +
            "Sign in again with the tool this command runs",
      );
      await expect(failure).rejects.not.toThrow(/leaked-token-value/);
   });

   it("says the command could not be run when the program does not exist", async () => {
      const provider = createTokenCommandProvider([
         path.join(dir, "no-such-program"),
         "token",
      ]);
      await expect(provider()).rejects.toThrow(
         "`no-such-program token` could not be run (ENOENT)",
      );
   });
});
