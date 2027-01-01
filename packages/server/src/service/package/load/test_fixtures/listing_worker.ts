// A package-load worker stand-in for a listing job. The last part of the
// listing's folder says what it does: `exit` ends the thread, `hang` never
// answers, `asks` asks for the check of 300 raw SQL expressions, `asked` of one, and
// neither ever answers, `throw` fails as the listing's own code would, and anything else
// answers after 50 ms. A load is answered after 20 ms.
import { parentPort } from "node:worker_threads";
import { PACKAGE_LOAD_PROTOCOL_VERSION } from "../protocol";

const port = parentPort;
if (!port) throw new Error("listing_worker must run as a worker thread");

type Message = {
   type: string;
   requestId?: string;
   packageName?: string;
   job?: { listing?: { folder: string } };
};

port.on("message", (message: Message) => {
   const { type, requestId } = message;
   if (type === "shutdown") {
      setImmediate(() => process.exit(0));
      return;
   }
   if (type === "load-package") {
      setTimeout(() => {
         port.postMessage({
            type: "load-package-result",
            requestId,
            protocolVersion: PACKAGE_LOAD_PROTOCOL_VERSION,
            packageMetadata: { name: message.packageName },
            models: [],
            loadDurationMs: 1,
            timings: {
               compileDurationMs: 0,
               schemaFetchDurationMs: 0,
               schemaFetchCount: 0,
            },
         });
      }, 20);
      return;
   }
   if (type !== "make-saves") return;
   const what = message.job?.listing?.folder.split("/").pop();
   if (what === "exit") process.exit(1);
   if (what === "hang") return;
   if (what === "asks" || what === "asked") {
      port.postMessage({
         type: "read-inputs",
         jobId: requestId,
         requestId: "asked-1",
         missing: [
            [
               "m.malloy",
               {
                  sqlSources: [],
                  tablePaths: [],
                  byConnection: [],
                  expressions: Array.from(
                     { length: what === "asks" ? 300 : 1 },
                     (_, i) => ({ fragments: [`abs(${i})`], argCount: 0 }),
                  ),
               },
            ],
         ],
      });
      return;
   }
   if (what === "throw") {
      port.postMessage({
         type: "load-package-error",
         requestId,
         error: {
            name: "Error",
            message: "The save of m.malloy could not be read back.",
         },
      });
      return;
   }
   setTimeout(() => {
      port.postMessage({
         type: "make-saves-result",
         requestId,
         protocolVersion: PACKAGE_LOAD_PROTOCOL_VERSION,
         answer: {
            listing: { sourceContentSha: "sha" },
            refusals: [],
            invalidExplores: "",
            retrieval: {},
            authorSql: [],
            workflowsRead: { walk: {} },
            counts: [["degraded", ["fingerprint_failed"]]],
            ms: { discovery: 1, lint: 2, entities: 3 },
         },
      });
   }, 50);
});

port.postMessage({ type: "ready" });
