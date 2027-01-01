// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import { MalloyError } from "@malloydata/malloy";
import {
   BadRequestError,
   errnoWireFields,
   ModelCompilationError,
   PackageManifestError,
} from "../../../errors";
import { TagCopiesError } from "../../core/annotations/tag_copies";
import type { SerializedError } from "./protocol";

/**
 * Flatten an error for postMessage across the worker boundary (both directions
 * use this pair). The class travels as flags, because structured clone keeps
 * neither the prototype nor non-enumerable fields; losing them would turn a
 * 424 compile or manifest error into a generic failure.
 */
export function serializeError(error: unknown): SerializedError {
   const serialized = serializeErrorShape(error);
   const errno = error instanceof Error ? errnoWireFields(error) : undefined;
   return errno ? { ...serialized, errno } : serialized;
}

function serializeErrorShape(error: unknown): SerializedError {
   if (error instanceof MalloyError) {
      return {
         name: error.name,
         message: error.message,
         stack: error.stack,
         malloyProblems: error.problems as unknown[],
         isCompilationError: true,
      };
   }
   // A worker parses the package's own tags, so a tag past the copy bound is
   // that model's compilation error.
   if (
      error instanceof ModelCompilationError ||
      error instanceof TagCopiesError
   ) {
      return {
         name: error.name,
         message: error.message,
         stack: error.stack,
         isCompilationError: true,
      };
   }
   if (error instanceof PackageManifestError) {
      return {
         name: error.name,
         message: error.message,
         stack: error.stack,
         isManifestError: true,
         ...(error.status !== 424 ? { manifestStatus: error.status } : {}),
         ...(error.about === "file" ? { manifestFile: true } : {}),
      };
   }
   // Only the class itself: a subclass carries a kind of its own the wire
   // does not keep.
   if (
      error instanceof BadRequestError &&
      Object.getPrototypeOf(error) === BadRequestError.prototype
   ) {
      return {
         name: error.name,
         message: error.message,
         stack: error.stack,
         isBadRequest: true,
      };
   }
   if (error instanceof Error) {
      return {
         name: error.name,
         message: error.message,
         stack: error.stack,
      };
   }
   return { name: "Error", message: String(error) };
}

/**
 * Reconstitute an Error from its serialized shape, re-wrapping by the flags
 * `serializeError` attached so `instanceof` checks downstream (which decide
 * e.g. HTTP 424 vs 503) keep firing, and restoring errno fields.
 */
export function deserializeError(serialized: SerializedError): Error {
   const err = new Error(serialized.message);
   err.name = serialized.name;
   if (serialized.stack) err.stack = serialized.stack;
   if (serialized.errno) Object.assign(err, serialized.errno);
   if (serialized.malloyProblems) {
      (err as unknown as { problems: unknown }).problems =
         serialized.malloyProblems;
   }
   if (serialized.isCompilationError) {
      const wrapped = new ModelCompilationError(
         err as unknown as ConstructorParameters<
            typeof ModelCompilationError
         >[0],
      );
      if (serialized.stack) wrapped.stack = serialized.stack;
      return wrapped;
   }
   if (serialized.isBadRequest) {
      const badRequest = new BadRequestError(serialized.message);
      if (serialized.stack) badRequest.stack = serialized.stack;
      if (serialized.errno) Object.assign(badRequest, serialized.errno);
      return badRequest;
   }
   if (serialized.isManifestError) {
      const manifestError = new PackageManifestError(
         serialized.message,
         serialized.manifestStatus,
         serialized.manifestFile ? "file" : "text",
      );
      if (serialized.stack) manifestError.stack = serialized.stack;
      return manifestError;
   }
   return err;
}
