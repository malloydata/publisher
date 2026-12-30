// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

// A stored row's shape: what the store reads and writes, never the API's.

/** Where a credential's secrets may be sent, and how. */
interface CredentialSettings {
   hosts: string[];
   methods: ("GET" | "POST")[];
   auth: {
      type:
         | "bearer"
         | "api_key"
         | "http_basic"
         | "oauth2_client_credentials"
         | "url";
      /** `api_key`: the header or query parameter. */
      name?: string;
      location?: "header" | "query";
      accessTokenUrl?: string;
      accessTokenRequestData?: Record<string, string>;
   };
}

/** A named secret with its send rules, in the environment that holds it. */
export interface CredentialRecord {
   environmentId: string;
   name: string;
   settings: CredentialSettings;
   secrets: Record<string, string>;
   /**
    * The stored secret could not be decrypted with the keys set, so
    * `secrets` is empty: kept as stored by a write that sends none, not even
    * a null.
    */
   secretsUnreadable?: true;
   createdAt: Date;
   updatedAt: Date;
   /** Each write that changes the row adds 1; a credential is keyed by name, so no write names it. */
   revision: number;
}

/** A credential as a write sends it: a null clears a secret, one the store cannot read included. */
export type CredentialInput = Pick<CredentialRecord, "name" | "settings"> & {
   secrets: Record<string, string | null>;
};
