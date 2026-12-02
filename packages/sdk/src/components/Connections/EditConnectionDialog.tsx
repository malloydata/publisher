// Copyright (c) Credible Data Inc.
// SPDX-License-Identifier: MIT

import AddIcon from "@mui/icons-material/Add";
import DeleteIcon from "@mui/icons-material/Delete";
import Box from "@mui/material/Box";
import Button from "@mui/material/Button";
import IconButton from "@mui/material/IconButton";
import ListItemIcon from "@mui/material/ListItemIcon";
import ListItemText from "@mui/material/ListItemText";
import Stack from "@mui/material/Stack";
import TextField from "@mui/material/TextField";
import Typography from "@mui/material/Typography";
import React, { useState } from "react";

import { Edit } from "@mui/icons-material";
import MenuItem from "@mui/material/MenuItem";
import {
   AttachedDatabase,
   AttachedDatabaseTypeEnum,
   Connection,
   ConnectionTypeEnum,
   DucklakeConnection,
} from "../../client/api";
import {
   attachedDatabaseConnectionFieldName,
   attributesFieldName,
   connectionFieldsByType,
   editFieldNotRequired,
   isSqlServerServicePrincipal,
   typedConnectionConfig,
   gcsAttachedDatabaseFields,
   getAttachedDatabaseFields,
   s3AttachedDatabaseFields,
   uiCreatableConnectionTypes,
} from "./common";
import { AppDialog } from "../AppDialog";
import { SecondaryButton } from "../buttons";

/**
 * Credential fields the API deliberately never returns, so an edit form can
 * never prefill them (see the server's connection_public_view.ts). Left blank
 * they are omitted from the update and the server keeps the value it already
 * holds; typed into, they replace it. Presence therefore cannot be validated
 * here, and is validated server-side against the merged config instead.
 */
const SERVER_HELD_SECRETS = new Set([
   "password",
   "connectionString",
   "privateKey",
   "privateKeyPass",
   "serviceAccountKeyJson",
   "token",
   "oauthClientSecret",
   "accessToken",
   "peakaKey",
   "secret",
   "secretAccessKey",
   "sessionToken",
   "clientSecret",
   "sasUrl",
]);

type EditConnectionDialogProps = {
   connection: Connection;
   onSubmit: (connection: Connection) => Promise<unknown>;
   isSubmitting: boolean;
   onCloseDialog?: () => void;
};

function initAttachedDatabases(connection: Connection) {
   const dbs = connection.duckdbConnection?.attachedDatabases;
   if (!dbs || dbs.length === 0) return [];
   return dbs.map((db) => ({
      name: db.name || "",
      dbType: (db.type || "postgres") as AttachedDatabaseTypeEnum,
   }));
}

function initDucklakeStorageType(connection: Connection): string {
   const dl = connection.ducklakeConnection;
   if (!dl) return "s3";
   if (dl.storage?.gcsConnection) return "gcs";
   return "s3";
}

export default function EditConnectionDialog({
   connection,
   onSubmit,
   isSubmitting,
   onCloseDialog,
}: EditConnectionDialogProps) {
   const [open, setOpen] = useState(false);
   const [type, setType] = useState<Connection["type"]>(connection.type);
   // One reader for withheldFields, so the form labels a box as holding a
   // credential on the same evidence the submit path uses. Keyed by the dotted
   // path the API reports, e.g. "postgresConnection.connectionString".
   const withheldFields = React.useMemo(
      () => new Set(connection.withheldFields ?? []),
      [connection.withheldFields],
   );

   const [attachedDatabases, setAttachedDatabases] = useState<
      Array<{
         name: string;
         dbType: AttachedDatabaseTypeEnum;
         [key: string]: string | AttachedDatabaseTypeEnum | undefined;
      }>
   >(() => initAttachedDatabases(connection));

   // DuckLake top-level connection state
   const [ducklakeCatalogType, setDucklakeCatalogType] = useState("postgres");
   const [ducklakeStorageType, setDucklakeStorageType] = useState(() =>
      initDucklakeStorageType(connection),
   );
   // Which S3 credential shape the storage fields are showing. Seeded from the
   // connection being edited, so opening a host-credential connection shows the
   // chain fields rather than empty key fields it does not use.
   const [ducklakeS3Provider, setDucklakeS3Provider] = useState<string>(
      () =>
         connection.ducklakeConnection?.storage?.s3Connection?.provider ??
         "config",
   );

   const handleClickOpen = () => {
      setAttachedDatabases(initAttachedDatabases(connection));
      setType(connection.type);
      setDucklakeS3Provider(
         connection.ducklakeConnection?.storage?.s3Connection?.provider ??
            "config",
      );
      setDucklakeCatalogType("postgres");
      setDucklakeStorageType(initDucklakeStorageType(connection));
      setOpen(true);
   };

   const handleClose = () => {
      setOpen(false);
      onCloseDialog?.();
   };

   const handleSubmit = async (event: React.FormEvent<HTMLFormElement>) => {
      event.preventDefault();

      const formData = new FormData(event.currentTarget);
      const name = formData.get("name")?.toString();
      const type = formData.get("type")?.toString() as ConnectionTypeEnum;
      const fields = connectionFieldsByType[type];
      if (!name) {
         throw new Error("Name is required");
      }
      if (!type) {
         throw new Error("Type is required");
      }

      let connectionPayload: Connection;

      if (type === "ducklake") {
         // Build catalog connection
         const catalogConfig: Record<string, unknown> = {};
         if (ducklakeCatalogType === "postgres") {
            const pgFields = connectionFieldsByType["postgres"];
            const pgConfig: Record<string, string> = {};
            pgFields.forEach((field) => {
               const value = formData
                  .get(`ducklake_pg_${field.name}`)
                  ?.toString();
               if (value) {
                  pgConfig[field.name] = value;
               }
            });
            if (Object.keys(pgConfig).length === 0) {
               throw new Error("DuckLake requires catalog connection");
            }
            catalogConfig.postgresConnection = pgConfig;
         }

         // Build storage connection
         const bucketUrl = formData.get("ducklake_bucketUrl")?.toString();
         if (!bucketUrl) {
            throw new Error("DuckLake requires a bucket URL");
         }
         const storageConfig: Record<string, unknown> = { bucketUrl };

         if (ducklakeStorageType === "s3") {
            const s3Config: Record<string, string> = {};
            s3AttachedDatabaseFields.forEach((field) => {
               const value = formData
                  .get(`ducklake_s3_${field.name}`)
                  ?.toString();
               if (value) {
                  s3Config[field.name] = value;
               }
            });
            // For updates, use existing values if not provided. `provider` and
            // `chain` are carried forward for the same reason the key pair is:
            // this form rebuilds the whole s3Connection from its own fields, so
            // anything it does not resubmit is dropped. Losing `provider` here
            // silently downgrades a host-credential connection to a key-based one
            // that has no key — and because the checks below used to be
            // unconditional, it also made a chain-auth connection impossible to
            // edit at all, including just its bucket URL.
            const existingS3 =
               connection.ducklakeConnection?.storage?.s3Connection;
            if (existingS3) {
               if (!s3Config.provider && existingS3.provider) {
                  s3Config.provider = existingS3.provider;
               }
               if (!s3Config.chain && existingS3.chain) {
                  s3Config.chain = existingS3.chain;
               }
               // The identifier is still readable; the secret beside it is not,
               // so there is nothing to carry forward for it. Blank means "keep
               // the stored value" and the server merges it.
               if (!s3Config.accessKeyId && existingS3.accessKeyId) {
                  s3Config.accessKeyId = existingS3.accessKeyId;
               }
            }
            // Validate required fields. Under `credential_chain` the host supplies
            // the credential, so a key pair is not merely optional — the server
            // rejects one that is present and unused.
            if (s3Config.provider === "credential_chain") {
               delete s3Config.accessKeyId;
               delete s3Config.secretAccessKey;
               delete s3Config.sessionToken;
            } else {
               // Symmetric with the deletion above, and load-bearing on the edit
               // path: switching the provider to a key pair unmounts the chain
               // field, so it never resubmits and a carried-forward value would
               // survive into a config the server rejects — naming a field the form
               // is no longer showing.
               delete s3Config.chain;
               if (!s3Config.accessKeyId) {
                  throw new Error("S3 Access Key ID is required");
               }
               // No check for the secret: it is server-held, so a blank box means
               // "keep the stored one", and only the server sees the merged config
               // it would have to be validated against.
            }
            if (Object.keys(s3Config).length > 0) {
               storageConfig.s3Connection = s3Config;
            }
         } else if (ducklakeStorageType === "gcs") {
            const gcsConfig: Record<string, string> = {};
            gcsAttachedDatabaseFields.forEach((field) => {
               const value = formData
                  .get(`ducklake_gcs_${field.name}`)
                  ?.toString();
               if (value) {
                  gcsConfig[field.name] = value;
               }
            });
            // Same split as S3 above: the key ID is readable, the secret is
            // not, so a blank secret means "keep the stored value".
            const existingGcs =
               connection.ducklakeConnection?.storage?.gcsConnection;
            if (existingGcs && !gcsConfig.keyId && existingGcs.keyId) {
               gcsConfig.keyId = existingGcs.keyId;
            }
            if (!gcsConfig.keyId) {
               throw new Error("GCS Key ID is required");
            }
            if (Object.keys(gcsConfig).length > 0) {
               storageConfig.gcsConnection = gcsConfig;
            }
         }

         connectionPayload = {
            name,
            type,
            ducklakeConnection: {
               catalog:
                  catalogConfig as unknown as DucklakeConnection["catalog"],
               storage:
                  storageConfig as unknown as DucklakeConnection["storage"],
            },
         } satisfies Connection;
      } else if (type === "duckdb") {
         if (attachedDatabases.length === 0) {
            throw new Error(
               "DuckDB connection must have at least one attached database",
            );
         }

         const attachedDbs: AttachedDatabase[] = attachedDatabases.map(
            (db, index) => {
               const dbType = db.dbType;
               const dbName = formData
                  .get(`attachedDb_${index}_name`)
                  ?.toString();
               if (!dbName) {
                  throw new Error(
                     `Attached database at index ${index} must have a name`,
                  );
               }

               const attachedDb: AttachedDatabase = {
                  name: dbName,
                  type: dbType,
               };

               const dbFields = getAttachedDatabaseFields(dbType);
               if (dbFields && dbFields.length > 0) {
                  const connectionConfig: Record<string, string> = {};
                  dbFields.forEach((field) => {
                     const value = formData
                        .get(`attachedDb_${index}_${field.name}`)
                        ?.toString();
                     if (value) {
                        connectionConfig[field.name] = value;
                     }
                  });

                  // The S3 key fields are no longer HTML-`required`, because under
                  // `credential_chain` there is no key to give and a hidden required
                  // field blocks submit with nothing on screen to fix. Enforce the
                  // pair here instead, where it can be conditional — otherwise a
                  // keyless key-based attachment would save and fail at attach. This
                  // does not ask anyone to retype a secret: the inputs are seeded
                  // from the stored connection, so an untouched field resubmits its
                  // existing value.
                  if (dbType === "s3") {
                     if (connectionConfig.provider === "credential_chain") {
                        delete connectionConfig.accessKeyId;
                        delete connectionConfig.secretAccessKey;
                        delete connectionConfig.sessionToken;
                     } else {
                        delete connectionConfig.chain;
                        if (
                           !connectionConfig.accessKeyId ||
                           !connectionConfig.secretAccessKey
                        ) {
                           throw new Error(
                              `Attached database "${dbName}" requires an S3 Access Key ID and Secret Access Key, or Credential Provider set to the host credential chain`,
                           );
                        }
                     }
                  }

                  const connectionFieldName =
                     attachedDatabaseConnectionFieldName[dbType];
                  if (connectionFieldName) {
                     (attachedDb as AttachedDatabase)[connectionFieldName] =
                        connectionConfig;
                  }
               }

               return attachedDb;
            },
         );

         connectionPayload = {
            name,
            type,
            duckdbConnection: {
               attachedDatabases: attachedDbs,
            },
         } satisfies Connection;
      } else {
         // Regular connection types
         const existingConfig = connection[attributesFieldName[type]] || {};
         const connectionConfig: Record<string, string> = {};

         fields.forEach((field) => {
            const formValue = formData.get(field.name)?.toString();
            const existingValue = existingConfig[field.name];

            // A credential is never read back from the API, so there is no
            // existing value to fall back on and nothing is sent when the field
            // is left blank: the server keeps what it already stored. Sending a
            // placeholder here would store the placeholder as the credential.
            if (formValue) {
               connectionConfig[field.name] = formValue;
            } else if (SERVER_HELD_SECRETS.has(field.name)) {
               // Leave it out entirely; absent means unchanged.
            } else if (formValue !== undefined) {
               connectionConfig[field.name] = formValue;
            } else if (existingValue) {
               connectionConfig[field.name] = existingValue;
            }
         });

         // Validate required fields based on connection type
         if (type === "postgres") {
            const detailFields = ["host", "port", "databaseName", "userName"];
            // A stored connection string is not readable, so its absence from
            // the form does not mean there is none. withheldFields is what
            // separates "this connection is described by a connection string"
            // from "this connection has nothing".
            const hasStoredConnectionString = withheldFields.has(
               "postgresConnection.connectionString",
            );
            const describedByConnectionString =
               !!connectionConfig.connectionString?.trim() ||
               hasStoredConnectionString;
            // Something has to describe the connection. A connection string
            // does it on its own; otherwise all four detail fields are
            // required, and "the form mentions one of them" is not enough.
            if (!describedByConnectionString) {
               const requiredFields = detailFields;
               for (const fieldName of requiredFields) {
                  if (!connectionConfig[fieldName]) {
                     throw new Error(
                        `${fields.find((f) => f.name === fieldName)?.label || fieldName} is required`,
                     );
                  }
               }
            }
         } else if (type === "snowflake") {
            if (!connectionConfig.account) {
               throw new Error("Account is required");
            }
            if (!connectionConfig.username) {
               throw new Error("Username is required");
            }
            if (!connectionConfig.warehouse) {
               throw new Error("Warehouse is required");
            }
         } else if (type === "trino") {
            if (!connectionConfig.server) {
               throw new Error("Server is required");
            }
            if (!connectionConfig.user) {
               throw new Error("User is required");
            }
         } else if (type === "mysql") {
            const requiredFields = ["host", "port", "database", "user"];
            for (const fieldName of requiredFields) {
               if (!connectionConfig[fieldName]) {
                  throw new Error(
                     `${fields.find((f) => f.name === fieldName)?.label || fieldName} is required`,
                  );
               }
            }
         } else if (type === "sqlserver") {
            // The form does not render the Microsoft Entra service principal
            // fields, so an edit carries them over from the stored connection.
            // Left out, the update would leave `authentication` unset (a SQL
            // login), which the server refuses for a service principal.
            const servicePrincipal = isSqlServerServicePrincipal(
               type,
               existingConfig,
            );
            if (servicePrincipal) {
               for (const field of ["authentication", "tenantId", "clientId"]) {
                  if (existingConfig[field] && !connectionConfig[field]) {
                     connectionConfig[field] = existingConfig[field];
                  }
               }
            }
            // A service principal signs in without a user.
            const requiredFields = servicePrincipal
               ? ["server", "database"]
               : ["server", "database", "user"];
            // A named instance is located through SQL Browser and the port is
            // then not used; otherwise the driver needs one.
            if (!connectionConfig.instanceName && !connectionConfig.port) {
               throw new Error(
                  "Port is required unless an instance name is given",
               );
            }
            for (const fieldName of requiredFields) {
               if (!connectionConfig[fieldName]) {
                  throw new Error(
                     `${fields.find((f) => f.name === fieldName)?.label || fieldName} is required`,
                  );
               }
            }
         } else if (type === "databricks") {
            if (!connectionConfig.host) {
               throw new Error("Host is required");
            }
            if (!connectionConfig.path) {
               throw new Error("HTTP Path is required");
            }
         }

         connectionPayload = {
            name,
            type,
            [attributesFieldName[type]]: typedConnectionConfig(
               type,
               connectionConfig,
            ),
         } satisfies Connection;
      }

      await onSubmit(connectionPayload);
      handleClose();
   };

   const addAttachedDatabase = () => {
      setAttachedDatabases([
         ...attachedDatabases,
         { name: "", dbType: "postgres" as AttachedDatabaseTypeEnum },
      ]);
   };

   const removeAttachedDatabase = (index: number) => {
      setAttachedDatabases(attachedDatabases.filter((_, i) => i !== index));
   };

   const updateAttachedDatabaseType = (
      index: number,
      dbType: AttachedDatabaseTypeEnum,
   ) => {
      const updated = [...attachedDatabases];
      updated[index] = { ...updated[index], dbType };
      setAttachedDatabases(updated);
   };

   // Helper to get existing attached database field default values
   const getAttachedDbDefault = (index: number, fieldName: string): string => {
      const existingDbs = connection.duckdbConnection?.attachedDatabases;
      if (!existingDbs || !existingDbs[index]) return "";
      const db = existingDbs[index] as AttachedDatabase;
      const connFieldName = attachedDatabaseConnectionFieldName[db.type || ""];
      if (connFieldName && db[connFieldName]) {
         return db[connFieldName][fieldName] ?? "";
      }
      return "";
   };

   // Helper to get existing ducklake connection field default values
   const getDucklakeDefault = (fieldPath: string): string => {
      const dl = connection.ducklakeConnection as DucklakeConnection;
      if (!dl) return "";
      if (fieldPath.startsWith("pg_")) {
         const fieldName = fieldPath.replace("pg_", "");
         return dl.catalog?.postgresConnection?.[fieldName] ?? "";
      }
      if (fieldPath === "bucketUrl") {
         return dl.storage?.bucketUrl ?? "";
      }
      if (fieldPath.startsWith("s3_")) {
         const fieldName = fieldPath.replace("s3_", "");
         return dl.storage?.s3Connection?.[fieldName] ?? "";
      }
      if (fieldPath.startsWith("gcs_")) {
         const fieldName = fieldPath.replace("gcs_", "");
         return dl.storage?.gcsConnection?.[fieldName] ?? "";
      }
      return "";
   };

   return (
      <React.Fragment>
         <MenuItem
            aria-label={`Edit connection ${connection?.name ?? ""}`.trim()}
            onClick={(event) => {
               event.preventDefault();
               event.stopPropagation();
               handleClickOpen();
            }}
         >
            <ListItemIcon>
               <Edit fontSize="small" />
            </ListItemIcon>
            <ListItemText>Edit</ListItemText>
         </MenuItem>
         {/* The `Menu` this is rendered inside already stops its own clicks
             reaching the row behind it, so the dialog needs no per-section
             stopPropagation of its own — it had one on each of the title,
             the body and the actions. */}
         <AppDialog
            open={open}
            onClose={handleClose}
            title="Edit connection"
            description="Change how packages in this environment reach your database."
            actions={
               <>
                  <Button disabled={isSubmitting} onClick={handleClose}>
                     Cancel
                  </Button>
                  <Button
                     type="submit"
                     form="connection-form"
                     variant="contained"
                     loading={isSubmitting}
                  >
                     Save changes
                  </Button>
               </>
            }
         >
            <form onSubmit={handleSubmit} id="connection-form">
               {/* One column, one gap. The fields carry no margin of
                   their own, so without this they sit flush and their
                   borders overlap. */}
               <Stack sx={{ gap: 2 }}>
                  <TextField
                     autoFocus
                     required
                     id="name"
                     name="name"
                     label="Name"
                     type="text"
                     fullWidth
                     size="small"
                     defaultValue={connection.name}
                  />
                  <TextField
                     id="type"
                     name="type"
                     label="Connection Type"
                     fullWidth
                     size="small"
                     value={type}
                     select
                     onChange={(event) =>
                        setType(event.target.value as ConnectionTypeEnum)
                     }
                  >
                     {uiCreatableConnectionTypes.map((type) => (
                        <MenuItem key={type} value={type}>
                           {type}
                        </MenuItem>
                     ))}
                  </TextField>
                  {type === "ducklake" ? (
                     <Box sx={{ mt: 2 }}>
                        <Box
                           sx={{
                              mb: 3,
                              p: 2,
                              border: "1px solid",
                              borderColor: "divider",
                              borderRadius: 1,
                           }}
                        >
                           <Typography
                              variant="subtitle2"
                              sx={{ mb: 2 }}
                              fontWeight={500}
                           >
                              Catalog
                           </Typography>
                           <TextField
                              id="ducklake_catalogType"
                              label="Catalog Type"
                              fullWidth
                              size="small"
                              value={ducklakeCatalogType}
                              select
                              onChange={(event) =>
                                 setDucklakeCatalogType(event.target.value)
                              }
                           >
                              <MenuItem value="postgres">PostgreSQL</MenuItem>
                           </TextField>
                           {ducklakeCatalogType === "postgres" && (
                              <>
                                 {connectionFieldsByType["postgres"].map(
                                    (field) => (
                                       <TextField
                                          key={`pg_${field.name}`}
                                          id={`ducklake_pg_${field.name}`}
                                          name={`ducklake_pg_${field.name}`}
                                          label={field.label}
                                          type={field.type}
                                          fullWidth
                                          size="small"
                                          defaultValue={getDucklakeDefault(
                                             `pg_${field.name}`,
                                          )}
                                       />
                                    ),
                                 )}
                              </>
                           )}
                        </Box>
                        <Box
                           sx={{
                              mb: 3,
                              p: 2,
                              border: "1px solid",
                              borderColor: "divider",
                              borderRadius: 1,
                           }}
                        >
                           <Typography
                              variant="subtitle2"
                              sx={{ mb: 2 }}
                              fontWeight={500}
                           >
                              Storage
                           </Typography>
                           <TextField
                              id="ducklake_storageType"
                              label="Storage Type"
                              fullWidth
                              size="small"
                              value={ducklakeStorageType}
                              select
                              onChange={(event) =>
                                 setDucklakeStorageType(event.target.value)
                              }
                           >
                              <MenuItem value="s3">S3</MenuItem>
                              <MenuItem value="gcs">GCS</MenuItem>
                           </TextField>
                           <TextField
                              required
                              id="ducklake_bucketUrl"
                              name="ducklake_bucketUrl"
                              label={
                                 ducklakeStorageType === "s3"
                                    ? "Bucket URL (e.g. s3://my-bucket/path)"
                                    : "Bucket URL (e.g. gs://my-bucket/path)"
                              }
                              type="text"
                              fullWidth
                              size="small"
                              defaultValue={getDucklakeDefault("bucketUrl")}
                           />
                           {ducklakeStorageType === "s3" && (
                              <>
                                 <Typography
                                    variant="caption"
                                    sx={{ mt: 2, mb: 1, display: "block" }}
                                    color="text.secondary"
                                 >
                                    S3 Credentials
                                 </Typography>
                                 {s3AttachedDatabaseFields
                                    .filter((field) =>
                                       field.visibleWhen
                                          ? ducklakeS3Provider ===
                                            field.visibleWhen.value
                                          : true,
                                    )
                                    .map((field) => (
                                       <TextField
                                          key={`s3_${field.name}`}
                                          id={`ducklake_s3_${field.name}`}
                                          name={`ducklake_s3_${field.name}`}
                                          label={field.label}
                                          type={
                                             field.selectOptions
                                                ? undefined
                                                : field.type
                                          }
                                          fullWidth
                                          size="small"
                                          required={
                                             field.required &&
                                             field.name !== "secretAccessKey"
                                          }
                                          select={!!field.selectOptions}
                                          defaultValue={
                                             field.selectOptions
                                                ? ducklakeS3Provider
                                                : getDucklakeDefault(
                                                     `s3_${field.name}`,
                                                  )
                                          }
                                          onChange={
                                             field.name === "provider"
                                                ? (e) =>
                                                     setDucklakeS3Provider(
                                                        e.target.value,
                                                     )
                                                : undefined
                                          }
                                          placeholder={
                                             field.name === "region"
                                                ? "us-east-1"
                                                : field.name ===
                                                       "secretAccessKey" &&
                                                    withheldFields.has(
                                                       "ducklakeConnection.storage.s3Connection.secretAccessKey",
                                                    )
                                                  ? "Leave empty to keep existing"
                                                  : undefined
                                          }
                                       >
                                          {field.selectOptions?.map(
                                             (option) => (
                                                <MenuItem
                                                   key={option.value}
                                                   value={option.value}
                                                >
                                                   {option.label}
                                                </MenuItem>
                                             ),
                                          )}
                                       </TextField>
                                    ))}
                              </>
                           )}
                           {ducklakeStorageType === "gcs" && (
                              <>
                                 <Typography
                                    variant="caption"
                                    sx={{ mt: 2, mb: 1, display: "block" }}
                                    color="text.secondary"
                                 >
                                    GCS Credentials
                                 </Typography>
                                 {gcsAttachedDatabaseFields.map((field) => (
                                    <TextField
                                       key={`gcs_${field.name}`}
                                       id={`ducklake_gcs_${field.name}`}
                                       name={`ducklake_gcs_${field.name}`}
                                       label={field.label}
                                       type={field.type}
                                       fullWidth
                                       size="small"
                                       required={
                                          field.required &&
                                          field.name !== "secret"
                                       }
                                       defaultValue={getDucklakeDefault(
                                          `gcs_${field.name}`,
                                       )}
                                       placeholder={
                                          field.name === "secret" &&
                                          withheldFields.has(
                                             "ducklakeConnection.storage.gcsConnection.secret",
                                          )
                                             ? "Leave empty to keep existing"
                                             : undefined
                                       }
                                    />
                                 ))}
                              </>
                           )}
                        </Box>
                     </Box>
                  ) : type === "duckdb" ? (
                     <Box sx={{ mt: 2 }}>
                        <Box
                           sx={{
                              display: "flex",
                              justifyContent: "space-between",
                              alignItems: "center",
                              mb: 2,
                           }}
                        >
                           <Typography variant="subtitle1" fontWeight={500}>
                              Attached Databases
                           </Typography>
                           <SecondaryButton
                              label="Database"
                              icon={<AddIcon />}
                              onClick={addAttachedDatabase}
                              ariaLabel="Add database"
                           />
                        </Box>
                        {attachedDatabases.length === 0 && (
                           <Typography
                              variant="body2"
                              color="text.secondary"
                              sx={{ mb: 2 }}
                           >
                              DuckDB connections require at least one attached
                              database. Click &quot;Add Database&quot; to get
                              started.
                           </Typography>
                        )}
                        {attachedDatabases.map((db, index) => {
                           const dbFields = getAttachedDatabaseFields(
                              db.dbType,
                           );
                           return (
                              <Box
                                 key={index}
                                 sx={{
                                    mb: 3,
                                    p: 2,
                                    border: "1px solid",
                                    borderColor: "divider",
                                    borderRadius: 1,
                                 }}
                              >
                                 <Box
                                    sx={{
                                       display: "flex",
                                       justifyContent: "space-between",
                                       alignItems: "center",
                                       mb: 2,
                                    }}
                                 >
                                    <Typography variant="subtitle2">
                                       Database {index + 1}
                                    </Typography>
                                    <IconButton
                                       aria-label={`Remove attached database ${index + 1}`}
                                       onClick={() =>
                                          removeAttachedDatabase(index)
                                       }
                                       size="small"
                                       color="error"
                                    >
                                       <DeleteIcon fontSize="small" />
                                    </IconButton>
                                 </Box>
                                 <TextField
                                    required
                                    id={`attachedDb_${index}_name`}
                                    name={`attachedDb_${index}_name`}
                                    label="Database Name"
                                    type="text"
                                    fullWidth
                                    size="small"
                                    defaultValue={db.name}
                                 />
                                 <TextField
                                    id={`attachedDb_${index}_type`}
                                    name={`attachedDb_${index}_type`}
                                    label="Database Type"
                                    fullWidth
                                    size="small"
                                    value={db.dbType}
                                    select
                                    onChange={(event) =>
                                       updateAttachedDatabaseType(
                                          index,
                                          event.target
                                             .value as AttachedDatabaseTypeEnum,
                                       )
                                    }
                                 >
                                    {Object.values(
                                       AttachedDatabaseTypeEnum,
                                    ).map((dbType) => (
                                       <MenuItem key={dbType} value={dbType}>
                                          {dbType}
                                       </MenuItem>
                                    ))}
                                 </TextField>
                                 {dbFields
                                    .filter((field) => {
                                       if (!field.visibleWhen) return true;
                                       const currentValue =
                                          db[field.visibleWhen.field] ||
                                          getAttachedDbDefault(
                                             index,
                                             field.visibleWhen.field,
                                          ) ||
                                          dbFields.find(
                                             (f) =>
                                                f.name ===
                                                field.visibleWhen?.field,
                                          )?.selectOptions?.[0]?.value;
                                       return (
                                          currentValue ===
                                          field.visibleWhen.value
                                       );
                                    })
                                    .map((field) => (
                                       <TextField
                                          key={field.name}
                                          id={`attachedDb_${index}_${field.name}`}
                                          name={`attachedDb_${index}_${field.name}`}
                                          label={field.label}
                                          type={
                                             field.selectOptions
                                                ? undefined
                                                : field.type
                                          }
                                          fullWidth
                                          size="small"
                                          required={field.required}
                                          select={!!field.selectOptions}
                                          defaultValue={
                                             getAttachedDbDefault(
                                                index,
                                                field.name,
                                             ) ||
                                             field.selectOptions?.[0]?.value
                                          }
                                          onChange={
                                             field.selectOptions
                                                ? (e) => {
                                                     const updated = [
                                                        ...attachedDatabases,
                                                     ];
                                                     updated[index] = {
                                                        ...updated[index],
                                                        [field.name]:
                                                           e.target.value,
                                                     };
                                                     setAttachedDatabases(
                                                        updated,
                                                     );
                                                  }
                                                : undefined
                                          }
                                       >
                                          {field.selectOptions?.map(
                                             (option) => (
                                                <MenuItem
                                                   key={option.value}
                                                   value={option.value}
                                                >
                                                   {option.label}
                                                </MenuItem>
                                             ),
                                          )}
                                       </TextField>
                                    ))}
                              </Box>
                           );
                        })}
                     </Box>
                  ) : (
                     connectionFieldsByType[type].map((field) => {
                        const existingValue =
                           connection?.[attributesFieldName[type] ?? ""]?.[
                              field.name ?? ""
                           ] ?? "";
                        // Wider than the submit path's check on purpose: a
                        // password-typed field that nobody added to
                        // SERVER_HELD_SECRETS still renders as a secret, so it
                        // is never prefilled. It would, however, submit an
                        // empty string, which reads as an explicit clear, so a
                        // new secret field belongs in that set.
                        const isPasswordField =
                           field.type === "password" ||
                           SERVER_HELD_SECRETS.has(field.name);
                        // Whether THIS connection holds a value for THIS field,
                        // rather than whether the field is the kind that can
                        // hold one. Saying "leave empty to keep it" over a box
                        // with nothing behind it is the confusion
                        // withheldFields exists to remove.
                        const isStored = withheldFields.has(
                           `${attributesFieldName[type] ?? ""}.${field.name}`,
                        );
                        // A select shows the stored value as the option it
                        // names (a boolean reads back as `true`/`false`), and
                        // the first option when nothing is stored.
                        const selectValue = field.selectOptions
                           ? existingValue === "" || existingValue === undefined
                              ? field.selectOptions[0]?.value
                              : String(existingValue)
                           : undefined;
                        return (
                           <TextField
                              key={field.name}
                              id={field.name}
                              name={field.name}
                              label={field.label}
                              type={field.type}
                              fullWidth
                              size="small"
                              required={
                                 field.required &&
                                 !isPasswordField &&
                                 !existingValue &&
                                 // A service principal has no user to give.
                                 !editFieldNotRequired(
                                    type,
                                    field.name,
                                    connection?.[
                                       attributesFieldName[type] ?? ""
                                    ],
                                 )
                              }
                              select={!!field.selectOptions}
                              defaultValue={
                                 field.selectOptions
                                    ? selectValue
                                    : existingValue
                              }
                              placeholder={
                                 isStored
                                    ? "Leave empty to keep existing"
                                    : undefined
                              }
                              helperText={
                                 isPasswordField
                                    ? isStored
                                       ? "Stored value is not shown. Leave empty to keep it."
                                       : "No value stored."
                                    : undefined
                              }
                           >
                              {field.selectOptions?.map((option) => (
                                 <MenuItem
                                    key={option.value}
                                    value={option.value}
                                 >
                                    {option.label}
                                 </MenuItem>
                              ))}
                           </TextField>
                        );
                     })
                  )}
               </Stack>
            </form>
         </AppDialog>
      </React.Fragment>
   );
}
