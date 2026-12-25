---
section: operators
breaking: yes
situation: A server with `SSL_CERT_FILE` set that reads cloud storage over HTTPS (S3, GCS, R2, or a DuckLake data path there)
before: the file is ignored for cloud storage, which is verified against the system bundle
after: cloud storage is verified against that file, in place of the system bundle
action: if the file holds only a private CA, add the public CAs that your storage uses, or cloud storage reads fail certificate verification. Keep certificates only in it, never a private key.
check: If `SSL_CERT_FILE` is set, check that the file also holds the public CAs.
---
