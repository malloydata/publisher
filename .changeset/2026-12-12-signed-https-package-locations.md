---
"@malloy-publisher/server": patch
---

A package can be installed from a signed https `.zip` URL, and a build manifest bound from a signed https URL

A package `location` that is an `https://` URL of a `.zip` (not GitHub's) is downloaded once and extracted as a `gs://` or `s3://` one is, for a caller with no cloud identity; a `manifestLocation` may be an `https://` URL the same way, and the request that names it reads it once. A redirect is followed over https only, hop by hop, up to five, and a download is cut off after 300 seconds with no byte. The download refuses link-local and cloud-metadata addresses (169.254.0.0/16, fe80::/10, `metadata.google.internal` and the like) on the first request and on every hop, and connects to the address it checked; private and loopback ranges stay allowed. It connects directly and ignores `HTTPS_PROXY`, so a server whose only egress is a proxy cannot fetch an https location.

Because a signed URL's query is a credential, Publisher stores, logs, traces and answers an https `location` or `manifestLocation` without userinfo, query and fragment. A package installed from one cannot be fetched again by a reload or a restart: publish it again. A build binds the manifest as the request read it, for every scheme, rather than reading its location a second time. A PATCH that echoes the redacted `location` back is accepted. See [docs/packages.md](docs/packages.md) and [docs/security-posture.md](docs/security-posture.md).

An archive download stops and is refused with 413 once it passes 2 GiB, and a manifest read is refused once it passes 64 MiB. A download whose location says no (a 4xx, a refused address, an unresolvable host, a refused redirect) answers `PACKAGE_NOT_FOUND` on a publish, and one that fails for the server or the network (a 429, a 5xx, a reset, an idle timeout, a full disk) answers a 5xx with no reason; and `MANIFEST_UNAVAILABLE` on a manifest bind, where a manifest answered 401, 403 or 410 reads as nothing being there, as a 404 does. A load that is cancelled stops its https download. The server keeps the manifest a signed request read, so a memory unload and a reload bind from it; after a restart, name the manifest again.

A version's `contractLocation` is unchanged: it takes no `https://` URL, and a request that names one answers `400`.
