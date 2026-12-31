# External Storage

A value above the namespace's threshold goes to the Server's own storage, and the history
holds only a reference. `Client` and `Worker` do this by themselves:
[Large values](../guides/values.md#large-values) shows how to turn the storage on. Where the
Server keeps the bytes is a setting of the Server, and the SDK needs no key for it.

The client checks the size and the SHA-256 of what it reads against the reference. It keeps
checked bytes in memory, so a replay doesn't fetch them again. `external_storage_cache` of
`Client` takes an `ExternalPayloadCache` with other limits.

If storing or reading fails, the client raises one of these errors:

- `ExternalPayloadNotFound`
- `ExternalPayloadExpired`
- `ExternalPayloadUnauthorized`
- `ExternalPayloadUnavailable` (another try can help)
- `ExternalPayloadOversized`
- `ExternalPayloadUnsupported`
- `ExternalPayloadIntegrityMismatch`

::: durable_workflow.external_storage
