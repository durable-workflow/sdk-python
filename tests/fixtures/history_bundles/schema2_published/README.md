Controls from the published PHP package (Core 2.7.2), which computes the same
canonical JSON as the Server. The exports themselves are in
`../server_exports/3.77.1`. Never change these files: tests change parsed copies.

`typed-memo-reference.json` is a separate synthetic typed-value control emitted
by the same published Core's `MemoPayload::mapEnvelope`, `decodeEntries` and
`AvroValueJsonProjection::project`. It covers bytes, nested empty/numeric-key
maps, integer boundaries, very long string keys and ordinary scalar kinds.
Tests place its authority and
projection into a freshly checksummed copy to isolate structural validation.

`php-canonical-reference.json` contains 532 independent canonical-JSON byte
vectors from the published Core's `HistoryExport::canonicalJson`: Unicode,
ASCII controls, finite-float boundaries and 512 seeded finite float64 values.
It also contains a clearly marked synthetic HMAC control signed by the
published writer with its public test key. That control starts from a copy of
the Unicode export; the original unsigned exports remain unchanged.

`producer_invalid/*.json` is a separate negative cohort from an actual run
with memo `whole=1.0`. The published CLI writes the memo projection as JSON
integer `1` while its Avro authority remains a float. The published PHP
verifier refuses both these untouched files with projection/checksum failures.
Python must refuse them too.
