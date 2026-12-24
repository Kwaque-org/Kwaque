# Protocol boundary

Protocol Buffers encode versioned, low-volume control schemas. They do not
define Kwaque's native TCP framing or its raw record-batch representation.

The implemented controls are handshake requests and responses, redirects, and
errors. They carry identities, scoped epochs, capability advertisements and
bounded destination tokens. Accepting these values does not perform negotiation,
authenticate a peer, authorize a redirect or resolve an endpoint. Callers supply
independent expected identities to the control codec
(`src/protocol/control_codec.h` in the source tree).

The default control profile permits a 64-KiB payload, eight nesting levels and
256 tags and packed scalar elements counted together. Capability sets are
ordered and unique, with at most 16 protocol versions, 32 format entries and
16 compression IDs.
Known singular duplicates reject before native parsing; embedded BuildInfo
retains its informational merge semantics. Explicit presence distinguishes absent
fields from present zero or empty values. Unknown fields consume the enclosing
limits and are discarded during owning conversion. Advertised future capabilities
remain data; unknown peer and error enum values reject. Serialized Protobuf bytes are
not canonical identities or fingerprints.

`//proto:schema_lint_test` applies the Buf lint rules in
`proto/buf.yaml`, and `//proto:schema_breaking_test` rejects
wire-incompatible changes against the committed
`proto/schema_baseline.binpb`.

Decoding reserves input once, copies the admitted control payload, checks its
wire profile, and admits fresh generated state and owning conversion storage.
The default aggregate generated/staging/conversion bound is 1 MiB, and each
served contiguous allocation must fit 128 KiB. Callers retain reservations for
other live owners and native execution state, and share one exclusive cooperative
work account through sequential children. The returned value owns its strings
and vectors. Temporary cleanup finishes before final cancellation polling and
publication; failure restores borrowed parser position and marks. The
compound frame codec (`src/protocol/control_frame_codec.h`) commits the outer
frame only after those checks and cleanup succeed.

The format integration tests carry exact assigned-batch bytes through WAL and
segment representations, then verify extent, page and target relationships.
Semantic batch digests retain original identity and ordered record content;
sparse rewrites carry that digest without reconstructing removed records.
Exact-object and extent hashes cover stored bytes. Parsed metadata and completed
page walks do not by themselves establish target integrity, file durability or
request completion. Those responsibilities belong to their storage owners.

Run the focused control and format checks with the current build profile:

```bash
bazel test //src/protocol/tests:golden_tests \
  //src/protocol/tests:memory_qualification_test \
  //src/model/tests:format_fixture_test \
  //src/storage/tests:format_fixture_test \
  //src/storage/tests:format_integration_test \
  //src/compression/tests:format_fixture_test \
  //tools:verify_format_fixtures_test --test_output=errors
```

Memory qualification uses isolated processes and records the effective allocator
profile, complete observed peaks and retained owner bounds. System-allocator
runs check semantics but explicitly skip native allocation qualification.
Critical-allocation classification requires an injection-enabled native build;
injection need not be armed. Without it, native operation bounds and bounds based
on all new allocations are still checked. Owners that require the critical
subset report that bound as unavailable and explicitly skip full qualification.
Use `ci-debug` for those additional checks; release timing remains a separate
profile. The protocol benchmarks label preflight, preflight plus native parsing, conversion,
serialization, complete payload decoding and framed decoding separately; compare
the same responsibility and include returned-owner cleanup. These checks do not
measure a socket, a connection, shard RSS or arbitrary caller-owned state.
