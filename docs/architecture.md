# Architecture and state transitions

## Identity layers

A display key such as `default/catalog` selects competing exports; it is not an identity. The local service identity is `(cluster_id, service_uid)`. Each mutation produces a higher export epoch, while each endpoint carries its own instance generation. This separation allows an operator to withdraw and recreate a display name without a delayed message reviving the old service or an old health lease certifying a new process.

## Discovery snapshots

The discovery layer serves an immutable `Snapshot` per local service. A snapshot is keyed by the store's service revision and update timestamp: an unchanged service is answered from memory without re-reading the endpoint table, while a changed revision rebuilds the canonical view in one consistent read. Ports are ordered by name and endpoints by UID, matching the export digest's canonical order, so the same service content always yields the same digest. Because the digest depends only on content — never on cache state, map iteration or prior read order — a cache miss, an invalidation or a process restart rebuilds the identical digest.

Handing a snapshot to a reader returns a frozen value: later mutations build a new revision and never alter a snapshot already exported.

## Incremental endpoint changes

Endpoint changes are deltas, not whole-set replacements. A single-instance update upserts or deletes only the endpoint UIDs it names inside its own transaction, so two concurrent changes to different endpoints both survive; neither rewrites the other's rows. A full replacement reads the current generation and writes in one transaction, so a stale read-modify-write cannot erase an endpoint added in between. The returned service is read after the writes in the same transaction, so it reflects the committed result including any concurrent change that serialized first.

## Delivery boundary

The producer writes the same serialized export record into one outbox per peer. Sequences are allocated independently because one consumer can be partitioned while another remains current. The consumer first persists an inbox row. Its contiguous acknowledgement stays unchanged until the row has updated the remote export view, created a decision revision, replaced the import and endpoint references, written a receipt and changed the inbox status within one SQLite transaction.

This order makes a receive-only success safe to retry. A producer that loses the HTTP response sends the same sequence and digest again. A different digest for an existing sequence is corruption and stops the stream. A sequence gap also stops the source, preventing an old contract from arriving after and overwriting a newer contract.

## Multi-source decisions

Peer priority and cluster ID give a deterministic first source. Other sources join only when their canonical port contract matches. Compatible endpoints with the same UID, address and instance generation are coalesced, while their source references remain separate. An incompatible reuse of an endpoint UID is rejected for that source. Every decision is stored as an immutable revision before the import head moves.

## Projection and cleanup

The import is a read model for a namespace/name key. `endpoint_sources` records which source service and export epoch keep each endpoint alive. A withdrawal updates the source record and recalculates the entire key. Deleting one source therefore preserves an endpoint used by another source, and deleting the final source removes the import. The receipt is part of the same transaction, so a visible withdrawal receipt always corresponds to the projected result.

## Probes

An HTTP probe is keyed by source cluster, service UID, export epoch, endpoint UID, endpoint instance generation and port name. The tuple is intentionally more specific than an address. A new contract, source or process gets no health status until it is checked. The `/healthz` request goes to the selected target port and stores its bounded lease; consumers expose the result beside the imported endpoint.

## Migration

Schema version 1 recorded fixed imported rows without delivery logs, export epochs or source reference tables. Its executable writer is `cmd/legacy-fixture`. The upgrade groups the original rows by source service, creates epoch 1 source exports, reconciles each display key, projects endpoint ownership and records one receipt per source. Schema version 2 gains generation-bound probe leases in version 3. The database cluster identity is retained throughout and prevents accidental attachment to another cluster process.
