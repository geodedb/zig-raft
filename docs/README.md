# raft Documentation

## Overview

A standalone Raft consensus library in Zig 0.15.1+. Implements the full Raft paper (Ongaro & Ousterhout, 2014) plus pre-vote, joint consensus membership changes, snapshotting, and chunked snapshot transfer.

## Resources

- [Design Spec](superpowers/specs/2026-03-21-raft-design.md) — full requirements, data types, and architecture
- [Implementation Plan](superpowers/plans/2026-03-21-raft-implementation.md) — phased build plan
- [CLAUDE.md](../CLAUDE.md) — build commands, module layout, and design constraints

## When the storage refuses to open

`FileStorage.init` fails, and leaves the files as they are, when `hard_state`,
`snapshot.meta` or `entries.wal` is damaged. The node may have voted, or
acknowledged entries, that it could no longer account for.

`entries.wal` can also be refused (`WalCorrupted`) after an ordinary power loss
while several entries were being written: the disk may have kept a later one
and lost an earlier one. That cannot be told from damage to entries this node
had acknowledged, so the way out is the same.

- In a cluster with a majority of healthy nodes: remove the node with a
  membership change, move its directory away, and add it as a new member with
  a new id and an empty directory. An empty directory under the old id is not
  safe: the node could vote twice in a term, and entries counted on its copy
  could be lost. For the same reason never cut the log at the damage (the wal
  library's `salvage_corrupt_records`) and let the node vote again under its
  old id.
- Without a healthy majority, or on a single node: restore the directory and
  the state machine from the same backup, on every node.

An error from `advancePersist()` is different: call it again, or restart the
node. Do not send that Ready's messages before a call succeeded.

## Quick Links

- [Installation](../README.md#installation)
- [Contributing](../CONTRIBUTING.md)
- [Security](../SECURITY.md)
- [Changelog](../CHANGELOG.md)
