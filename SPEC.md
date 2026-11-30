# Murmur guarantees

What each table mode promises, how the mesh behaves when things fail, and where the limits are. Every statement here is meant to have a test; if code and this page disagree, one of them is a bug.

Murmur only talks to Murmur of the same version, so this page describes behaviour, not a wire protocol.

## Terms

- **Node:** one server; it has one key pair and a `zone`.
- **Voters:** the `voters` closest nodes; they elect the leader and confirm synced writes. Every other node follows.
- **Holder:** a node that keeps a copy of a stray row.
- **Confirmed:** the call returned `Ok`.

## Synced tables

1. **One order:** every write goes through the leader and is applied on every node in the same order.
2. **Confirmed means agreed:** a write is confirmed once a majority of voters have it in their log. It is never lost afterwards while a majority of voters keep their disks.
3. **Atomic:** `transaction_synced` applies all its statements or none.
4. **Unique stays unique:** constraints such as `UNIQUE` are checked in that one order, so two nodes can never both win the same name.
5. **Read your writes:** after a confirmed write, a read on the same node sees it, also on a follower; a follower waits up to 5 s to catch up, then returns a retryable error.
6. **Leader loss:** while a new leader is elected (2–4 s), synced writes fail with a retryable error; reads keep working locally.
7. **Speed:** a write waits for the round trip from the leader to a majority of voters, not to the farthest node.

## Stray tables

1. **Unique ids, never changed:** a stray row is written once and only ever deleted. A row that changes belongs in a synced table.
2. **Instant confirm:** a write is confirmed once the first holder, normally the writing node, has it committed. No other node is asked.
3. **Parity after:** the remaining copies are made in the background, in batches, until the parity rule holds:
   - at least `min_nodes` copies, in at least `min_zones` zones,
   - or `share` of all nodes, whichever is larger,
   - `preferred_nodes` first (node names, or columns that hold node names), the rest picked by a hash of the row id: spread evenly over the nodes and the same on every node, so any node can compute a row's holders,
   - no parity block: every node.
4. **Readable everywhere:** any node can read any row. A read by id asks the hinted or preferred holders first; without a hint it asks at most 8 nodes and otherwise returns an "incomplete" error instead of a wrong "not found".
5. **Files follow their row:** a row's file is stored, copied and deleted with it, and streamed on read.
6. **Deletes stick:** a delete leaves a tombstone, so a late copy can not bring the row back. `forget_local` drops only this node's copy.
7. **Events:** `subscribe` reports every row written or deleted on this node.

## Local tables

Stay on their node. Never copied, never read by other nodes.

## Membership

- **Found:** a node founds a new mesh only when told (`--new-mesh`); `start` on an empty data dir without an invite fails instead of founding a second mesh.
- **Join:** `invite` on any node gives a token; its key is single-use and expires after 24 hours. The leader signs the new node's key into the member list; the new node then catches up on its own.
- **Leave:** `leave` hands over leadership and this node's stray copies first, then stops. Writes continue.
- **Remove:** `remove <id>` takes a dead node out; its stray copies are rebuilt from the other holders.
- **Repair:** a returning node catches up synced data from the log and stray copies from its peers. A full repair check runs every hour; after a peer comes back only the rows it touches are checked.

## Transport

- One port per node: mutual TLS with the node's own key, no certificate authority.
- A node accepts a connection only from a member key, or from an unexpired invite key.

## Durability

- SQLite in WAL mode with `synchronous=NORMAL`.
- A crashed process loses nothing confirmed.
- A power cut can drop a node's last commits:
  - synced data survives while a majority of voters kept theirs;
  - a stray row confirmed only on that node, before its parity copies left, can be lost.

## Limits

- **Size:** up to about 100 nodes; every node keeps a link to every other node.
- **Synced writes:** all pass through one leader; keep synced tables for rare, small writes.
- **Placement is the app's call:** Murmur puts rows where the app says; moving them when users move is up to the app.
