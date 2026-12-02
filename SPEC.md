# Murmur guarantees

What each table mode promises, how the mesh behaves when things fail, and where the limits are. Every statement here is meant to have a test; if code and this page disagree, one of them is a bug.

Murmur only talks to Murmur of the same version, so this page describes behaviour, not a wire protocol. Every member must run the same version. Mixed versions are not supported, so a mesh cannot be updated one node at a time.

## Terms

- **Node:** one server; it has one key pair and a `zone`. Its **id** is derived from its key and never changes; its **name** (`[node] id` in the TOML) is a label that a later node may take again.
- **Voters:** the `voters` closest nodes; they elect the leader and confirm synced writes. Every other node follows.
- **Holder:** a node that keeps a copy of a stray row.
- **Confirmed:** the call returned `Ok`.

## Synced tables

1. **One order:** every write goes through the leader and is applied on every node in the same order.
2. **Confirmed means agreed:** a write is confirmed once a majority of voters have it in their log. It is never lost afterwards while a majority of voters keep their disks.
3. **Atomic:** `transaction_synced` applies all its statements or none.
4. **Unique stays unique:** constraints such as `UNIQUE` are checked in that one order, so two nodes can never both win the same name.
5. **Read your writes:** after a confirmed write, a read on the same node sees it, also on a follower; a follower waits up to 5 s to apply it. If it cannot, the write fails with `TimedOut` although the leader confirmed it: it ran, do not send it again; a read after `read_barrier` succeeds here sees it.
6. **Leader loss:** while a new leader is elected (2–4 s), synced writes fail with a retryable error; reads keep working locally. A write, invite or admission (also one waiting for another membership change), or the membership change of a remove, on a leader that no majority answers fails after 4 s without one, with `TimedOut`: its outcome is unknown, it may still be committed. So does a write whose entry a change of leader discarded from this node's log, and a write, invite or admission whose leader stops (`stop`, `leave`, an older copy, or its Raft alone) after it took the entry; one that still waited in the leader's queue fails with `NotConnected`. Murmur tries a write again on its own only if it never entered the log. A write sent on from a follower fails with `NotConnected` or `WouldBlock` only when it provably did not run: no connection to the leader could be set up, or the leader answered so. If the connection breaks after the request may have reached the leader, the error is `TimedOut`. Sending a write again is safe after `NotConnected` and `WouldBlock`; after `TimedOut` only if it is idempotent, or after a read shows it did not run.
7. **Read barrier:** a local read sees what this node has applied, which may be behind other nodes. After `read_barrier()` returns, on any member, every synced write confirmed anywhere before the call is applied on this node, so a read that follows sees it (linearizable). It writes nothing to the log: the leader confirms with one round to a majority of voters that it still leads (Raft ReadIndex) and names its commit index, and this node waits until it applied that index. It fails like a write: `TimedOut` when no majority answers the leader within 4 s, `NotConnected` when no leader is known or reachable within 5 s of the call (a leader that is gone or steps down is left for the next one until then), or when this node cannot catch up within 5 s after that. A leader cut off from the others cannot pass it. Callers that arrive while a round is out share the next round; waiting for it counts against their own 5 s.
8. **Speed:** a write waits for the round trip from the leader to a majority of voters, not to the farthest node.

## Stray tables

1. **Unique ids, never changed:** a stray row is written once and only ever deleted. A row that changes belongs in a synced table.
2. **Instant confirm:** a write is confirmed once the first holder, normally the writing node, has it committed. No other node is asked.
3. **Parity after:** the remaining copies are made in the background, in batches, until the table's parity rule holds:
   - at least `parity.nodes` copies, or `parity.share` of all nodes, whichever is larger,
   - in at least `parity.zones` zones,
   - first on the nodes the app names for this write (`put_stray(table, row, &["tok-1"])`), the rest picked by a hash of the row id: spread evenly and the same on every node, so any node can compute a row's holders,
   - no parity keys: every node.
4. **Placement is stored as ids:** names given to `put_stray` resolve to node ids at write time. A removed node gets one heir; its rows, and rows addressed to its name while it was gone, are held and found via that heir. A name taken again by a new node gets a new id.
5. **Readable everywhere:** any node can read any row. A read by id or a `query_stray` asks the hinted nodes (names or ids, following heirs) first; without hints a read by id asks at most 8 nodes and otherwise returns an "incomplete" error instead of a wrong "not found", and a query asks every reachable member and marks the page incomplete if one is missing. Hinted point reads and deletes can continue beyond eight peers, in groups of at most eight per lookup. A miss cannot establish absence if a registered member was unreachable, a member that answered knows members this node does not, or the search was truncated; this also applies to files. A found row or tombstone can answer immediately.
6. **Files follow their row:** a row's file is stored, copied and deleted with it, and streamed on read.
7. **Deletes stick:** a delete leaves only the ID, timestamps, slot and placement metadata. The payload and file are removed. A late copy can not bring the row back: a tombstone stays for at least 24 hours, and beyond that while any member is out of reach, for as long again after its return (one minute to 12 hours), and for 48 hours after a member was removed. Removal times are the leader's, kept in the member list, so every member counts from the same moment, also one that was away then or joined later. A removed node may join again with its data dir, or hand over what it holds, for 23 hours; after that it needs an empty one and a new key. A wall clock set forward is noticed, and every member then counts as just back. A dead member that is not removed therefore keeps all later tombstones on every node. `delete_stray_many` deletes many rows with one batch per holder, with the same guarantee per row. `forget_local` drops only this node's copy.
8. **Events:** `subscribe` reports every row written or deleted on this node.

## Local tables

Stay on their node. Never copied, never read by other nodes.

## Membership

- **Found:** a node founds a new mesh only when told (`--new-mesh`); `start` on an empty data dir without an invite fails instead of founding a second mesh.
- **Join:** `invite` on any node gives a token; its key is single-use and expires after 24 hours. The leader signs the new node's key into the member list; the new node then catches up on its own.
- **Leave:** `leave` hands over leadership and this node's stray copies first, then stops. Writes continue. A voter's `leave` is refused while the other voters that answer, leaving ones not counted, are no majority of all voters, before it hands over and again before it stops; the error names the numbers. While leaving, `leaving()` is true so the app can send clients elsewhere.
- **Remove:** `remove <id>` of a voter is refused unless a majority of the voters left, and of the voters now, answers, asked before and again right before the change; the error names the numbers and the voters that do not answer. A voter lost after that leaves the change pending until it is back. It takes a dead node out and gives it one live heir; its stray copies are rebuilt from the other holders. A removed node that still runs (cut off, not dead) confirms no more writes as soon as a member tells it, within about two seconds of contact, and hands everything it holds to the members, rows it confirmed while cut off included: a row one member cannot store (a failing disk, a copy it released there on purpose) goes to the next, and only a row that contradicts one with the same id is given up. Until then no copy it acknowledges stands in for a copy at a current holder. `start` of a removed data dir says how many rows (deletes included) were not handed over; joining from that data dir saves them.
- **Refused for good:** `start`, `join` and `found` fail with `PermissionDenied` exactly when trying again with the same data dir, key and token cannot succeed: the data dir is an older copy, the node was removed (also with rows not handed over yet), its key was a member whose disk is gone, it was removed too long ago to return with its data dir, or the invite names a leader this data dir does not know. A spent or expired invite is refused in the TLS handshake already and is not told apart from a network error (kind `Other`). The data dir unreadable to this user is `PermissionDenied` as well, from the OS. Failures that may pass keep `NotConnected`, `TimedOut` or `WouldBlock`. `Node::fault` tells why a running node stopped on its own: it found that its data dir is an older copy (it stops at once), or it was removed and has handed over the rows only it held. Then it says `PermissionDenied` with the text `start` would give; it stays `None` while the node runs and after its owner's `stop`.
- **Retries are safe:** a join retried after a lost answer, or during an election, is taken as joined. `join` itself tries for up to 60 s; when it gives up with `TimedOut`, the same invite admits the same node (same key, name and address: give `join` the same listen address, not port 0) for 5 minutes after it was used. `join` asks the member that issued the invite; while that member is not the leader it cannot take the join, and the join times out unless leadership returns to it.
- **Lost disk:** a member key whose data dir is gone may join again only as a repeat of its own join, within 5 minutes, while it is no voter and the leader has not heard the node run (what other members heard is not asked). Anything else is refused with `PermissionDenied`: remove the member and join with a new key and an empty data dir. A data dir restored from a backup is treated the same way once it is found out (see Durability).
- **Brief outages:** `[cluster] repair_grace_secs` (default 60; 0 disables it) delays moving settled stray rows to substitutes after a holder becomes unreachable. New rows and deletes use live substitutes immediately. If a second holder fails leaving only one live copy, repair starts immediately. After expiry ordinary repair resumes. A return inside grace catches up missing work. A copy or tombstone can leave the delivery queue only after acknowledgements from every current ideal holder or a durable record of which holders are still owed that version. Returning holders wake those records even after a writer restart. A substitute stays until hand-back is acknowledged; `forget_local` returns a retryable error while delivery is pending. Restarting an observer preserves its original deadline; intentional departure and removal do not wait.
- **Suspicion:** a member that stops answering is normally suspected by every router within 5 s: it misses the leader's heartbeats for 2 s and two of three other members cannot reach it, none can. Suspicion is a routing hint (`suspected_members`): reads, first copies and files try other members first, and a query leaves a suspect out and marks its page incomplete. It ends with the first answer. Liveness, placement, copies, repair, grace and membership do not use it, and it cannot establish absence. Losses, an election or fewer than two reachable witnesses can delay it; the regular liveness timeout then applies. Measured in one process on one machine (debug build, the dead member cut off in both directions): with 20 and 40 members every member suspected it after 2.6–3.3 s, a dead leader included. Not yet measured in the cloud.
- **Repair:** a node that hears of a newer member list than its own (every answer names it) fetches it from a member; a returning node catches up synced data from the log and stray copies from its peers. A full repair check runs every hour; after a peer comes back only the rows it touches are checked.

## Transport

- On Linux, outgoing and accepted mesh sockets request BBR before the TLS handshake. An unprivileged hub can select it when the kernel provides `bbr` (`net.ipv4.tcp_available_congestion_control`) and permits it (`net.ipv4.tcp_allowed_congestion_control`). The system default may remain CUBIC. If selection fails the socket keeps its default and the process logs once. Other platforms keep their default.
- Mesh peers use separate, lazily opened TLS/TCP connections for Raft and membership control versus application data, queries, file and snapshot transfers.

- One port per node: mutual TLS with the node's own key, no certificate authority.
- A node accepts a connection only from a member key, or from an unexpired invite key.

## Durability

- The background checkpointer normally uses PASSIVE. Above 128 MiB of live WAL frames it may attempt RESTART, with a 75 ms budget for waiting on locks. If a reader holds its snapshot indefinitely, SQLite must retain the frames it needs: ongoing writes can grow the WAL without limit. A blocked restart with at least 512 MiB of live frames emits one warning per sustained growth episode. Releasing the reader allows recycling; an idle, caught-up WAL larger than 64 MiB is truncated. These are policy thresholds, not hard caps on disk usage or I/O latency.

- SQLite in WAL mode with `synchronous=NORMAL`; queued writes are committed in batches, and WAL checkpoints run in the background, not inside a commit.
- A crashed process loses nothing confirmed.
- A data dir restored from an older copy (backup, VM snapshot) neither starts nor joins, and a running one stops, once a member it reaches has heard of a later state of it: every start, and every 30 s, writes a new mark to disk (fsync) before anybody hears of it, and the members remember the last one. Not detected: a copy younger than the last mark (up to 30 s without a restart); a copy that reaches only members that heard nothing of this node since the copy was taken; all nodes restored together; a copy of the founding node taken while it was still the only member: it knows no other member to ask, starts alone as its own majority and accepts writes beside the mesh that grew from it. Nothing in such a copy can tell it apart from a founder that never had company, so keeping it away from the network is up to whoever restores it. If a copy did run against members that knew nothing newer, those members later name its run to the original and the original is refused as well: both runs of that identity stop, and the member is removed and joins again with a new key. A running node stops taking and sending Raft entries, also on streams already open, and installs no snapshot, from the moment it learns that it is an older copy.
- A power cut can drop a node's last commits:
  - synced data survives while a majority of voters kept theirs;
  - a stray row confirmed only on that node, before its parity copies left, can be lost.

## Limits

- **Size:** up to about 100 nodes; every node keeps a link to every other node.
- **Synced writes:** all pass through one leader; keep synced tables for rare, small writes.
- **Placement is the app's call:** Murmur puts rows where the app says; moving them when users move is up to the app.
- **One version:** all members run the same version; no rolling updates.
- **No return from a lost or restored disk:** such a node is removed and joins anew with a new key and an empty data dir.
- **Founder backup:** a copy of the founding node taken while it was the only member cannot be detected (see Durability).
