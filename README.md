# Murmuration

One SQLite database, shared by a small group of servers (up to about 100).
Every table has a type. The type decides who writes a row and which servers keep a copy.
Reads are always answered from the local copy.

## Terms

| Term   | Meaning |
|--------|---------|
| Node   | One server in the group. Every node knows every other node. |
| Leader | The one node that orders coordinated writes. If it stops or is updated, the others elect a new one. |
| Holder | A node that keeps a copy of a partitioned row. Any node can compute the holders from the row's key. |

## Types

| Type | Writes | Copies | Example | Built on |
|------|--------|--------|---------|----------|
| `coordinated` | any node, forwarded to the leader | all nodes | user names | ★ [openraft](https://github.com/databendlabs/openraft) |
| `global` (replicated) | any node | all nodes | profiles | ★ [Corrosion](https://github.com/superfly/corrosion) |
| `partitioned` (replicated) | any node | 2 nodes, a share of nodes, or named nodes | messages | own code |
| `local` | this node | none | statistics | ★ [rusqlite](https://github.com/rusqlite/rusqlite) |

★ (in the layer diagram `*`) = existing, maintained Rust library.

![The four table types: coordinated writes via the leader, replicated global to all nodes, replicated partitioned to 2 holders, local stays on the node](docs/types.svg)

- **coordinated:** two writes at once: the first wins, the second is rejected. Use it for anything that must be unique.
- **global:** the newest write wins.
- **partitioned:** rows are only added or removed, never changed, so there are no conflicts.
  `take` hands a row out exactly once (one-time keys). `consume` removes a row on every holder.
  If a holder stops, the remaining holder copies its rows to the next one.
- **Fast mode:** a global write can start as a partitioned one. It is confirmed as soon as 2 holders have it,
  then copied to all other nodes in the background.

## Layers

```
┌────────────────────────────────────────────────┐
│ Application    reads and writes with SQL       │
└────────────────────────┬───────────────────────┘
┌────────────────────────┴───────────────────────┐
│ Murmuration    sends each write by table type  │
│                                                │
│   coordinated  * openraft                      │
│   global       * Corrosion                     │
│   partitioned    own code                      │
│   local        * rusqlite                      │
└────────────────────────┬───────────────────────┘
┌────────────────────────┴───────────────────────┐   mutual TLS   ┌──────────────┐
│ Sync service   * rustls  * tokio  * tonic      │<──────────────>│ Sync service │
└────────────────────────┬───────────────────────┘                │  next node   │
┌────────────────────────┴───────────────────────┐                └──────────────┘
│ SQLite         one file per type  * rusqlite   │
└────────────────────────────────────────────────┘
```

## Security

- Every node has its own key pair. There is no certificate authority.
- Nodes talk only over mutual TLS. A node accepts a connection only from a key in the member list.
- Adding a node: run `murmuration invite` on the leader, then `murmuration join <token>` on the new node.
  The leader signs the new node's key into the member list.
- Removing a node: `murmuration remove <id>`. Updating a node: `murmuration leave`, which hands over
  leadership first.

## Configuration

One file per node. Only `[node]` differs between nodes. Each table is listed with its type;
a table that is not listed is local.
The full example is [murmuration.example.toml](murmuration.example.toml):

```toml
[node]
id       = "fsn-1"
listen   = "0.0.0.0:7400"
data_dir = "/var/lib/murmuration"
key      = "node.key"

[cluster]
voters = 5
seeds  = ["fsn-1.example.net:7400", "hel-1.example.net:7400"]

[tables.account]
type = "coordinated"

[tables.profile]
type = "global"
fast = true

[tables.message]
type   = "partitioned"
key    = "recipient"
copies = 2

[tables.prekey]
type   = "partitioned"
key    = "device_id"
copies = 2
take   = true

[tables.attachment]
type   = "partitioned"
key    = "id"
copies = "30%"
files  = true

[tables.audit]
type    = "partitioned"
key     = "id"
holders = ["fsn-1", "hel-1"]

[tables.stat]
type = "local"
```

## Limits

- Built for up to about 100 nodes; every node keeps a link to every other node.
- All coordinated writes pass through one leader. That is as fast as a single server, not faster.
- Global tables use Corrosion, which runs as its own process next to each node.
