# Murmuration

**Distributed SQLite for a small mesh of servers**

Every server runs a node. The nodes mesh through a built-in sync service and share one database.
Each table says how its rows spread: unique through one leader, copied to every node, or written
to only a few nodes, so storage does not have to grow on every server. Reads stay local and plain SQL.

- 👑 **Coordinated:** unique data such as user names; one leader orders the writes and hands over on failure or update
- 🌐 **Global:** copied to every node, the newest write wins
- 🧩 **Partitioned:** only n+1 nodes keep a row, yet every node finds it; for messages, keys and files
- 🏠 **Local:** stays on its node
- 🔐 **Sync service:** mutual TLS between nodes with their own keys, no certificate authority; add a node with `invite` → `join`
- ⚙️ **One config file:** each table and its type in [murmuration.example.toml](murmuration.example.toml)

## Types

<img src="docs/types.svg" width="100%" alt="The four table types: coordinated writes via the leader, replicated global to all nodes, replicated partitioned to 2 holders, local stays on the node">

- **`coordinated`**
  - Writes: any node; the sync service forwards the write to the leader
  - Copies: all nodes
  - Two writes at once: the first wins, the second is rejected
  - Example: user names · built on ★ [openraft](https://github.com/databendlabs/openraft)
- **`global`** (replicated)
  - Writes: any node
  - Copies: all nodes
  - Two writes at once: the newest wins
  - Fast mode: confirmed as soon as 2 holders have the row, then copied to all in the background
  - Example: profiles · built on ★ [Corrosion](https://github.com/superfly/corrosion)
- **`partitioned`** (replicated)
  - Writes: any node
  - Copies: n+1 holders (at least 2) chosen by hash(key), or named nodes
  - Rows are only added or removed, never changed, so there are no conflicts
  - `take` hands a row out exactly once; `consume` removes it on every holder
  - If a holder stops, the remaining holder copies its rows to the next one
  - Example: messages · built on own code
- **`local`**
  - Writes: this node · Copies: none
  - Example: statistics · built on ★ [rusqlite](https://github.com/rusqlite/rusqlite)

★ = existing, maintained Rust library.

<details>
<summary>Terms</summary>

- **Node:** one server in the mesh. Every node knows every other node.
- **Leader:** the one node that orders coordinated writes. If it stops or is updated, the others elect a new one.
- **Holder:** a node that keeps a copy of a partitioned row. Any node can compute the holders from the row's key.

</details>

## Layers

<img src="docs/layers.svg" width="100%" alt="Application on top of Murmuration, which uses the sync service to reach the next node over mutual TLS, on top of SQLite">

Built on ★ [openraft](https://github.com/databendlabs/openraft), ★ [Corrosion](https://github.com/superfly/corrosion), ★ [rusqlite](https://github.com/rusqlite/rusqlite), ★ [rustls](https://github.com/rustls/rustls), ★ [tokio](https://github.com/tokio-rs/tokio) and ★ [tonic](https://github.com/hyperium/tonic).

## Configuration

One file per node; only `[node]` differs between nodes. Every option once, in [murmuration.example.toml](murmuration.example.toml):

```toml
[node]
id       = "fsn-1"                # unique name of this node
listen   = "0.0.0.0:7400"         # sync service, mutual TLS
data_dir = "/var/lib/murmuration" # one SQLite file per type
key      = "node.key"             # created on first start

[cluster]
voters = 5                        # coordinated: at most 5 nodes vote, chosen by latency
seeds  = ["fsn-1.example.net:7400", "hel-1.example.net:7400"]

[tables.account]
type = "coordinated"

[tables.profile]
type = "global"
fast = true                       # confirmed after 2 copies, then sent to all

[tables.message]
type   = "partitioned"
key    = "recipient"              # holders = hash(recipient)
copies = 2                        # n+1: survives 1 lost node (minimum)
take   = true                     # a row is handed out once
files  = true                     # a file follows each row
# holders = ["fsn-1", "hel-1"]    # instead of key and copies: named nodes

[tables.stat]
type = "local"                    # also the default for tables not listed
```

## Under the hood

<details>
<summary><b>Security</b></summary>

#### Who may connect

- **Own key per node:** every node creates its key pair on first start. There is no certificate authority.
- **Mutual TLS only:** a node accepts a connection only from a key in the member list.

#### Membership

- **Add:** `murmuration invite` on the leader, then `murmuration join <token>` on the new node. The leader signs the new key into the member list.
- **Remove:** `murmuration remove <id>`.
- **Update:** `murmuration leave` hands over leadership first, so writes continue.

</details>

<details>
<summary><b>Limits</b></summary>

- **Size:** built for up to about 100 nodes; every node keeps a link to every other node.
- **Coordinated writes:** all pass through one leader, as fast as a single server, not faster.
- **Global tables:** Corrosion runs as its own process next to each node.

</details>
