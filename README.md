# Murmuration

**Distributed SQLite for a small mesh of servers**

Every server runs a node. The nodes mesh through a built-in sync service and share one database.
Each table says how its rows spread: changed through one leader, or written straight to a few nodes,
so storage does not have to grow on every server. Reads stay local and plain SQL.

- 👑 **Synchronized:** unique or changed rows, e.g. user names; one leader orders every write, automatic handover
- 🕊️ **Roaming:** not synchronized; rows with their own id, only added and removed, e.g. an incoming message; written straight to its mailbox nodes or to all, found from any
- 🏠 **Local:** stays on its node
- 🔐 **Sync service:** mutual TLS, own key per node, no CA; `invite` → `join`
- ⚙️ **One config file:** [murmuration.example.toml](murmuration.example.toml)

## Types

<img src="docs/table-kinds.svg" width="100%" alt="The three table types: synchronized writes via the leader, roaming writes straight to the holders, local stays on the node">

<details>
<summary>Terms</summary>

- **Node:** one server in the mesh. Every node knows every other node.
- **Leader:** the one node that orders synchronized writes. If it stops or is updated, the others elect a new one.
- **Holder:** a node that keeps a copy of a roaming row. Any node can compute the holders from the row's key.

</details>

## Layers

<img src="docs/node-layers.svg" width="100%" alt="Application on top of Murmuration, which uses the sync service to reach the next node over mutual TLS, on top of SQLite">

Built on ★ [openraft](https://github.com/databendlabs/openraft) (leader), ★ [rusqlite](https://github.com/rusqlite/rusqlite) (storage), ★ [rustls](https://github.com/rustls/rustls) (mutual TLS), ★ [tokio](https://github.com/tokio-rs/tokio) (async runtime) and ★ [tonic](https://github.com/hyperium/tonic) (node messages) (★ = existing, maintained Rust library).

## Configuration

One file per node; only `[node]` differs between nodes. Every option once, in [murmuration.example.toml](murmuration.example.toml):

```toml
[node]
id       = "fsn-1"                # this node's name, unique in the mesh
listen   = "0.0.0.0:7400"         # address of the sync service
data_dir = "/var/lib/murmuration" # one SQLite file per table type
key      = "node.key"             # this node's key, created on first start

[cluster]
voters = 5                        # nodes that elect the leader, the closest ones
seeds  = ["fsn-1.example.net:7400", "hel-1.example.net:7400"]  # first contact at start

[tables.account]
type = "synchronized"             # unique rows: through the leader

[tables.profile]
type = "synchronized"             # changed rows: through the leader

[tables.message]
type   = "roaming"                # not synchronized: no leader, never changed
key    = "recipient"              # column that picks the holders (the mailbox nodes)
copies = 2                        # holders per row; 2 survives one lost node
take   = true                     # each row is handed out only once
files  = true                     # each row carries a file
# copies  = "all"                 # instead: a copy on every node
# holders = ["fsn-1", "hel-1"]    # instead of key and copies: fixed nodes

[tables.stat]
type = "local"                    # stays on this node; default for tables not listed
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
- **Synchronized writes:** all pass through one leader, as fast as a single server, not faster.
- **Roaming rows are never changed:** a row that changes belongs in a synchronized table.

</details>
