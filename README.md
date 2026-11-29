# Murmuration

**Distributed SQLite for a small mesh of servers, with its own sync service, files included**

Every server runs a node. The nodes mesh through a built-in sync service and share one database; each table says how its rows spread. Reads stay local and plain SQL.

> **Example: a messenger with three hubs, in Europe, the US and Asia.**
>
> - Alice signs up in Europe as `alice`; the leader makes sure no hub hands out that name a second time.
> - She sends Bob, who lives on the US hub, a photo. Message and photo go straight to the Europe and US hubs; Asia stores nothing.
> - Two hubs hold them, so losing one loses nothing.
> - Bob travels to Tokyo and connects to the Asia hub. It finds the message on the US hub and fetches it.

- 👑 **Synchronized:** unique or changed rows, e.g. user names; one leader orders every write, automatic handover
- 🕊️ **Roaming:** records with their own unique id, e.g. a message and its file; any node writes them straight to a few mailbox nodes or to all, no leader needed, and any node finds them
- 🏠 **Local:** stays on its node
- 🔐 **Sync service:** mutual TLS, own key per node, no CA; `invite` → `join`; files follow their row
- ⚙️ **One config file:** [murmuration.example.toml](murmuration.example.toml)

## How it works

<img src="docs/murmuration.svg" width="900" alt="One node: the application on top of Murmuration with its three table types (synchronized via the leader, roaming straight to n+1 nodes, local), the sync service with mutual TLS to the next node, and SQLite">

Built on ★ [openraft](https://github.com/databendlabs/openraft) (leader), ★ [rusqlite](https://github.com/rusqlite/rusqlite) (storage), ★ [rustls](https://github.com/rustls/rustls) (mutual TLS), ★ [tokio](https://github.com/tokio-rs/tokio) (async runtime) and ★ [tonic](https://github.com/hyperium/tonic) (node messages) (★ = existing, maintained Rust library).

<details>
<summary>Terms</summary>

- **Node:** one server in the mesh. Every node knows every other node.
- **Leader:** the one node that orders synchronized writes. If it stops or is updated, the others elect a new one.
- **Holder:** a node that keeps a copy of a roaming row. Any node can compute the holders from the row's key.

</details>

## Examples

One config file per node; only `[node]` differs. Every option is in [murmuration.example.toml](murmuration.example.toml).

- 🖥️ **A node:** its name, the address of its sync service, its data folder and key. Five of the closest nodes elect the leader.

  <details>
  <summary>toml</summary>

  ```toml
  [node]
  id       = "fsn-1"                # unique name in the mesh
  listen   = "0.0.0.0:7400"         # address of the sync service
  data_dir = "/var/lib/murmuration" # one SQLite file per table type
  key      = "node.key"             # own key, created on first start

  [cluster]
  voters = 5                        # the closest nodes elect the leader
  seeds  = ["fsn-1.example.net:7400", "hel-1.example.net:7400"]  # first contact at start
  ```

  </details>

- 👑 **User names:** must be unique, so every write goes through the leader; the same for profiles that change.

  <details>
  <summary>toml</summary>

  ```toml
  [tables.account]
  type = "synchronized"
  ```

  </details>

- ✉️ **A message:** goes at once to the nodes where its sender and its recipient live, and later, when nothing is waiting, to all nodes.

  <details>
  <summary>toml</summary>

  ```toml
  [tables.message]
  type   = "roaming"
  key    = ["sender", "recipient"]  # their home nodes keep it first
  parity = 1                        # one extra copy per home: survives a lost node
  spread = "all"                    # later, in the background, every node
  ```

  </details>

- 🔑 **One-time keys:** live on the owner's nodes; `DELETE … RETURNING` hands each key to exactly one caller.

  <details>
  <summary>toml</summary>

  ```toml
  [tables.prekey]
  type = "roaming"
  key  = "device"
  ```

  </details>

- 📢 **An announcement:** a copy on every node at once.

  <details>
  <summary>toml</summary>

  ```toml
  [tables.announcement]
  type   = "roaming"
  parity = "all"
  ```

  </details>

- 🗄️ **An audit log:** kept on two fixed nodes.

  <details>
  <summary>toml</summary>

  ```toml
  [tables.audit]
  type    = "roaming"
  holders = ["fsn-1", "hel-1"]
  ```

  </details>

- 🏠 **Statistics:** stay on their node; also the default for tables not listed.

  <details>
  <summary>toml</summary>

  ```toml
  [tables.stat]
  type = "local"
  ```

  </details>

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
