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
- 🔐 **Sync service:** mutual TLS, own key per node, no CA; files follow their row
- ➕ **Add a node:** `invite`, then `join` on the new one; the leader signs its key and it catches up on its own
- 🩹 **Self-healing:** if a node fails, its rows are copied to the next holder and a new leader takes over; a returning node catches up; `leave` hands over first, for updates
- ⚙️ **One config file:** [murmuration.example.toml](murmuration.example.toml)

## How it works

<img src="docs/murmuration.svg" width="900" alt="One node: the application on top of Murmuration with its three table types (synchronized via the leader, roaming straight to n+1 nodes, local), the sync service with mutual TLS to the next node, and SQLite">

Built on ★ [openraft](https://github.com/databendlabs/openraft) (leader), ★ [rusqlite](https://github.com/rusqlite/rusqlite) (storage), ★ [rustls](https://github.com/rustls/rustls) (mutual TLS), ★ [tokio](https://github.com/tokio-rs/tokio) (async runtime) and ★ [tonic](https://github.com/hyperium/tonic) (node messages) (★ = existing, maintained Rust library).

<details>
<summary>Terms</summary>

- **Node:** one server in the mesh. Every node knows every other node.
- **Leader:** the one node that orders synchronized writes. If it stops or is updated, the others elect a new one.
- **Home:** a node named in a roaming row's `store_on` column; **spares** are added on other nodes only when the homes alone do not reach the parity.

</details>

## Setup

Every node runs the same `murmuration` binary with its own `murmuration.toml` (or the file in `MURMURATION_CONFIG`).

```sh
cargo install --git https://github.com/chriopter/Murmuration

# first node: starts the mesh and becomes the leader
murmuration start

# on any running node: a one-time token for the next one
murmuration invite

# on the new node: joins with the token; the leader signs its key, it catches up on its own
murmuration join <token>

# later restarts
murmuration start
```

Update a node: `murmuration leave` hands over its work, then update and `start` again. Retire one for good: `murmuration remove <id>`.

## Examples

<table>
<tr><td>👤&nbsp;<b>User creation</b><br>Unique names: written through the leader.</td><td><pre>[tables.account]
type = &quot;synchronized&quot;</pre></td></tr>
<tr><td>✉️&nbsp;<b>Messages</b><br>Stored on the sender's and recipient's nodes; survives losing 30% of nodes, at least 2. Later copied to all.</td><td><pre>[tables.message]
type     = &quot;roaming&quot;
store_on = [&quot;from_node&quot;, &quot;to_node&quot;]
parity   = { share = &quot;30%&quot;, min = 2 }
eventually = &quot;all&quot;</pre></td></tr>
<tr><td>📎&nbsp;<b>Attachments</b><br>Large files on two fixed storage nodes: either one may fail (parity 1), and they are never copied everywhere.</td><td><pre>[tables.attachment]
type     = &quot;roaming&quot;
store_on = [&quot;fsn-1&quot;, &quot;hel-1&quot;]
parity   = 1</pre></td></tr>
<tr><td>📊&nbsp;<b>Statistics</b><br>Stay on their node.</td><td><pre>[tables.stat]
type = &quot;local&quot;</pre></td></tr>
</table>

## Configuration

One file per node; only `[node]` differs. Full example: [murmuration.example.toml](murmuration.example.toml).

| Section | Option | Meaning |
|---|---|---|
| `[node]` | `id` | unique name in the mesh |
|  | `listen` | address of the sync service |
|  | `data_dir` | one SQLite file per table type |
|  | `key` | own key, created on first start |
| `[cluster]` | `voters` | how many of the closest nodes elect the leader |
|  | `seeds` | nodes to contact at start |
| `[tables.NAME]` | `type` | `synchronized`, `roaming` or `local` (default) |
| roaming only | `store_on` | where the row is stored: node names (`["fsn-1", "hel-1"]`) or columns that hold node names (`["from_node", "to_node"]`) |
|  | `parity` | how many lost nodes a row survives, like RAID: a number (`1`), a share of the mesh (`"30%"`), `{ share = "30%", min = 2 }` or `"all"` (the default); the `store_on` nodes count, spares are added only if they are not enough |
|  | `eventually` | `"all"`: later, in the background, every node gets a copy; does not count toward parity |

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
