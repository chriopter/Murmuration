# Murmuration

**Distributed SQLite for a small mesh of servers, with its own sync service, files included**

Every server runs a node. The nodes mesh through a built-in sync service and share one database; each table says how its rows spread. Reads are plain SQL; a stray read also asks the nodes that hold the row.

> **Example: a messenger with three hubs, in Europe, the US and Asia.**
>
> - Alice signs up in Europe as `alice`; the leader makes sure no hub hands out that name a second time.
> - She sends Bob, who lives on the US hub, a photo. Message and photo go straight to the Europe and US hubs; Asia stores nothing.
> - Right after, a second hub gets a copy, so losing one loses nothing.
> - Bob travels to Tokyo and connects to the Asia hub. It finds the message on the US hub and fetches it.

- 👑 **Synced:** unique or changed rows, e.g. user names; one leader orders every write, automatic handover
- 🕊️ **Stray:** records with their own unique id, e.g. a message and its file; written to the nearest node and confirmed at once, readable from every node, copied to more nodes by a parity rule right after
- 🏠 **Local:** stays on its node
- 🔐 **Sync service:** mutual TLS, own key per node, no CA; files follow their row
- ➕ **Add a node:** `invite`, then `join` on the new one; the leader signs its key and it catches up on its own
- 🩹 **Self-healing:** if a node fails, its rows are copied to the next node and a new leader takes over; a returning node catches up; `leave` hands over first, for updates
- ⚙️ **One config file:** [murmuration.example.toml](murmuration.example.toml)

## How it works

<img src="docs/overview-2.svg" width="900" alt="One node: the application on top of Murmuration with its three table types (synced via the leader, stray on the nearest node first, local), the sync service with mutual TLS to the next node, and SQLite">

Built on ★ [openraft](https://github.com/databendlabs/openraft) (leader), ★ [rusqlite](https://github.com/rusqlite/rusqlite) (storage), ★ [rustls](https://github.com/rustls/rustls) (mutual TLS), ★ [tokio](https://github.com/tokio-rs/tokio) (async runtime) and ★ [tonic](https://github.com/hyperium/tonic) (node messages) (★ = existing, maintained Rust library).

<details>
<summary>Terms</summary>

- **Node:** one server in the mesh. Every node knows every other node.
- **Leader:** the one node that orders synced writes. If it stops or is updated, the others elect a new one.
- **Parity:** the rule for where a stray row is copied: how many nodes, how many zones, which nodes first.
- **Zone:** where a node stands, e.g. `eu`; set per node.

</details>

## Setup

```sh
cargo install --git https://github.com/chriopter/Murmuration
murmuration start           # first node, becomes leader
murmuration invite          # any node: token for the next one
murmuration join <token>    # new node joins and catches up
murmuration leave           # before an update: hands over leadership and its copies, then stops
murmuration remove <id>     # retire a node
```

Config: `murmuration.toml` next to it, or the file in `MURMURATION_CONFIG`.

## Examples

<table>
<tr><td>👤&nbsp;<b>User creation</b><br>Unique names: written through the leader.</td><td><pre>[tables.account]
type = &quot;synced&quot;</pre></td></tr>
<tr><td>✉️&nbsp;<b>Messages</b><br>On the sender's and recipient's nodes first, so each reads it nearby; at least 3 copies in 2 zones, or 30% of nodes.</td><td><pre>[tables.message]
type = &quot;stray&quot;

[tables.message.parity]
min_nodes       = 3
min_zones       = 2
share           = 0.3
preferred_nodes = [&quot;from_node&quot;, &quot;to_node&quot;]</pre></td></tr>
<tr><td>📎&nbsp;<b>Attachments</b><br>Large files on exactly two storage nodes.</td><td><pre>[tables.attachment]
type = &quot;stray&quot;

[tables.attachment.parity]
preferred_nodes = [&quot;fsn-1&quot;, &quot;hel-1&quot;]</pre></td></tr>
<tr><td>📊&nbsp;<b>Statistics</b><br>Stay on their node.</td><td><pre>[tables.stat]
type = &quot;local&quot;</pre></td></tr>
</table>

## Configuration

One file per node; only `[node]` differs. Full example: [murmuration.example.toml](murmuration.example.toml).

| Section | Option | Meaning |
|---|---|---|
| `[node]` | `id` | unique name in the mesh |
|  | `zone` | where the node stands, e.g. `eu` |
|  | `listen` | address of the sync service |
|  | `data_dir` | one SQLite file per table type |
|  | `key` | own key, created on first start |
| `[cluster]` | `voters` | how many of the closest nodes elect the leader |
|  | `seeds` | nodes to contact at start |
| `[tables.NAME]` | `type` | `synced`, `stray` or `local` (default) |
| `[tables.NAME.parity]`<br>stray only; without it every node has a copy | `min_nodes` | at least this many nodes have a copy (default: the number of `preferred_nodes`) |
|  | `min_zones` | spread over at least this many zones |
|  | `share` | or this share of all nodes, e.g. `0.3`, or `1.0` for every node; the larger count wins |
|  | `preferred_nodes` | copies go here first: node names (`["fsn-1"]`) or columns holding node names (`["from_node", "to_node"]`); without it, the nodes picked by a hash of the row id |

## Under the hood

<details>
<summary><b>Security</b></summary>

#### Who may connect

- **Own key per node:** every node creates its key pair on first start. There is no certificate authority.
- **Mutual TLS only:** a node accepts a connection only from a key in the member list.

#### Membership

- **Add:** `murmuration invite` on any node, then `murmuration join <token>` on the new node. The leader signs the new key into the member list.
- **Remove:** `murmuration remove <id>`.
- **Update:** `murmuration leave` hands over leadership and its stray copies first, so writes continue.

</details>

<details>
<summary><b>Limits</b></summary>

- **Size:** built for up to about 100 nodes; every node keeps a link to every other node.
- **Synced writes:** all pass through one leader, as fast as a single server, not faster.
- **Stray rows are never changed:** a row that changes belongs in a synced table.
- **Stray parity follows the write:** if a node dies in the moment before its new rows are copied, those rows are lost. Use synced where that is not acceptable.
- **Placement is the app's call:** Murmuration places rows where the app says; moving them when users move is up to the app. Reads still find rows anywhere.

</details>
