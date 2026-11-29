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
- **Holder:** a node that keeps a copy of a roaming row. Any node can compute the holders from the row's key.

</details>

## Examples

<table>
<tr><td>👤&nbsp;<b>User creation</b></td><td>Names must be unique, so the write goes through the leader; it answers at once if the name is taken.<details><summary>toml</summary><pre>[tables.account]
type = &quot;synchronized&quot;</pre></details></td></tr>
<tr><td>✉️&nbsp;<b>Message delivery</b></td><td>A message goes at once to the nodes where its sender and recipient live; later, when nothing is waiting, to all nodes. The recipient reads it, confirms it, then deletes it.<details><summary>toml</summary><pre>[tables.message]
type   = &quot;roaming&quot;
key    = [&quot;sender&quot;, &quot;recipient&quot;]  # their home nodes keep it first
parity = 1                        # one extra copy: survives a lost node
spread = &quot;all&quot;                    # later, in the background, every node</pre></details></td></tr>
<tr><td>📎&nbsp;<b>Distributing attachments</b></td><td>A photo follows its row through the sync service. Large files stay on the recipient's nodes only and never spread, to save space.<details><summary>toml</summary><pre>[tables.attachment]
type   = &quot;roaming&quot;
key    = &quot;recipient&quot;
parity = 1                        # two nodes keep the file</pre></details></td></tr>
<tr><td>🔑&nbsp;<b>Handing out one-time keys</b></td><td>Keys live on their owner's nodes; <code>DELETE … RETURNING</code> gives each key to exactly one caller.<details><summary>toml</summary><pre>[tables.prekey]
type = &quot;roaming&quot;
key  = &quot;device&quot;</pre></details></td></tr>
<tr><td>📢&nbsp;<b>Announcements</b></td><td>A copy on every node at once.<details><summary>toml</summary><pre>[tables.announcement]
type   = &quot;roaming&quot;
parity = &quot;all&quot;</pre></details></td></tr>
<tr><td>🗄️&nbsp;<b>Audit log</b></td><td>Kept on two fixed nodes.<details><summary>toml</summary><pre>[tables.audit]
type    = &quot;roaming&quot;
holders = [&quot;fsn-1&quot;, &quot;hel-1&quot;]</pre></details></td></tr>
<tr><td>📊&nbsp;<b>Statistics</b></td><td>Stay on their node; also the default for tables not listed.<details><summary>toml</summary><pre>[tables.stat]
type = &quot;local&quot;</pre></details></td></tr>
</table>

One config file per node; only `[node]` differs. Every option is in [murmuration.example.toml](murmuration.example.toml).

<details>
<summary>Node setup</summary>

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
