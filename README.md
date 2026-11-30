<h1 align="center">Murmur</h1>

<p align="center"><img src="docs/logo-5.svg?v=4988592a" width="192" alt="Murmur: a starling seen from above, drawn by meshed nodes"></p>

<p align="center">
<b>Murmur is SQLite meshed across servers worldwide.<br>Each table picks its behaviour: synced by all nodes, or written locally and spread by parity rules. Automatic failover.</b><br><br>
<i>A murmuration is a flock of starlings moving as one.</i>
</p>

## Why?

I needed a distributed SQLite for the messenger Yo. Messages should go straight through an edge node in the region of sender and recipient. A database that agrees on every write first would add a round trip across the mesh to each message, and every node would store everything. Murmur agrees only where it must, on unique names, and keeps each message on a few nodes set by parity, so every new node adds capacity.

## Modes per table

<p align="center"><img src="docs/modes.svg?v=008eb3a7" width="770" alt="synced: the writing node sends to the leader, the leader to all nodes. stray: the writing node keeps it, parity copies it to some nodes, files included. local: stays on the writing node."></p>

- 👑 **Synced:** Raft-agreed by all nodes. Unique, slower; scales reads. E.g. user names.
- 🕊️ **Stray:** write-once, instant local write, background copies; scales linearly with parity, reads without. E.g. messages.
  - ⚖️ **Parity:** `parity.nodes` / `parity.share` (0.3 = 30 %), higher wins; round robin; default all nodes
  - 📍 **Placement:** `parity.zones` (eu, us); the app names nodes per write, e.g. the recipient's
  - 🔎 **Reads:** Murmur finds any record in one hop, wherever it is placed
- 🏠 **Local:** node-only; scales linearly. E.g. statistics.

## Example

A messenger in three locations, sender on Frankfurt:

<p align="center"><img src="docs/example-18.svg?v=c71354fe" width="878" alt="A messenger on three nodes; the sender is on Frankfurt. account, synced: all nodes agree. message with a file, stray, parity.nodes 2, the app names tok-1: written in Frankfurt, copied to Tokyo. news, stray: every node. stat, local: Frankfurt only."></p>

## Features

- 📎 **Files:** any size on stray records, e.g. attachments; stored where the record is
- 🔐 **Sync service:** one port, mutual TLS, key per node, no CA
- ➕ **Nodes:** `invite` / `join`, `leave` / `remove`
- 🩹 **Self-healing:** new leader in seconds, copies rebuilt, nodes catch up
- ⚙️ **One TOML config:** [murmur.example.toml](murmur.example.toml)

📖 **Docs:** [guide](docs/guide.md) (run a mesh, use it from Rust, pick a mode) · [SPEC.md](SPEC.md) (guarantees)

## How it works

Each server runs one node inside your app. The app talks plain SQL to its node; Murmur stores each table in its own SQLite file and the sync service carries changes to the other nodes over one mutual-TLS port.

<img src="docs/overview-5.svg?v=1aa0ee27" width="946" alt="One node: your app on top of Murmur, which routes each table; the sync service with one mutual-TLS port to the other nodes; SQLite files app.db, stray.db and local.db.">

Built on ★ [openraft](https://github.com/databendlabs/openraft) (leader), ★ [rusqlite](https://github.com/rusqlite/rusqlite) (storage), ★ [rustls](https://github.com/rustls/rustls) (mutual TLS), ★ [tokio](https://github.com/tokio-rs/tokio) (async runtime) and ★ [tonic](https://github.com/hyperium/tonic) (node messages) (★ = existing, maintained Rust library).

<details>
<summary>Terms</summary>

- **Node:** one server in the mesh. Every node knows every other node.
- **Leader:** the one node that orders synced writes. If it stops or is updated, the others elect a new one.
- **Parity:** the rule for where a stray row is copied: how many nodes, how many zones, which nodes first.
- **Zone:** where a node stands, e.g. `eu`; set per node.

</details>

### Performance

<picture><source media="(prefers-color-scheme: dark)" srcset="docs/bench/scaling-dark.svg"><img src="docs/bench/scaling-light.svg" width="760" alt="Yos per second by number of nodes: Hetzner 2,398 to 15,874 from 1 to 8 nodes, local RAM disk 3,523 to 21,064, AWS Lightsail 1,353 to 4,332 from 1 to 3 nodes; all close to the dashed linear line."></picture>

Each node adds about the same throughput: every write lands on one node, and its copies are spread by hash, so no node carries the others. Measured with the Yo hub (each message is a stray row with two copies) under a constant load per node, 0 errors in every point; the local 8-node point is limited by the load generator. Data and method: [docs/bench](docs/bench).

<picture><source media="(prefers-color-scheme: dark)" srcset="docs/bench/sqlite-dark.svg"><img src="docs/bench/sqlite-light.svg" width="760" alt="One node, stray without parity, against plain SQLite: read by id 716k vs 782k per second (92 %), single writes 65k vs 76k (86 %), 64 concurrent writes 137k vs 187k with group commit (73 %)."></picture>

A stray write on a node without copies is one SQLite INSERT; reads are a prepared SELECT on the node's own file. Plain SQLite uses the same rows, WAL and `synchronous=NORMAL`; "64 at once" compares against 64 callers sharing one group-commit writer. Run it: `cargo test --release --test vanilla_vs_murmur -- --ignored --nocapture`.

## Setup and configuration

Murmur is a Rust library; your app runs the node in its own process.

1. **Add:** `murmur = { git = "https://github.com/chriopter/murmur" }` in `Cargo.toml`
2. **Configure:** one `murmur.toml` per server, see below
3. **Start:** Use `murmur::Node::found(cfg)` for the first node (`murmur start --new-mesh` in the CLI). Use `Node::join(cfg, token)` to add a server and `Node::start(cfg)` to restart one.
4. **Grow:** `murmur invite` on any node, `murmur leave` before an update, `murmur remove <id>` for a dead node

### murmur.toml

Every option, with the four tables from the example:

```toml
# one per server; only [node] differs

[node]
id       = "fra-1"                  # unique name in the mesh
zone     = "eu"                     # where it stands; parity spreads over zones
listen   = "0.0.0.0:7400"           # the one sync port, mutual TLS
data_dir = "/var/lib/murmur"        # app.db, stray.db, local.db, Raft log
key      = "node.key"               # own key, created on first start

[cluster]
voters = 5                          # the closest nodes elect the leader
seeds  = ["fra-1.example.net:7400"] # nodes to contact at start

[tables.account]                    # synced: agreed by all nodes via the leader
type = "synced"

[tables.message]                    # stray: instant local write, copies follow
type   = "stray"
schema = "CREATE TABLE IF NOT EXISTS message(id TEXT PRIMARY KEY, body TEXT)"
parity.nodes = 3                    # at least 3 copies
parity.share = 0.3                  # or 30 % of all nodes; the higher wins
parity.zones = 2                    # in at least 2 zones

[tables.news]                       # stray without parity: every node holds every record
type = "stray"

[tables.stat]                       # local: stays on this node (the default)
type = "local"
```

<details>
<summary><b>Use it from Rust</b></summary>

```rust
let cfg = murmur::Config::from_toml(&std::fs::read_to_string("murmur.toml")?)?;
let node = murmur::Node::found(cfg).await?; // First node of a new mesh

node.execute_synced("INSERT INTO account(name) VALUES (?1)", &[murmur::Value::Text("alice".into())]).await?;
node.put_stray("message", murmur::Row {
    id: "m1".into(),
    value: r#"{"body":"Yo"}"#.into(),
    blob: None,
}, &["tok-1"]).await?;   // one copy on tok-1, the rest round robin
```

</details>

<details>
<summary><b>The murmur binary</b></summary>

```sh
cargo install --git https://github.com/chriopter/murmur
murmur invite          # on any node: a token for the next one (single use, 24 h)
murmur leave           # before an update: hands over leadership and its copies
murmur remove <id>     # retire a dead node
```

</details>

More: [guide](docs/guide.md) (all calls, files, queries, events) · [SPEC.md](SPEC.md) (guarantees).

## Under the hood

<details>
<summary><b>Security</b></summary>

#### Who may connect

- **Own key per node:** every node creates its key pair on first start. There is no certificate authority.
- **Mutual TLS only:** a node accepts a connection only from a key in the member list, or from an invite key: single use, valid for 24 hours.

#### Membership

- **Add:** `murmur invite` on any node, then `murmur join <token>` on the new node. The leader signs the new key into the member list.
- **Remove:** `murmur remove <id>`.
- **Update:** `murmur leave` hands over leadership and its stray copies first, so writes continue.

</details>

<details>
<summary><b>Limits</b></summary>

- **Size:** built for up to about 100 nodes; every node keeps a link to every other node.
- **Synced writes:** all pass through one leader; keep synced tables for rare, small writes.
- **Stray rows are never changed:** a row that changes belongs in a synced table.
- **Power loss:** SQLite runs in WAL mode with `synchronous=NORMAL`; a crashed process loses nothing, but a power cut can drop a node's last commits. Synced data survives as long as a majority of voters kept it.
- **Stray parity follows the write:** if a node dies in the moment before its new rows are copied, those rows are lost. Use synced where that is not acceptable.
- **Placement is the app's call:** Murmur places rows where the app says; moving them when users move is up to the app. Reads by id still find rows on other nodes; a lookup without a hint asks at most 8 nodes and otherwise reports it as incomplete.

</details>

## Development

<details>
<summary><b>Lines of code</b></summary>

<!-- loc -->
![Lines of code: per commit and by part](dev/loc-chart.png)
<!-- /loc -->

Redraw: `python3 -I dev/loc-chart.py`

</details>

**Later:**
- 👑 **Preferred leader:** `preferred_leader = "fra-1"`; leadership returns to that node while it is live, so one fast server takes the synced writes

## License

MIT, see [LICENSE](LICENSE).
