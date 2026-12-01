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
- 🕊️ **Stray:** write-once, instant local write, background copies; scales with parity (measured below), reads without. E.g. messages.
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

<img src="docs/hammer.svg?v=138b1112" width="946" alt="Hammer on 16 Hetzner nodes with two kill -9. Murmur 6699dd1, clean links: accepted 1,111,276, lost 0, failed sends 22,651, worst p99 516.1 ms, most copies owed by one node 196. Murmur 9078f29, clean links: accepted 1,111,316, lost 0, failed sends 22,662, worst p99 529.5 ms, most copies owed by one node 13,612. Murmur 9078f29, lossy link: accepted 1,110,711, lost 0, failed sends 22,680, worst p99 6,654.0 ms, most copies owed by one node 391. Rows per second on 6699dd1, two passes: 7,009 and 6,876 on 4 nodes, 13,366 and 13,243 on 8, 17,654 and 17,619 on 12, 22,373 and 22,130 on 16, below the linear line.">

16 Hetzner nodes (2 vCPU) in six places ran the Yo hub on Murmur. Four load hosts sent 45 messages per second on each of 28 routes for 15 minutes, 2 copies per message. `kill -9` hit one node in Ashburn, then the leader in Falkenstein; both restarted after a minute. Three runs on two Murmur commits:

| | 6699dd1, clean links | 9078f29, clean links | 9078f29, lossy link |
|---|---:|---:|---:|
| accepted / **lost** / received twice | 1,111,276 / **0** / 0 | 1,111,316 / **0** / 0 | 1,110,711 / **0** / 0 |
| failed sends, all through the killed nodes | 22,651 | 22,662 | 22,680 |
| skipped by the load host (late, or 16 sends open) | 73 | 22 | 609 |
| worst route p99 | 516.1 ms | 529.5 ms | 6,654 ms |
| slowest message, through a killed node | 62.3 s | 62.3 s | 62.3 s |
| most copies owed by one node | 196 | 13,612 | 391 |

- **Links:** 400 pings each from one Hillsboro node to five others, before and after. Clean: 0 % lost. Lossy: 8.25 % and 5.5 % to Singapore. Loss during the test was not measured.
- **Backlog:** the 13,612 is one sample, 8 s after the leader's restart; the next was 17. Cause unknown. Nodes were sampled every 9 to 12 s, so shorter spikes may be missing.
- **Received twice** is counted until the run's drain ended; a later repeat would not show.
- **Scaling is sublinear:** about **3.2x the rows on 4x the nodes** (6699dd1, two passes: 7,009 and 6,876 rows/s on 4 nodes, 22,373 and 22,130 on 16; 0 errors). Send-only, 60 s per step, each load host sends only within its region, and the machine mix changes with size. The lossy run has only its 4-node steps: at 8 a CPU sample was missing.

<img src="docs/performance.svg?v=99572d34" width="878" alt="stray on one node without parity against plain SQLite: read by id 92 %, writes one by one 86 %, 64 at once 73 %. synced: agreed via the leader, more nodes do not make these writes faster.">

**Synced** writes all pass the leader, so more nodes do not make them faster. Plain SQLite uses the same rows, WAL and `synchronous=NORMAL`. Data and generators: [docs/bench](docs/bench).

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

#### What is not protected

- **Every member is fully trusted:** the majority vote protects against failures, not against a taken-over node. Such a node can change and delete synced data, delete stray rows, and invite or remove nodes. Encrypt and sign what must survive that in your app.

</details>

<details>
<summary><b>Sync service</b></summary>

What travels between the nodes, all of it over the one mutual-TLS port.

#### Synced tables: to every node, through the leader

| Field | What it is |
|---|---|
| log position | leader term and index: the one order every node applies |
| SQL base | the SQL index a write was prepared on; if another write came first, it is prepared again |
| schema change | the SQL text of `CREATE`, `ALTER`, `DROP` |
| row change | a SQLite changeset. Insert and delete: all columns. Update: the primary key and, for each changed column, its old and new value |

A node that is too far behind gets a snapshot instead: the whole `app.db`, its SQL index and the member list.

#### Stray tables: only to the nodes that hold the row

| Field | What it is |
|---|---|
| id | table and row id, never reused |
| value | the row's columns as JSON |
| file | the row's file, streamed after the row (only if it has one) |
| nodes | the node ids the app named, or none: then the holders follow from a hash of the row id |
| written | time of the write |
| deleted | time of the delete. The value and the file are removed, the rest stays as a tombstone |

A repair sends only id and deleted first; the other node asks for what it does not have.

#### Member list: to every node, through the leader

| Field | What it is |
|---|---|
| member | id, name, zone, address, public key |
| removed keys | keys of removed nodes; they need a new invite to come back |
| invites | public key and expiry of every open invite |
| heirs and names | which node took over a removed node's rows, and which node a name means |

#### Not synced

Local tables (`local.db`), each node's private key and its config file. A node also keeps its own notes on which copies it still owes.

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
