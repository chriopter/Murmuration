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
- 🔐 **Sync service:** one port, mutual TLS 1.3 with ML-KEM-1024 only, ML-DSA-87 key per node, no CA
- ➕ **Nodes:** `authorize` / `join`, `leave` / `remove`; joins signed by an operator key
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

<img src="docs/performance.svg?v=7e050f3e" width="878" alt="stray with parity (2 copies, 2 zones): rows per second grow with nodes, 6.5k on 4 to 22.7k on 16 (Hetzner, sublinear). stray on one node without parity against plain SQLite: read by id 92 %, writes one by one 86 %, 64 at once 73 %. synced: agreed via the leader, more nodes do not make these writes faster.">

Plain SQLite uses the same rows, WAL and `synchronous=NORMAL`. Data and generators: [docs/bench](docs/bench).

**10 million messages** on 16 Hetzner nodes (2 vCPU, six places, Murmur 6699dd1), 3,533 per second for 50 minutes, with three `kill -9`, one of them the leader:

| | |
|---|---:|
| accepted and received | 10,545,843 |
| **lost** / received twice / wrong recipient | **0** / 0 / 0 |
| failed sends, all to the killed nodes | 54,174 (0.5 %) |
| worst p99 of a route, same node | 0.8 s |
| worst p99 of a route, across continents | 3.7 s |
| most copies owed by one node, a minute after a restart; 43 s later gone | 261,868 |

A run of one million with a lossy link (5 to 8 % lost between Hillsboro and Singapore) also lost nothing, but its worst p99 was 6.7 s. Scaling is **not linear**: 3.5 times the rows on 4 times the nodes. Not tested here: network splits, lost disks and removing nodes under load.

## Setup and configuration

Murmur is a Rust library; your app runs the node in its own process.

1. **Add:** `murmur = { git = "https://github.com/chriopter/murmur" }` in `Cargo.toml`
2. **Configure:** one `murmur.toml` per server, see below
3. **Start:** Use `murmur::Node::found(cfg)` for the first node (`murmur start --new-mesh` in the CLI). Use `Node::join(cfg, &authorization)` to add a server and `Node::start(cfg)` to restart one.
4. **Grow:** `murmur node-key new` on the new server, `murmur authorize` with the operator key, `murmur join <file>`; `murmur leave` when a server leaves the mesh for good, `murmur remove <id> <generation>` for a dead node (`murmur members` lists both). To restart a node, stop its process and `murmur start` it

**Breaking:** this version uses ML-DSA-87 keys and operator authorizations instead of Ed25519 keys and invites. It reads no data dir, key or invite of an earlier version: set up an existing mesh anew, every node with an empty data dir and a new key.

### murmur.toml

Every option, with the four tables from the example:

```toml
# one per server; only [node] differs

[node]
id       = "fra-1"                  # unique name in the mesh
zone     = "eu"                     # where it stands; parity spreads over zones
listen   = "0.0.0.0:7400"           # the one sync port, mutual TLS
data_dir = "/var/lib/murmur"        # app.db, stray.db, local.db, Raft log
key      = "node.key"               # own key (murmur node-key new), never copied

[cluster]
mesh   = "example"                  # the mesh's name; join authorizations name it
# SHA-256 of each operator public key whose join authorizations count (murmur operator-key public)
operator_keys = ["0000000000000000000000000000000000000000000000000000000000000000"]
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
murmur operator-key new op.key   # on the operator's machine: prints the pin for operator_keys
murmur node-key new    # on a new server: its key, prints the key id
murmur authorize --operator-key op.key --node-pub <key id> --name fra-2 --via fra-1.example.net:7400=<key id of fra-1> --out fra-2.auth
murmur join fra-2.auth # on the new server, with an empty data dir
murmur leave           # leaving the mesh for good: hands over leadership and its copies (not for a restart)
murmur members         # id, generation, name, zone, live, retired of every member
murmur remove <id> <generation>  # retire a dead node: that admission of it only
murmur status          # members, this node, and "safe to upgrade: yes/no" with the reasons
```

</details>

More: [guide](docs/guide.md) (all calls, files, queries, events) · [SPEC.md](SPEC.md) (guarantees).

## Under the hood

<details>
<summary><b>Security</b></summary>

#### Who may connect

- **Own key per node:** ML-DSA-87, made on its machine (`murmur node-key new`); the file holds only the 32-byte seed, owner-readable, and is never copied. There is no certificate authority. The member list names a node by the SHA-256 of its public key.
- **Mutual TLS only:** TLS 1.3 with ML-KEM-1024 as the only key exchange (no X25519, no hybrid, nothing to downgrade to) and ML-DSA-87 certificates. A node accepts a connection only from a key in the member list, a removed key (to hand over), or a joiner whose certificate carries an operator authorization for exactly its key.
- **Operator key:** ML-DSA-87, kept in the operator's password manager. Every node's config pins its SHA-256 (`operator_keys`). It signs join authorizations; nodes never hold it.

#### Membership

- **Add:** `murmur node-key new` on the new server, `murmur authorize` on the operator's machine (key, name, members to join through, valid 1 hour by default), then `murmur join <file>` on the new server. The leader checks the operator's signature and that the key was never a member, then signs the new key into the member list. A key that was a member never joins again.
- **Remove:** `murmur members`, note the member's id and generation, then `murmur remove <id> <generation>`. Refused when the voters that answer would no longer be a majority. If it times out, it prints the exact command to repeat.
- **Restart:** stop the process and `murmur start` it; it catches up on its own, and a voter's absence costs at most an election. Not `murmur leave`: that retires the node for good, and its key never joins again.

#### What is not protected

- **Every member is fully trusted:** the majority vote protects against failures, not against a taken-over node. Such a node can change and delete synced data, delete stray rows, and remove nodes. Operator authorizations are checked by the members a joiner reaches and by the leader, not when the admission is applied (the log entry carries only the leader's signature): a taken-over node that becomes leader can admit any key that was never a member. Encrypt and sign what must survive that in your app.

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
| member | id, name, zone, address, key id (SHA-256 of the public key) |
| removed keys | key ids of removed nodes and when they were removed; they never join again |
| admissions | for 5 minutes, which authorization admitted a member: a join repeated after a lost answer gets the same answer |
| heirs and names | which node took over a removed node's rows, and which node a name means |

#### Not synced

Local tables (`local.db`), each node's private key, the operator key and the config file (with the operator pins). A node also keeps its own notes on which copies it still owes.

</details>

<details>
<summary><b>Limits</b></summary>

- **Size:** built for up to about 100 nodes; every node keeps a link to every other node.
- **Synced writes:** all pass through one leader; keep synced tables for rare, small writes.
- **Stray rows are never changed:** a row that changes belongs in a synced table.
- **Power loss:** SQLite runs in WAL mode with `synchronous=NORMAL`; a crashed process loses nothing, but a power cut can drop a node's last commits. Synced data survives as long as a majority of voters kept it.
- **Stray parity follows the write:** if a node dies in the moment before its new rows are copied, those rows are lost. Use synced where that is not acceptable.
- **Placement is the app's call:** Murmur places rows where the app says; moving them when users move is up to the app. Reads by id still find rows on other nodes; a lookup without a hint asks at most 8 nodes and otherwise reports it as incomplete.

Operational rules:

- **One version:** every member runs the same Murmur version. Mixed versions are not supported, so there are no rolling updates: a new version goes on all nodes together. Stop all nodes only when no node joined in the last 5 minutes.
- **Lost disk or backup:** a node that lost its data dir, or whose data dir was restored from a backup or VM snapshot, cannot come back as itself. Run `murmur members`, note its id and generation, run `murmur remove <id> <generation>`, then join it with a new key and an empty data dir. Its key alone is of no use.
- **Founder backup:** a copy of the first node, taken while it was the only member, cannot be detected. Started, it runs a second mesh of its own. Never start one.
- **Unknown outcome:** a synced write that fails with `TimedOut` may have run (also one the leader confirmed that this follower could not apply in time). It may also still run later, so a read that does not show it proves nothing. Send it again only if it is idempotent: the first statement of the transaction `INSERT OR ABORT INTO ops(id) VALUES(?)` with a client-chosen id, `ops` declared `CREATE TABLE ops(id TEXT PRIMARY KEY NOT NULL)` (without `NOT NULL` a NULL id is taken every time), so a second run fails and changes nothing (`OR ABORT` also holds if the column says `ON CONFLICT IGNORE`; `ON CONFLICT DO NOTHING` does not). `NotConnected` and `WouldBlock` mean it did not run.
- **Local reads can lag:** a read sees what this node has applied. Call `read_barrier()` first when it must see every write confirmed anywhere.
- **Refused for good:** `start` and `join` return `PermissionDenied` when no retry can help (no node key, older copy, removed node, a key that was a member, an authorization that is expired, for another key, name or mesh, or signed by an operator key nobody pins). Do not restart in a loop; tell the operator. `Node::fault()` says why a running node stopped on its own.
- **Removed nodes:** tombstones stay 48 hours after a removal. A removed key never joins again. Keep a removed node running until it has handed over (`handover_pending()` is `None`, `fault()` set), then stop it for good, and join the server anew with a new key and an empty data dir.
- **Majority first:** `remove` and `leave` of a voter are refused when the voters that answer would be no majority.
- **Failure detection:** every node suspected a dead member after 2.6–3.3 s, measured in one process on one machine with 20 and 40 members; not yet measured in the cloud. Suspicion only changes the order in which reads and copies try members, never membership or copies.

</details>

## Pilot operating rules

The full list, with the reasons, is in SPEC (Pilot operating rules).

- Join: `murmur node-key new` on the new server, `murmur authorize` (valid no longer than needed, two or more `--via` members), `murmur join <file>` with an empty data dir.
- The operator key lives in the password manager, never on a node; every node's config pins its SHA-256. Lost: make a new one, put its pin into every node's config over SSH, remove the old one, restart the nodes one at a time (stop the process, `murmur start`; never `murmur leave` for it).
- A removed or lost node rejoins only as a new node: new key, empty data dir, new authorization; never with an old data dir (backup, VM snapshot, removed node). A removed node that still runs stays running until `handover_pending()` is `None` and `fault()` is set; then stop it, and never start it again.
- Remove dead members promptly. Stop a removed node that still hands over 23 hours after its removal.
- One membership change at a time. Note id and generation (`murmur members`) before a remove. After `TimedOut`: `read_barrier()`, then `members()`; a member still listed proves nothing yet; repeat only `remove_id(id, generation)` (the CLI prints the command).
- Finish a failed leave (a member shown `retired`) before any other membership change; no `forget_local` on a retired node.
- No name reuse during recovery.
- Keep clocks on NTP. A correction of minutes or more: set every clock right, stop removed nodes that still hand over, and remove nothing and call no `forget_local` for 48 hours.
- Update by stopping all nodes, only when `murmur status` says `safe to upgrade: yes`. No rolling updates.
- Receipt ids are chosen before the first try, stable, and `NOT NULL`.
- During an election (about 6 s) local reads keep working, synced writes fail with a retryable error, and `read_barrier` fails after 5 s.
- Limits (SPEC): up to about 100 nodes, clock skew well under 25 h, and lost or restored disks never return.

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
