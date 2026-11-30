# Murmur guide

How to run a mesh and use it from Rust. What each call guarantees is in [SPEC.md](../SPEC.md).

## 1. Run a mesh

### Install

```sh
cargo install --git https://github.com/chriopter/murmur
```

This installs the `murmur` binary. For the library, add it to your app:

```toml
[dependencies]
murmur = { git = "https://github.com/chriopter/murmur" }
```

### Configure

One `murmur.toml` per node; only `[node]` differs between nodes. The binary reads `murmur.toml` from the working directory, or the file named in `MURMUR_CONFIG`. Full example: [murmur.example.toml](../murmur.example.toml).

```toml
[node]
id       = "fra-1"            # unique name in the mesh
zone     = "eu"               # where it stands
listen   = "0.0.0.0:7400"     # the one sync port
data_dir = "/var/lib/murmur"  # SQLite files and the Raft log
key      = "node.key"         # created on first start

[cluster]
voters = 5
seeds  = ["fra-1.example.net:7400"]

[tables.account]
type = "synced"

[tables.message]
type   = "stray"
schema = "CREATE TABLE IF NOT EXISTS message(id TEXT PRIMARY KEY, from_node TEXT, to_node TEXT, body TEXT)"

[tables.message.parity]
min_nodes       = 2
preferred_nodes = ["from_node", "to_node"]
```

### Start, grow, shrink

| Step | Where | Command |
|---|---|---|
| First node | new server | `murmur start --new-mesh` (becomes leader) |
| Invite | any node | `murmur invite` prints a token: single use, valid 24 h |
| Join | new server | `murmur join <token>`; it catches up on its own |
| Update a node | that node | `murmur leave`, update, `murmur start` |
| Retire a dead node | any node | `murmur remove <id>` |

`invite`, `leave` and `remove` talk to the running node over `admin.sock` in `data_dir`.

### Network

- Open one TCP port per node, the `listen` port, between all nodes.
- Every node links to every other node, so all nodes must reach each other.
- No certificates to manage: each node has its own key; the leader signs new keys into the member list.

### Files on disk

| File in `data_dir` | Holds |
|---|---|
| `app.db` | synced tables |
| `stray.db` | stray rows and their bookkeeping |
| `local.db` | local tables |
| Raft log | the synced write log |
| `node.key` | the node's private key; keep it, back it up |

All SQLite files run in WAL mode. They can be opened read-only with `sqlite3` for debugging.

## 2. Use it from Rust

### Start a node

```rust
use murmur::{Config, Node, Row, Value};

let cfg = Config::from_toml(&std::fs::read_to_string("murmur.toml")?)?;
let node = Node::found(cfg).await?;        // First node of a new mesh
```

Use `Node::join(cfg, token)` to add a server and `Node::start(cfg)` to restart a node with its saved roster.

All calls return `std::io::Result`. Errors that may pass on retry keep their `io::ErrorKind`: `NotConnected`, `TimedOut`, `WouldBlock` (for example during a leader election); a missing row is `NotFound`.

### Synced: unique and ordered

Plain SQL through the leader. Create tables the same way.

```rust
node.execute_synced("CREATE TABLE IF NOT EXISTS account(name TEXT UNIQUE, key BLOB)", &[]).await?;

let r = node
    .execute_synced("INSERT INTO account(name, key) VALUES (?1, ?2) RETURNING rowid",
                    &[Value::Text("alice".into()), Value::Blob(key)])
    .await?;
// r.changes == 1, r.rows holds the RETURNING rows
```

Several statements in one atomic step:

```rust
node.transaction_synced(vec![
    ("UPDATE prekey SET taken = 1 WHERE id = ?1".into(), vec![Value::Integer(7)]),
    ("INSERT INTO lookup_log(user) VALUES (?1)".into(), vec![Value::Text("bob".into())]),
]).await?;
```

A `UNIQUE` conflict fails the write on every node the same way, so the name goes to exactly one caller.

### Stray: fast, placed by parity

A stray row has an `id`, its columns as a JSON object in `value`, and optionally a file. With a `schema` in the config, the columns land in a real SQL table you can query.

```rust
node.put_stray("message", Row {
    id: "m-01J9…".into(),
    value: r#"{"from_node":"fra-1","to_node":"tok-1","body":"Yo"}"#.into(),
    blob: None,
}).await?;                                 // returns once the first copy is committed
```

**Where a row goes is decided per row.** `preferred_nodes = ["from_node", "to_node"]` names *columns*; each row's own values pick its nodes. The row above lands on `fra-1` and `tok-1`; the next message, from `nyc-1` to `syd-1`, lands there. The app decides, row by row, by what it writes into those columns. Fixed node names (`["fra-1"]`) work too.

If the rule needs more copies than the row names (say `min_nodes = 3` with two preferred nodes, or both columns name the same node), the extra holders come from a hash of the row id: spread evenly over all nodes, like round robin, but without a counter, so every node can work out on its own where any row lives.

Large files are streamed:

```rust
node.put_stray_reader("attachment", row, tokio::fs::File::open(path).await?).await?;
let mut file = node.open_stray_file_from("attachment", &id, None).await?;
```

Reads:

```rust
// one row by id; hint the nodes likely to hold it, e.g. the recipient's node
let row = node.get_stray_from("message", &id, &[tok_id]).await?;

// a query over the stray SQL table, pinned to the nodes that hold these rows
let page = node
    .query_stray("message", "to_node = ?1", &[Value::Text("tok-1".into())], "id", 100)
    .await?;
if !page.complete { /* some holder was unreachable; retry or show what you have */ }
```

Deletes:

```rust
node.delete_stray_on("message", &id, &[tok_id]).await?;   // removes every copy, leaves a tombstone
for result in node.delete_stray_many("message", &["id-1", "id-2"], &[tok_id]).await {
    result?; // one result per ID, in request order
}
node.forget_local("message", &id)?;                       // drops only this node's copy
```

### Local: this node only

Use the plain SQLite connection; synced tables are attached read-only.

```rust
let db = node.connection()?;
db.execute("CREATE TABLE IF NOT EXISTS local.stat(day TEXT, n INTEGER)", [])?;
let n: i64 = db.query_row("SELECT count(*) FROM synchronized.account", [], |r| r.get(0))?;
```

Schemas: `synchronized` (read-only), `stray`, `local`.

### Events

```rust
let mut events = node.subscribe("message");
while let Ok(e) = events.recv().await {
    // e.kind: Inserted or Deleted, e.id, e.columns
}
```

Use it to wake long polls when a row arrives on this node.

### Mesh state

```rust
node.id();            // this node
node.leader();        // current leader, if any
node.members();       // every node: id, name, zone, live
node.leave().await?;  // hand over and stop
```

## 3. Choosing a mode

| Data | Mode | Why |
|---|---|---|
| user names, accounts, keys taken once | synced | must be unique, changes rarely |
| messages, uploads, events with their own id | stray with parity | written once, many, should be near sender and recipient |
| small things every node should have, e.g. announcements | stray without parity | instant write, copied everywhere |
| counters, rate limits, caches | local | only this node cares |

Rule of thumb: if a row changes after it is written, it is synced. If it is written once and there are many, it is stray.
