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
key      = "node.key"         # murmur node-key new; the founder's is made on its first start

[cluster]
mesh          = "example"     # the mesh's name; join authorizations name it
operator_keys = ["<64 hex>"]  # SHA-256 of each operator public key (murmur operator-key public)
voters = 5
seeds  = ["fra-1.example.net:7400"]

[tables.account]
type = "synced"

[tables.message]
type   = "stray"
schema = "CREATE TABLE IF NOT EXISTS message(id TEXT PRIMARY KEY, to_user TEXT, body TEXT)"
parity.nodes = 2         # at least 2 copies
parity.share = 0.3       # or 30 % of all nodes; the higher wins
parity.zones = 2         # in at least 2 zones
```

### Start, grow, shrink

| Step | Where | Command |
|---|---|---|
| Operator key | operator's machine, once | `murmur operator-key new op.key` prints the pin for `operator_keys`; keep the file's seed in a password manager, not on a node |
| First node | new server | `murmur start --new-mesh` (becomes leader; makes its key) |
| Node key | new server | `murmur node-key new` prints the key id (`murmur node-key public` again later) |
| Authorize | operator's machine | `murmur authorize --operator-key op.key --node-pub <key id> --name <name> --via <host:port>=<key id of a member> [--via ...] [--valid 1h] --out <file>` |
| Join | new server | `murmur join <file>` with an empty `data_dir`; it catches up on its own |
| Restart a node | that node | stop the process (the service manager), then `murmur start`; not `murmur leave`, which retires the node for good |
| Update Murmur | every node | all nodes together; members must run the same version, so no node-by-node updates. First `murmur status` must say `safe to upgrade: yes` |
| List the members | any node | `murmur members`: id, generation, name, zone, live, retired |
| Retire a dead node | any node | `murmur remove <id> <generation>`, both from `murmur members` |
| Replace a lost or restored disk | any node, then that server | `murmur remove <id> <generation>`, then a new key, a new authorization and `murmur join <file>` with an empty `data_dir` |
| Replace the operator key | every node | new `murmur operator-key new`, its pin into `operator_keys` of every node, the old pin out, restart each node: stop the process, `murmur start` (no `leave`) |

`members`, `status`, `leave` and `remove` talk to the running node over `admin.sock` in `data_dir`; `operator-key` and `authorize` need no node and no config (`authorize` takes `--mesh`, or reads it from the config if there is one). A `remove` that times out prints the command to repeat once `murmur members` still lists the member.

`remove` and `leave` of a voter are refused when the voters that answer, without that node, would be no majority; the error names the numbers and the voters that do not answer. A removed node may hand over what it holds for 23 hours; its key never joins again: keep it running until it has handed over, then stop it and join the server anew with a new key, an empty data dir and a new authorization. Tombstones stay 48 hours after a removal. See SPEC, Pilot operating rules.

### Network

- Open one TCP port per node, the `listen` port, between all nodes.
- Every node links to every other node, so all nodes must reach each other.
- No certificates to manage: each node has its own ML-DSA-87 key; the leader signs new keys into the member list after it checked the operator's authorization.
- TLS 1.3 with ML-KEM-1024 only: a peer that offers no ML-KEM-1024 (X25519 only, or a hybrid only) gets no handshake.

### Files on disk

| File in `data_dir` | Holds |
|---|---|
| `app.db` | synced tables |
| `stray.db` | stray rows and their bookkeeping |
| `local.db` | local tables |
| Raft log | the synced write log |
| `node.key` | the node's ML-DSA-87 seed (32 bytes, mode 0600); it belongs to this machine and this data dir, never copy it |

Do not restore a data dir from a backup or snapshot: once the members have heard of a later state of the node, the old copy is refused ("older copy"). Remove the member and join with an empty data dir and a new key. The same holds for a lost disk: the old key without its data dir is refused, except to repeat its own join within 5 minutes. Above all, never start a copy of the first node taken before others joined: it knows no other member, so nothing can refuse it, and it runs a second mesh of its own with its own writes, which cannot be merged back.

All SQLite files run in WAL mode. They can be opened read-only with `sqlite3` for debugging.

## 2. Use it from Rust

### Start a node

```rust
use murmur::{Config, Node, Row, Value};

let cfg = Config::from_toml(&std::fs::read_to_string("murmur.toml")?)?;
let node = Node::found(cfg).await?;        // First node of a new mesh
```

Use `Node::join(cfg, &authorization)` to add a server (`murmur::Authorization::from_text` reads the file `murmur authorize` wrote; `murmur::OperatorKey::authorize` makes one in code, `Node::contact()` gives a member to name in its `via`) and `Node::start(cfg)` to restart a node with its saved roster. `murmur::new_node_key(path)` makes a node key.

All calls return `std::io::Result`. Errors that may pass on retry keep their `io::ErrorKind`: `NotConnected`, `TimedOut`, `WouldBlock` (for example during a leader election); a missing row is `NotFound`. A synced write that failed with `NotConnected` or `WouldBlock` did not run and can be sent again; one that failed with `TimedOut` may have run, or may still run later: a read that does not show it proves nothing. Send it again only if running it twice does no harm: keep receipts in a table such as `CREATE TABLE ops(id TEXT PRIMARY KEY NOT NULL)` (without `NOT NULL` a NULL id is taken every time), and make the first statement of the transaction `INSERT OR ABORT INTO ops(id) VALUES(?)` with an id chosen by the client before the first try, so that a second run fails on it and, all or nothing, changes nothing. Write `OR ABORT`: a column declared `ON CONFLICT IGNORE` or `REPLACE` would otherwise skip the duplicate and let the rest run again. That includes a write the leader confirmed but this follower could not apply within 5 s, and a write whose leader stopped while committing it. `start` and `join` refuse with `PermissionDenied` when no retry can help (no node key, an older copy of the data dir, a removed node, a key that was a member, a data dir that already has a member list, an authorization that is expired, for another key, name or mesh, or signed by an operator key that is not pinned): a service manager should not restart then, but tell the operator. A running node that stops on its own says why in `node.fault()`.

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
    value: r#"{"to_user":"bob","body":"Yo"}"#.into(),
    blob: None,
}, &["tok-1"]).await?;                     // returns once the first copy is committed
```

**Where a row goes is decided per write.** The last argument names nodes, e.g. the recipient's home node: the row above lands on `tok-1` (the writing node keeps the first copy). Pass `&[]` for hash placement only. Names resolve to node ids at write time, so a row stays findable when its node is removed (its heir takes over) or its name is reused by a new node.

If the rule needs more copies than the write names (say `parity.nodes = 3` with one named node), the extra holders come from a hash of the row id: spread evenly over all nodes, like round robin, but without a counter, so every node can work out on its own where any row lives.

Large files are streamed:

```rust
node.put_stray_reader("attachment", row, tokio::fs::File::open(path).await?, &["tok-1"]).await?;
let mut file = node.open_stray_file_from("attachment", &id, None).await?;
```

Reads:

```rust
// one row by id; hint the nodes likely to hold it (names or ids), e.g. the recipient's node
let row = node.get_stray_from("message", &id, &["tok-1"]).await?;

// a query over the stray SQL table; hints ask those nodes (and their heirs), &[] asks every member
let page = node
    .query_stray("message", "to_user = ?1", &[Value::Text("bob".into())], "id", 100, &["tok-1"])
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

### Reads that must see everything

A local read sees what this node has applied, which may be behind. When it must see every synced write confirmed anywhere, call `read_barrier()` first. It writes nothing to the log and fails like a write: `TimedOut` when the leader has no majority, `NotConnected` when no leader answers within 5 s of the call.

```rust
node.read_barrier().await?;
let n: i64 = node.connection()?.query_row("SELECT count(*) FROM synchronized.account", [], |r| r.get(0))?;
```

### Mesh state

```rust
node.id();            // this node
node.leader();        // current leader, if any
node.read_barrier().await?; // every synced write confirmed before is visible to local reads now
node.members();       // every node: id, name, zone, live, generation, retired (a leave or remove not ended)
node.leave().await?;  // hand over and stop
node.fault();         // Some(PermissionDenied) once it stopped on its own: an older copy, or removed and handed over
```

## 3. Choosing a mode

| Data | Mode | Why |
|---|---|---|
| user names, accounts, keys taken once | synced | must be unique, changes rarely |
| messages, uploads, events with their own id | stray with parity | written once, many, should be near sender and recipient |
| small things every node should have, e.g. announcements | stray without parity | instant write, copied everywhere |
| counters, rate limits, caches | local | only this node cares |

Rule of thumb: if a row changes after it is written, it is synced. If it is written once and there are many, it is stray.
