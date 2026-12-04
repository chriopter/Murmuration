use murmur::{Config, Node, Parity, Row, Table};
use rusqlite::{Connection, params};
use serde::Serialize;
use std::{
    path::{Path, PathBuf},
    sync::{Arc, Barrier, Mutex},
    time::{Duration, Instant},
};

const N: usize = 4096;
const TRIALS: usize = 5;
const CLIENTS: usize = 64;
const SCHEMA: &str = "
CREATE TABLE IF NOT EXISTS mail(id TEXT PRIMARY KEY, to_user TEXT, body BLOB);
CREATE TRIGGER IF NOT EXISTS mail_body AFTER INSERT ON mail BEGIN
    UPDATE mail SET body=jsonb(json_quote(new.body)) WHERE id=new.id;
END;";
const INSERT: &str = "INSERT INTO mail(id,to_user,body) VALUES(?,?,?)";

#[derive(Clone, Serialize)]
struct Measurement {
    operation: &'static str,
    baseline: &'static str,
    ops_per_s: f64,
    p50_us: f64,
    p99_us: f64,
    wal_bytes_per_row: f64,
    murmur_plain_ratio: f64,
    #[serde(skip_serializing_if = "Option::is_none")]
    ratio_to_mutex_writer: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    through_parity_ops_per_s: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ratio_to_group_writer: Option<f64>,
    #[serde(skip_serializing_if = "Option::is_none")]
    ratio_to_scalar_read: Option<f64>,
}

fn measure(
    operation: &'static str,
    elapsed: Duration,
    mut times: Vec<Duration>,
    wal: u64,
) -> Measurement {
    assert_eq!(times.len(), N);
    times.sort_unstable();
    let us = |percent: usize| times[(N * percent).div_ceil(100) - 1].as_secs_f64() * 1e6;
    Measurement {
        operation,
        baseline: operation,
        ops_per_s: N as f64 / elapsed.as_secs_f64(),
        p50_us: us(50),
        p99_us: us(99),
        wal_bytes_per_row: wal as f64 / N as f64,
        murmur_plain_ratio: 1.0,
        ratio_to_mutex_writer: None,
        ratio_to_group_writer: None,
        ratio_to_scalar_read: None,
        through_parity_ops_per_s: None,
    }
}

fn wal(path: &Path) -> u64 {
    path.with_extension("db-wal").metadata().unwrap().len()
}

// Pin the same snapshot on every database to measure generated WAL frames.
// Checkpoints cannot recycle the file during either workload.
fn pin_wal(path: &Path) -> Connection {
    let reader = Connection::open(path).unwrap();
    let busy: i64 = reader
        .query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |r| r.get(0))
        .unwrap();
    assert_eq!(busy, 0);
    reader
        .execute_batch("BEGIN; SELECT count(*) FROM mail")
        .unwrap();
    reader
}

fn row(i: usize, value: &str) -> Row {
    Row {
        id: format!("{i:08}"),
        value: value.into(),
        blob: None,
    }
}

fn plain(dir: &Path, body: &str, expected: &str) -> Vec<Measurement> {
    let path = dir.join("plain.db");
    let mut db = Connection::open(&path).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA wal_autocheckpoint=0",
    )
    .unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let _snapshot = pin_wal(&path);
    let mut results = Vec::new();
    let keys: Vec<_> = (0..3 * N).map(|i| format!("{i:08}")).collect();
    for (phase, (size, name)) in [(1, "plain single"), (CLIENTS, "plain batch 64")]
        .into_iter()
        .enumerate()
    {
        let mut times = Vec::with_capacity(N);
        let before = wal(&path);
        let start = Instant::now();
        for keys in keys[phase * N..(phase + 1) * N].chunks(size) {
            let one = Instant::now();
            let tx = db.transaction().unwrap();
            {
                let mut insert = tx.prepare_cached(INSERT).unwrap();
                for key in keys {
                    insert.execute(params![key, "recipient", body]).unwrap();
                }
            }
            tx.commit().unwrap();
            times.extend(std::iter::repeat_n(one.elapsed(), keys.len()));
        }
        results.push(measure(name, start.elapsed(), times, wal(&path) - before));
    }
    assert_eq!(db.query_row("SELECT count(*) FROM mail WHERE typeof(body)='blob' AND length(body) BETWEEN 1024 AND 1032",[],|r|r.get::<_,i64>(0)).unwrap(),(2*N) as i64);
    // Both point-read APIs use a separate autocommit connection and produce an
    // owned result. Also retain the lower-level scalar baseline for comparison.
    for (name, sql) in [
        (
            "plain scalar get",
            "SELECT id,to_user,json_extract(body,'$') FROM mail WHERE id=?",
        ),
        (
            "plain row get",
            "SELECT id,json_object('to_user',to_user,'body',body) FROM mail WHERE id=?",
        ),
    ] {
        let db = Connection::open(&path).unwrap();
        let mut stmt = db.prepare_cached(sql).unwrap();
        let mut times = Vec::with_capacity(N);
        let start = Instant::now();
        for key in &keys[..N] {
            let one = Instant::now();
            if name == "plain row get" {
                let r = stmt
                    .query_row([key], |r| {
                        Ok(Row {
                            id: r.get(0)?,
                            value: r.get(1)?,
                            blob: None,
                        })
                    })
                    .unwrap();
                times.push(one.elapsed());
                assert_eq!((&r.id, r.value.as_str()), (key, expected));
            } else {
                let (id, to_user, text): (String, String, String) = stmt
                    .query_row([key], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
                    .unwrap();
                times.push(one.elapsed());
                assert_eq!(
                    (&id, to_user.as_str(), text.as_str()),
                    (key, "recipient", body)
                );
            }
        }
        results.push(measure(name, start.elapsed(), times, 0));
    }
    let db = Mutex::new(db);
    let barrier = Barrier::new(CLIENTS + 1);
    let before = wal(&path);
    let (elapsed, times) = std::thread::scope(|scope| {
        let threads: Vec<_> = (0..CLIENTS)
            .map(|client| {
                let db = &db;
                let barrier = &barrier;
                let keys = &keys[2 * N + client..];
                scope.spawn(move || {
                    let mut times = Vec::with_capacity(N / CLIENTS);
                    barrier.wait();
                    for key in keys.iter().step_by(CLIENTS) {
                        let one = Instant::now();
                        let mut db = db.lock().unwrap();
                        let tx = db.transaction().unwrap();
                        tx.prepare_cached(INSERT)
                            .unwrap()
                            .execute(params![key, "recipient", body])
                            .unwrap();
                        tx.commit().unwrap();
                        times.push(one.elapsed());
                    }
                    times
                })
            })
            .collect();
        let start = Instant::now();
        barrier.wait();
        let times = threads
            .into_iter()
            .flat_map(|t| t.join().unwrap())
            .collect();
        (start.elapsed(), times)
    });
    results.insert(
        2,
        measure("plain mutex 64", elapsed, times, wal(&path) - before),
    );
    results
}

async fn mesh(dir: &Path, size: usize) -> (Vec<Node>, Vec<PathBuf>) {
    let mut nodes: Vec<Node> = Vec::new();
    let mut paths = Vec::new();
    for i in 0..size {
        let mut cfg = Config::from_toml(include_str!("../murmur.example.toml")).unwrap();
        let operator = murmur::OperatorKey::from_seed(&[7u8; 32]).unwrap();
        cfg.cluster.operator_keys = vec![operator.pin()];
        cfg.node.id = format!("bench-{i}");
        cfg.node.listen = "127.0.0.1:0".parse().unwrap();
        cfg.node.data_dir = dir.join(format!("mesh-{size}-{i}"));
        paths.push(cfg.node.data_dir.join("stray.db"));
        cfg.tables.insert(
            "mail".into(),
            Table::Stray {
                schema: Some(SCHEMA.into()),
                parity: (size > 1).then_some(Parity {
                    nodes: std::num::NonZeroUsize::new(3),
                    share: None,
                    zones: None,
                }),
            },
        );
        let node = if let Some(first) = nodes.first() {
            let key = cfg.node.data_dir.join(&cfg.node.key);
            let id = murmur::new_node_key(&key).unwrap();
            let authorization = operator
                .authorize(&murmur::Grant {
                    mesh: cfg.cluster.mesh.clone(),
                    node: murmur::from_hex(&id).unwrap(),
                    name: cfg.node.id.clone(),
                    expires: u64::MAX,
                    via: vec![first.contact()],
                    role: Default::default(),
                    markers: Vec::new(),
                    issued: 0,
                })
                .unwrap();
            Node::join(cfg, &authorization).await.unwrap()
        } else {
            Node::found(cfg).await.unwrap()
        };
        nodes.push(node);
        tokio::time::timeout(Duration::from_secs(30), async {
            while !nodes
                .iter()
                .all(|n| n.live_members().len() == nodes.len() && n.leader() == Some(nodes[0].id()))
            {
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap();
    }
    (nodes, paths)
}

// Use the same independently scheduled callers and acknowledgement boundary
// for Murmur and the SQLite group-commit control.
async fn clients_write<F, Fut>(
    phase: usize,
    clients: usize,
    value: &str,
    put: F,
) -> (Instant, Vec<Duration>)
where
    F: Fn(Row) -> Fut + Clone + Send + 'static,
    Fut: Future<Output = ()> + Send,
{
    let barrier = Arc::new(tokio::sync::Barrier::new(clients + 1));
    let mut tasks = Vec::new();
    for client in 0..clients {
        let rows: Vec<_> = (phase * N + client..(phase + 1) * N)
            .step_by(clients)
            .map(|i| row(i, value))
            .collect();
        let put = put.clone();
        let barrier = barrier.clone();
        tasks.push(tokio::spawn(async move {
            let mut times = Vec::with_capacity(rows.len());
            barrier.wait().await;
            for r in rows {
                let one = Instant::now();
                put(r).await;
                times.push(one.elapsed());
            }
            times
        }));
    }
    let start = Instant::now();
    barrier.wait().await;
    let mut times = Vec::with_capacity(N);
    for task in tasks {
        times.extend(task.await.unwrap());
    }
    (start, times)
}

async fn plain_group(dir: &Path, body: &str) -> Measurement {
    let path = dir.join("group.db");
    let mut db = Connection::open(&path).unwrap();
    db.execute_batch(
        "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA wal_autocheckpoint=0",
    )
    .unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let _pin = pin_wal(&path);
    // Give the concurrent phase the same preceding N single-row commits.
    for i in 0..N {
        let tx = db.transaction().unwrap();
        tx.prepare_cached(INSERT)
            .unwrap()
            .execute(params![format!("{i:08}"), "recipient", body])
            .unwrap();
        tx.commit().unwrap();
    }
    let before = wal(&path);
    let (send, mut queue) =
        tokio::sync::mpsc::channel::<(Row, tokio::sync::oneshot::Sender<()>)>(256);
    let writer = std::thread::spawn(move || {
        while let Some(first) = queue.blocking_recv() {
            let mut group = vec![first];
            while group.len() < 256 {
                let Ok(next) = queue.try_recv() else { break };
                group.push(next);
            }
            let tx = db.transaction().unwrap();
            {
                let mut insert = tx.prepare_cached(INSERT).unwrap();
                let mut index = 0;
                while index < group.len() {
                    let (r, _) = &group[index];
                    insert.execute(params![r.id, "recipient", r.value]).unwrap();
                    index += 1;
                    if index == group.len() {
                        while group.len() < 256 {
                            let Ok(next) = queue.try_recv() else { break };
                            group.push(next);
                        }
                    }
                }
            }
            tx.commit().unwrap();
            for (_, reply) in group {
                reply.send(()).unwrap();
            }
        }
    });
    let (start, times) = clients_write(1, CLIENTS, body, move |r| {
        let send = send.clone();
        async move {
            let (reply, ack) = tokio::sync::oneshot::channel();
            send.send((r, reply)).await.unwrap();
            ack.await.unwrap();
        }
    })
    .await;
    let elapsed = start.elapsed();
    writer.join().unwrap();
    measure("plain grouped 64", elapsed, times, wal(&path) - before)
}

async fn murmur(dir: &Path, size: usize, expected: &str) -> Vec<Measurement> {
    let (nodes, paths) = mesh(dir, size).await;
    let _pins: Vec<_> = paths.iter().map(|p| pin_wal(p)).collect();
    let observers: Vec<_> = paths.iter().map(|p| Connection::open(p).unwrap()).collect();
    let wal_bytes = || paths.iter().map(|p| wal(p)).sum::<u64>();
    let mut results = Vec::new();
    for (phase, clients) in [1, CLIENTS].into_iter().enumerate() {
        let before = wal_bytes();
        let node = nodes[0].clone();
        let (start, times) = clients_write(phase, clients, expected, move |r| {
            let n = node.clone();
            async move {
                n.put_stray("mail", r, &[]).await.unwrap();
            }
        })
        .await;
        let elapsed = start.elapsed();
        // Observe fresh committed snapshots, including deferred replication.
        tokio::time::timeout(Duration::from_secs(30), async {
            while !observers.iter().all(|db| {
                db.query_row("SELECT count(*) FROM mail", [], |r| r.get::<_, i64>(0))
                    .unwrap()
                    == ((phase + 1) * N) as i64
                    && !db
                        .prepare_cached("SELECT 1 FROM spread LIMIT 1")
                        .unwrap()
                        .exists([])
                        .unwrap()
            }) {
                tokio::time::sleep(Duration::from_millis(2)).await;
            }
        })
        .await
        .unwrap();
        let drained = start.elapsed();
        let mut m = measure(
            if clients == 1 {
                "Murmur single"
            } else {
                "Murmur concurrent 64"
            },
            elapsed,
            times,
            wal_bytes() - before,
        );
        if size > 1 {
            m.through_parity_ops_per_s = Some(N as f64 / drained.as_secs_f64());
        }
        results.push(m);
    }
    for db in observers {
        assert_eq!(db.query_row("SELECT count(*) FROM mail WHERE typeof(body)='blob' AND length(body) BETWEEN 1024 AND 1032",[],|r|r.get::<_, i64>(0)).unwrap(), (2*N) as i64);
        if size == 1 {
            for table in ["records", "spread", "__murm_dependencies"] {
                assert_eq!(
                    db.query_row(&format!("SELECT count(*) FROM {table}"), [], |r| r
                        .get::<_, i64>(0))
                        .unwrap(),
                    0
                );
            }
        }
    }
    let keys: Vec<_> = (0..N).map(|i| format!("{i:08}")).collect();
    let start = Instant::now();
    let mut times = Vec::with_capacity(N);
    for key in &keys {
        let one = Instant::now();
        let r = nodes[0]
            .get_stray_from("mail", key, &[])
            .await
            .unwrap()
            .unwrap();
        times.push(one.elapsed());
        assert_eq!((&r.id, r.value.as_str()), (key, expected));
    }
    results.push(measure("Murmur get", start.elapsed(), times, 0));
    for n in nodes {
        n.stop().await.unwrap();
    }
    results
}

fn medians(trials: &[Vec<Measurement>]) -> Vec<Measurement> {
    (0..trials[0].len())
        .map(|index| {
            let mut samples: Vec<_> = trials.iter().map(|rows| &rows[index]).collect();
            samples.sort_by(|a, b| a.ops_per_s.total_cmp(&b.ops_per_s));
            samples[samples.len() / 2].clone()
        })
        .collect()
}

fn compare(rows: &mut [Measurement], plain: &[Measurement]) {
    for (row, baseline) in rows.iter_mut().zip([&plain[0], &plain[1], &plain[4]]) {
        row.baseline = baseline.operation;
        row.murmur_plain_ratio = row.ops_per_s / baseline.ops_per_s;
    }
    rows[1].ratio_to_mutex_writer = Some(rows[1].ops_per_s / plain[2].ops_per_s);
    rows[1].ratio_to_group_writer = Some(rows[1].ops_per_s / plain[5].ops_per_s);
    rows[2].ratio_to_scalar_read = Some(rows[2].ops_per_s / plain[3].ops_per_s);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "on-disk throughput and latency comparison"]
async fn vanilla_vs_murmur() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let body = "x".repeat(1024);
    let expected = format!(r#"{{"to_user":"recipient","body":"{body}"}}"#);
    let mut sqlite_runs = Vec::new();
    let mut solo_runs = Vec::new();
    let mut parity_runs = Vec::new();
    for trial in 0..TRIALS {
        let dir = tempfile::tempdir_in(root.join("target")).unwrap();
        if trial % 2 == 1 {
            solo_runs.push(murmur(dir.path(), 1, &expected).await);
        }
        let mut sqlite = plain(dir.path(), &body, &expected);
        sqlite.push(plain_group(dir.path(), &body).await);
        sqlite_runs.push(sqlite);
        if trial % 2 == 0 {
            solo_runs.push(murmur(dir.path(), 1, &expected).await);
        }
        parity_runs.push(murmur(dir.path(), 3, &expected).await);
    }
    let plain = medians(&sqlite_runs);
    let mut solo = medians(&solo_runs);
    let mut parity = medians(&parity_runs);
    compare(&mut solo, &plain);
    compare(&mut parity, &plain);
    for (label, rows) in [
        ("SQLite", &plain),
        ("one node, no parity", &solo),
        ("three nodes, three copies", &parity),
    ] {
        println!(
            "\n{label}\noperation                  ops/s     p50 µs     p99 µs    WAL B/row  M/plain"
        );
        for r in rows {
            println!(
                "{:<23} {:>8.0} {:>10.2} {:>10.2} {:>12.1} {:>8.3}",
                r.operation,
                r.ops_per_s,
                r.p50_us,
                r.p99_us,
                r.wal_bytes_per_row,
                r.murmur_plain_ratio
            );
        }
    }
    let cpus = std::fs::read_to_string("/proc/self/status")
        .ok()
        .and_then(|status| {
            status.lines().find_map(|line| {
                line.strip_prefix("Cpus_allowed_list:")
                    .map(|list| list.trim().to_owned())
            })
        });
    let report = serde_json::json!({"cpu_affinity":cpus,"trials":TRIALS,"aggregation":"median throughput per operation; latency and WAL from that sample","sqlite_version":rusqlite::version(),"wal_scope":"sum of stray databases through parity drain","rows_per_phase":N,"body_bytes":body.len(),"clients":CLIENTS,"plain":plain,"no_parity":solo,"three_node_parity":parity});
    std::fs::write(
        root.join("dev/bench/vanilla-vs-murmur.json"),
        format!("{}\n", serde_json::to_string_pretty(&report).unwrap()),
    )
    .unwrap();
}
