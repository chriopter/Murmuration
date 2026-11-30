use futures_util::{StreamExt, stream};
use murmur::{Config, Node, Row, Table};
use rusqlite::{Connection, params};
use serde::Serialize;
use std::{
    path::Path,
    time::{Duration, Instant},
};

const N: usize = 4096;
// Both APIs insert the same scalar. JSONB keeps the body a BLOB on disk and
// lets Murmur's json_object row envelope round-trip it on point reads.
const SCHEMA: &str = "
CREATE TABLE mail(id TEXT PRIMARY KEY, to_user TEXT, body BLOB);
CREATE TRIGGER mail_body AFTER INSERT ON mail BEGIN
    UPDATE mail SET body=jsonb(json_quote(new.body)) WHERE id=new.id;
END;";

#[derive(Serialize)]
struct Measurement {
    operation: &'static str,
    ops_per_s: f64,
    p50_us: f64,
    p99_us: f64,
    wal_bytes_per_row: f64,
    murmur_plain_ratio: f64,
}

fn measure(
    operation: &'static str,
    start: Instant,
    mut times: Vec<Duration>,
    wal: u64,
) -> Measurement {
    let ops_per_s = N as f64 / start.elapsed().as_secs_f64();
    assert_eq!(times.len(), N);
    times.sort_unstable();
    let us = |percent: usize| times[(N * percent).div_ceil(100) - 1].as_secs_f64() * 1e6;
    Measurement {
        operation,
        ops_per_s,
        p50_us: us(50),
        p99_us: us(99),
        wal_bytes_per_row: wal as f64 / N as f64,
        murmur_plain_ratio: 1.0,
    }
}

fn wal(path: &Path) -> u64 {
    path.with_extension("db-wal").metadata().unwrap().len()
}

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

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
#[ignore = "on-disk throughput and latency comparison"]
async fn vanilla_vs_murmur() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    let dir = tempfile::tempdir_in(root.join("target")).unwrap();
    let plain_path = dir.path().join("plain.db");
    let mut plain = Connection::open(&plain_path).unwrap();
    plain
        .execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA wal_autocheckpoint=0",
        )
        .unwrap();
    plain.execute_batch(SCHEMA).unwrap();
    let _plain_reader = pin_wal(&plain_path);

    let body = "x".repeat(1024);
    let value = serde_json::json!({"to_user":"recipient","body":body}).to_string();
    let keys: Vec<_> = (0..2 * N).map(|i| format!("{i:08}")).collect();
    let mut results = Vec::new();
    for (phase, size) in [1, 256].into_iter().enumerate() {
        let mut times = Vec::with_capacity(N);
        let before = wal(&plain_path);
        let start = Instant::now();
        for batch in keys[phase * N..(phase + 1) * N].chunks(size) {
            let tx_start = Instant::now();
            let tx = plain.transaction().unwrap();
            {
                let mut insert = tx
                    .prepare_cached("INSERT INTO mail VALUES(?,'recipient',?)")
                    .unwrap();
                for id in batch {
                    insert.execute(params![id, body]).unwrap();
                }
            }
            tx.commit().unwrap();
            // Every row in the transaction is acknowledged at commit.
            times.extend(std::iter::repeat_n(tx_start.elapsed(), batch.len()));
        }
        let label = if size == 1 {
            "plain single"
        } else {
            "plain batch 256"
        };
        results.push(measure(label, start, times, wal(&plain_path) - before));
    }
    let before = wal(&plain_path);
    let start = Instant::now();
    let mut times = Vec::with_capacity(N);
    let mut select = plain
        .prepare("SELECT id,to_user,json_extract(body,'$') FROM mail WHERE id=?")
        .unwrap();
    for id in &keys[..N] {
        let one = Instant::now();
        let row: (String, String, String) = select
            .query_row([id], |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)))
            .unwrap();
        times.push(one.elapsed());
        assert_eq!((&row.0, row.1.as_str(), &row.2), (id, "recipient", &body));
    }
    results.push(measure(
        "plain get",
        start,
        times,
        wal(&plain_path) - before,
    ));

    let mut cfg = Config::from_toml(include_str!("../murmur.example.toml")).unwrap();
    cfg.node.listen = "127.0.0.1:0".parse().unwrap();
    cfg.node.data_dir = dir.path().into();
    cfg.tables.insert(
        "mail".into(),
        Table::Stray {
            schema: Some(SCHEMA.into()),
            parity: None,
        },
    );
    let node = Node::found(cfg).await.unwrap();
    let stray_path = dir.path().join("stray.db");
    let _stray_reader = pin_wal(&stray_path);
    let observer = Connection::open(&stray_path).unwrap();
    for (phase, parallel) in [1, 64].into_iter().enumerate() {
        let before = wal(&stray_path);
        let start = Instant::now();
        let put = |id: &String| {
            let row = Row {
                id: id.clone(),
                value: value.clone(),
                blob: None,
            };
            let node = &node;
            async move {
                let one = Instant::now();
                node.put_stray("mail", row, &[]).await.unwrap();
                one.elapsed()
            }
        };
        let times = stream::iter(keys[phase * N..(phase + 1) * N].iter().map(put))
            .buffer_unordered(parallel)
            .collect()
            .await;
        let label = if parallel == 1 {
            "Murmur single"
        } else {
            "Murmur 64"
        };
        let mut result = measure(label, start, times, 0);
        // Include deferred spread bookkeeping in write amplification, outside
        // the client acknowledgement timer. The pinned reader prevents WAL reuse.
        tokio::time::timeout(Duration::from_secs(5), async {
            while observer
                .prepare("SELECT 1 FROM spread LIMIT 1")
                .unwrap()
                .exists([])
                .unwrap()
            {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .unwrap();
        result.wal_bytes_per_row = (wal(&stray_path) - before) as f64 / N as f64;
        results.push(result);
    }
    let expected = format!(r#"{{"to_user":"recipient","body":"{body}"}}"#);
    let before = wal(&stray_path);
    let start = Instant::now();
    let mut times = Vec::with_capacity(N);
    for id in &keys[..N] {
        let one = Instant::now();
        let row = node.get_stray_from("mail", id, &[]).await.unwrap().unwrap();
        times.push(one.elapsed());
        assert_eq!((&row.id, &row.value), (id, &expected));
    }
    results.push(measure(
        "Murmur get",
        start,
        times,
        wal(&stray_path) - before,
    ));
    for db in [&plain, &observer] {
        let rows: i64 = db.query_row("SELECT count(*) FROM mail WHERE typeof(body)='blob' AND length(body) BETWEEN 1024 AND 1032",[],|r|r.get(0)).unwrap();
        assert_eq!(rows, (2 * N) as i64);
    }
    for i in 3..6 {
        results[i].murmur_plain_ratio = results[i].ops_per_s / results[i - 3].ops_per_s;
    }
    println!(
        "\n{:<18} {:>10} {:>10} {:>10} {:>12} {:>9}",
        "operation", "ops/s", "p50 us", "p99 us", "WAL B/row", "M/plain"
    );
    for r in &results {
        println!(
            "{:<18} {:>10.0} {:>10.1} {:>10.1} {:>12.1} {:>9.3}",
            r.operation, r.ops_per_s, r.p50_us, r.p99_us, r.wal_bytes_per_row, r.murmur_plain_ratio
        );
    }
    let report =
        serde_json::json!({"rows_per_phase":N,"body_bytes":body.len(),"measurements":results});
    let bench = root.join("docs/bench");
    std::fs::create_dir_all(&bench).unwrap();
    std::fs::write(
        bench.join("vanilla-vs-murmur.json"),
        format!("{}\n", serde_json::to_string_pretty(&report).unwrap()),
    )
    .unwrap();
    node.stop().await.unwrap();
}
