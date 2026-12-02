//! Which run of which copy of a data dir a node is. Every start writes a new random run into the data dir, and
//! every run counts up now and then, each time on disk for certain before anybody hears of it. The other members
//! remember the last one they heard of, and every message names it: a node that does not find it in its own data
//! dir was restored from an older copy. It has forgotten votes and log entries that were counted, so it must not
//! exchange another message with the mesh.
use crate::{Result, err};
use rusqlite::{Connection, params};
use std::collections::{BTreeMap, BTreeSet};
use tonic::codegen::http::HeaderMap;

pub(crate) type Mark = (u64, u64);
#[derive(Default)]
pub(crate) struct Marks {
    current: Option<Mark>,
    history: BTreeMap<u64, u64>,
    peers: BTreeMap<u64, Mark>,
    // Members that know no mark this node does not have: only they are told of this run.
    verified: BTreeSet<u64>,
    unsaved: BTreeSet<u64>,
    pub stale: bool,
}
fn encode(mark: Option<&Mark>) -> String {
    mark.map_or("-".into(), |(run, seq)| format!("{run:x}-{seq:x}"))
}
fn decode(headers: &HeaderMap, name: &str) -> Option<Option<Mark>> {
    let value = headers.get(name)?.to_str().ok()?;
    if value == "-" {
        return Some(None);
    }
    let (run, seq) = value.split_once('-')?;
    let hex = |s| u64::from_str_radix(s, 16).ok();
    Some(Some((hex(run)?, hex(seq)?)))
}
impl Marks {
    pub fn load(db: &Connection) -> Result<Self> {
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS marks(run INTEGER PRIMARY KEY, seq INTEGER NOT NULL);
             CREATE TABLE IF NOT EXISTS peer_marks(peer INTEGER PRIMARY KEY, run INTEGER NOT NULL, seq INTEGER NOT NULL);",
        )
        .map_err(err)?;
        let rows = |sql: &str| -> Result<Vec<(u64, u64, u64)>> {
            db.prepare(sql)
                .map_err(err)?
                .query_map([], |r| {
                    Ok((
                        r.get::<_, i64>(0)? as u64,
                        r.get::<_, i64>(1)? as u64,
                        r.get::<_, i64>(2)? as u64,
                    ))
                })
                .map_err(err)?
                .collect::<rusqlite::Result<_>>()
                .map_err(err)
        };
        Ok(Self {
            history: rows("SELECT run,seq,0 FROM marks")?
                .into_iter()
                .map(|(run, seq, _)| (run, seq))
                .collect(),
            peers: rows("SELECT peer,run,seq FROM peer_marks")?
                .into_iter()
                .map(|(peer, run, seq)| (peer, (run, seq)))
                .collect(),
            ..Self::default()
        })
    }
    /// The mark to write next: of a new run, or the next one of this run.
    pub fn next(&self) -> Result<Mark> {
        if let Some((run, seq)) = self.current {
            return Ok((run, seq + 1));
        }
        let mut bytes = [0; 8];
        aws_lc_rs::rand::fill(&mut bytes).map_err(err)?;
        // The counter goes on across runs, so that marks of one node can be ordered even though runs are random.
        let seq = self.history.values().max().map_or(1, |s| s + 1);
        Ok((u64::from_ne_bytes(bytes), seq))
    }
    // A power cut must not take back what others were told: unlike the log, this waits for the disk.
    pub fn write(db: &Connection, (run, seq): Mark) -> Result<()> {
        let saved = db.execute_batch("PRAGMA synchronous=FULL").and_then(|()| {
            db.execute(
                "REPLACE INTO marks VALUES(?,?)",
                params![run as i64, seq as i64],
            )
        });
        db.execute_batch("PRAGMA synchronous=NORMAL").map_err(err)?;
        saved.map(|_| ()).map_err(err)
    }
    pub fn written(&mut self, mark: Mark) {
        self.history.insert(mark.0, mark.1);
        self.current = Some(mark);
    }
    pub fn unsave(&mut self, peers: impl Iterator<Item = u64>) {
        self.unsaved.extend(peers);
    }
    pub fn unsaved(&mut self) -> Vec<(u64, Mark)> {
        let peers = std::mem::take(&mut self.unsaved);
        peers.into_iter().map(|p| (p, self.peers[&p])).collect()
    }
    pub fn save(db: &Connection, peers: &[(u64, Mark)]) -> Result<()> {
        let tx = db.unchecked_transaction().map_err(err)?;
        for (peer, (run, seq)) in peers {
            tx.execute(
                "REPLACE INTO peer_marks VALUES(?,?,?)",
                params![*peer as i64, *run as i64, *seq as i64],
            )
            .map_err(err)?;
        }
        tx.commit().map_err(err)
    }
    pub fn knows(&self, peer: u64) -> bool {
        self.peers.contains_key(&peer)
    }
    pub fn stamp(&self, peer: u64, headers: &mut HeaderMap) {
        let mut set = |name, value: String| {
            headers.insert(name, value.parse().expect("hexadecimal header"));
        };
        set("seen", encode(self.peers.get(&peer)));
        if self.verified.contains(&peer) && !self.stale {
            set("mark", encode(self.current.as_ref()));
        }
    }
    pub fn note(&mut self, peer: u64, headers: &HeaderMap) {
        match decode(headers, "seen") {
            Some(Some((run, seq))) if self.history.get(&run).is_none_or(|own| *own < seq) => {
                if !self.stale {
                    tracing::error!(peer, "this data dir is an older copy of this node's");
                }
                self.stale = true;
            }
            Some(_) => {
                self.verified.insert(peer);
            }
            None => {}
        }
        if let Some(Some((run, seq))) = decode(headers, "mark") {
            let known = self.peers.entry(peer).or_insert((run, 0));
            // A late message of an earlier run must not take back what a later one said.
            if known.1 < seq {
                *known = (run, seq);
                self.unsaved.insert(peer);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    fn talk(from: &Marks, to: &mut Marks, (from_id, to_id): (u64, u64)) {
        let mut headers = HeaderMap::new();
        from.stamp(to_id, &mut headers);
        to.note(from_id, &headers);
    }
    fn exchange(a: &mut Marks, b: &mut Marks) {
        for _ in 0..2 {
            talk(a, b, (1, 2));
            talk(b, a, (2, 1));
        }
    }
    fn open(path: &std::path::Path) -> (Connection, Marks) {
        let db = Connection::open(path).unwrap();
        let marks = Marks::load(&db).unwrap();
        (db, marks)
    }
    fn count_up(db: &Connection, marks: &mut Marks) {
        let mark = marks.next().unwrap();
        Marks::write(db, mark).unwrap();
        marks.written(mark);
    }

    #[test]
    fn a_late_message_of_an_earlier_run_takes_nothing_back() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("a");
        let (_, mut witness) = open(&dir.path().join("w"));
        witness.written((7, 1));
        let (db, mut a) = open(&path);
        for _ in 0..5 {
            count_up(&db, &mut a);
        }
        exchange(&mut a, &mut witness);
        let earlier = a.current.unwrap();
        // The earlier run's message, still on its way.
        let mut late = HeaderMap::new();
        a.stamp(2, &mut late);
        let (db, mut a) = open(&path);
        count_up(&db, &mut a);
        exchange(&mut a, &mut witness);
        let later = a.current.unwrap();
        assert_ne!(later.0, earlier.0);
        witness.note(1, &late);
        assert_eq!(
            witness.peers[&1], later,
            "the witness went back to the earlier run"
        );
    }

    #[test]
    fn only_a_copy_older_than_what_others_heard_is_stale() {
        let dir = tempfile::tempdir().unwrap();
        let (path, copy) = (dir.path().join("a"), dir.path().join("copy"));
        let (witness_db, mut witness) = open(&dir.path().join("w"));
        count_up(&witness_db, &mut witness);
        // Restarts, also ones nobody hears of, are no reason to suspect anything.
        for _ in 0..3 {
            let (db, mut a) = open(&path);
            count_up(&db, &mut a);
            let (db, mut a) = open(&path);
            count_up(&db, &mut a);
            exchange(&mut a, &mut witness);
            assert!(!a.stale && !witness.stale);
        }
        for restarted in [true, false] {
            let (db, mut a) = open(&path);
            count_up(&db, &mut a);
            exchange(&mut a, &mut witness);
            std::fs::copy(&path, &copy).unwrap();
            let (_, mut same) = open(&copy);
            talk(&witness, &mut same, (2, 1));
            assert!(!same.stale, "nothing happened since this copy");
            if restarted {
                (_, a) = open(&path);
            }
            count_up(&db, &mut a);
            // Known to nobody yet: not to be told from a crash at the time of the copy.
            let (_, mut old) = open(&copy);
            talk(&witness, &mut old, (2, 1));
            assert!(!old.stale);
            exchange(&mut a, &mut witness);
            // The witness remembers it over its own restart.
            Marks::save(&witness_db, &witness.unsaved()).unwrap();
            let witness_db;
            (witness_db, witness) = open(&dir.path().join("w"));
            count_up(&witness_db, &mut witness);
            let known = witness.peers.clone();
            let (old_db, mut old) = open(&copy);
            count_up(&old_db, &mut old);
            // In whichever direction the first message goes; and the witness does not take over its mark.
            talk(&old, &mut witness, (1, 2));
            assert_eq!(witness.peers, known);
            talk(&witness, &mut old, (2, 1));
            assert!(old.stale);
            talk(&old, &mut witness, (1, 2));
            assert_eq!(witness.peers, known);
            exchange(&mut a, &mut witness);
            assert!(!a.stale && !witness.stale);
        }
    }
}
