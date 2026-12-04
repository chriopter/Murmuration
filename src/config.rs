use crate::{Result, err};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, net::SocketAddr, path::PathBuf};

#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Peer {
    #[serde(default)]
    pub zone: String,
    pub id: u64,
    pub name: String,
    pub addr: SocketAddr,
    pub key: Vec<u8>,
    /// Whether it may hold a vote, as the operator authorized it (`Grant::role`); a later authorization changes it.
    #[serde(default)]
    pub role: Role,
    /// Labels the operator signed for it (`Grant::markers`), for the application to read; Murmur keeps them only.
    #[serde(default)]
    pub markers: Vec<String>,
}
/// Markers: at most 16, each 1 to 32 of `a-z`, `0-9` and `-`, sorted, none twice; `murmur authorize` sorts them.
pub fn check_markers(markers: &[String]) -> Result<()> {
    let label = |m: &String| {
        (1..=32).contains(&m.len())
            && m.bytes()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
    };
    if markers.len() > 16 || !markers.iter().all(label) || !markers.windows(2).all(|w| w[0] < w[1])
    {
        return Err(crate::refused(
            "markers are at most 16 labels of 1 to 32 characters a-z, 0-9 and -, sorted, none twice",
        ));
    }
    Ok(())
}
/// A member record as Murmur 0.1 (58fccc4) wrote it into the log: no role, no markers. Read from a data dir of that
/// version (a whole mesh switched to this one in place); never written.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub(crate) struct Peer01 {
    #[serde(default)]
    pub zone: String,
    pub id: u64,
    pub name: String,
    pub addr: SocketAddr,
    pub key: Vec<u8>,
}
impl From<Peer01> for Peer {
    fn from(p: Peer01) -> Self {
        Self {
            zone: p.zone,
            id: p.id,
            name: p.name,
            addr: p.addr,
            key: p.key,
            role: Role::Auto,
            markers: Vec::new(),
        }
    }
}
impl Peer {
    /// The record as Murmur 0.1 encoded it, for a role and markers that version could have meant: `auto`, none.
    pub(crate) fn as_01(&self) -> Option<Peer01> {
        (self.role == Role::Auto && self.markers.is_empty()).then(|| Peer01 {
            zone: self.zone.clone(),
            id: self.id,
            name: self.name.clone(),
            addr: self.addr,
            key: self.key.clone(),
        })
    }
}
/// Whether a member may become a voter. The operator sets it in the authorization (`Grant::role`), so a node cannot
/// give itself a vote; the member record carries it, and a later authorization for the same key changes it.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Role {
    /// A voter when a seat is free (`cluster.voters` of the leader), as every member was before roles.
    #[default]
    Auto,
    /// Takes a free seat before any `auto` member. It does not push a voter out: seats are never taken away from a
    /// member that holds one, down or not.
    Voter,
    /// Never a voter: it follows the log, serves reads and sends writes on to the leader, and no majority waits for
    /// it. It is not given a free seat, not when a voter is removed or leaves, and not among the first members.
    Learner,
}
impl std::fmt::Display for Role {
    fn fmt(&self, f: &mut std::fmt::Formatter) -> std::fmt::Result {
        f.write_str(match self {
            Self::Auto => "auto",
            Self::Voter => "voter",
            Self::Learner => "learner",
        })
    }
}
impl std::str::FromStr for Role {
    type Err = std::io::Error;
    fn from_str(s: &str) -> Result<Self> {
        match s {
            "auto" => Ok(Self::Auto),
            "voter" => Ok(Self::Voter),
            "learner" => Ok(Self::Learner),
            _ => Err(err(format!("a role is auto, voter or learner, not {s:?}"))),
        }
    }
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct NodeConfig {
    #[serde(default)]
    pub zone: String,
    pub id: String,
    pub listen: SocketAddr,
    pub data_dir: PathBuf,
    pub key: PathBuf,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ClusterConfig {
    /// The name of this mesh; a join authorization names it, and is valid for it only.
    pub mesh: String,
    /// SHA-256 of each operator public key (hex) whose join authorizations this node trusts
    /// (`murmur operator-key public`). Changed by editing the config and restarting the node.
    #[serde(default)]
    pub operator_keys: Vec<String>,
    /// How many failures the mesh is set up for, as one number N (default 3 when `voters` is not set either):
    /// `voters` = N, and every stray table without `parity` keeps copies on ⌊(N-1)/2⌋+1 members in as many zones,
    /// so that its rows survive what the voters survive. `voters` and a table's `parity` stay as overrides; one
    /// that survives less than N promises is refused.
    #[serde(default)]
    pub redundancy: Option<usize>,
    /// The voter seats. Not set (0): `redundancy`'s. An override: at least `redundancy` when both are set.
    #[serde(default)]
    pub voters: usize,
    pub seeds: Vec<String>,
    #[serde(default = "default_repair_grace")]
    pub repair_grace_secs: u32,
}
fn default_repair_grace() -> u32 {
    60
}
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Parity {
    pub nodes: Option<std::num::NonZeroUsize>,
    pub zones: Option<std::num::NonZeroUsize>,
    pub share: Option<f64>,
}
impl Parity {
    pub fn required_copies(&self, members: usize, preferences: usize) -> usize {
        let minimum = self.nodes.map_or(preferences.max(1), |n| n.get());
        minimum.max((self.share.unwrap_or_default() * members as f64).ceil() as usize)
    }
}
#[derive(Clone, Debug, Deserialize)]
#[serde(tag = "type", rename_all = "lowercase", deny_unknown_fields)]
pub enum Table {
    Local {},
    Synced {},
    Stray {
        parity: Option<Parity>,
        /// Idempotent CREATE TABLE / CREATE INDEX statements executed locally at startup.
        /// Use an id TEXT PRIMARY KEY and scalar application columns.
        schema: Option<String>,
    },
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Config {
    pub node: NodeConfig,
    pub cluster: ClusterConfig,
    #[serde(default)]
    pub tables: BTreeMap<String, Table>,
}
impl Config {
    pub fn from_toml(input: &str) -> Result<Self> {
        let cfg: Self = toml::from_str(input).map_err(|e: toml::de::Error| {
            for (old, new) in [("min_nodes", "nodes"), ("min_zones", "zones")] {
                if e.message().starts_with(&format!("unknown field `{old}`")) {
                    return err(format!("{e}\nrename parity.{old} to parity.{new}"));
                }
            }
            err(e)
        })?;
        let mut cfg = cfg;
        cfg.resolve()?;
        Ok(cfg)
    }
    /// The settings `redundancy` derives (`voters`, the parity of stray tables without one), checked against the
    /// overrides; then `validate`. Without `redundancy`, a config that sets `voters` reads as before.
    pub(crate) fn resolve(&mut self) -> Result<()> {
        let c = &mut self.cluster;
        if c.redundancy == Some(0) {
            return Err(err("cluster.redundancy is at least 1"));
        }
        let derived = c.voters == 0 || c.redundancy.is_some();
        let n = c
            .redundancy
            .unwrap_or(if c.voters == 0 { 3 } else { c.voters });
        if c.voters == 0 {
            c.voters = n;
        } else if let Some(r) = c.redundancy
            && c.voters < r
        {
            return Err(err(format!(
                "cluster.voters = {} survives fewer failures than cluster.redundancy = {r} promises: set voters to at \
                 least {r}, or leave it out",
                c.voters
            )));
        }
        if derived {
            let copies = Self::copies(n);
            for (name, table) in &mut self.tables {
                if let Table::Stray { parity, .. } = table {
                    match parity {
                        None => {
                            *parity = Some(Parity {
                                nodes: Some(copies),
                                zones: Some(copies),
                                share: None,
                            })
                        }
                        Some(p)
                            if p.nodes.is_some_and(|x| x < copies)
                                || p.zones.is_some_and(|z| z < copies) =>
                        {
                            return Err(err(format!(
                                "tables.{name}.parity keeps fewer copies or zones than cluster.redundancy = {n} needs \
                                 (at least {copies} of each): raise it, or leave parity out to take that"
                            )));
                        }
                        Some(_) => {}
                    }
                }
            }
        }
        self.validate()
    }
    /// The copies (and zones) of a stray row that survive what `n` voters survive: ⌊(n-1)/2⌋ failures.
    pub fn copies(n: usize) -> std::num::NonZeroUsize {
        std::num::NonZeroUsize::new(n.saturating_sub(1) / 2 + 1).expect("at least one")
    }
    pub fn table(&self, name: &str) -> &Table {
        self.tables.get(name).unwrap_or(&Table::Local {})
    }
    pub(crate) fn validate(&self) -> Result<()> {
        if self.node.id.trim().is_empty()
            || self.node.key.as_os_str().is_empty()
            || self.node.data_dir.as_os_str().is_empty()
            || self.cluster.voters == 0
        {
            return Err(err("missing node identity, data path or voters"));
        }
        if self.cluster.mesh.trim().is_empty() {
            return Err(err("missing cluster.mesh, the name of the mesh"));
        }
        for pin in &self.cluster.operator_keys {
            if crate::auth::from_hex(pin).map_or(true, |k| k.len() != 32) {
                return Err(err(
                    "cluster.operator_keys holds the SHA-256 of each operator public key in hex (murmur operator-key public)",
                ));
            }
        }
        for seed in &self.cluster.seeds {
            let authority = seed
                .parse::<tonic::codegen::http::uri::Authority>()
                .map_err(err)?;
            if authority.host().is_empty() || authority.port_u16().is_none() {
                return Err(err("invalid seed address"));
            }
        }
        for (name, rule) in &self.tables {
            if name.trim().is_empty() {
                return Err(err("empty table name"));
            }
            if let Table::Stray {
                parity: Some(p), ..
            } = rule
                && p.share.is_some_and(|s| !(s > 0.0 && s <= 1.0))
            {
                return Err(err("share must be greater than zero and at most one"));
            }
        }
        Ok(())
    }
}
#[test]
fn loads_example() {
    let c = Config::from_toml(include_str!("../murmur.example.toml")).unwrap();
    assert_eq!(c.node.zone, "eu");
    let Table::Stray {
        parity: Some(p), ..
    } = c.table("message")
    else {
        panic!()
    };
    assert_eq!(p.required_copies(10, 2), 3);
}

#[test]
fn share_alone_rounds_up_on_ten_members() {
    let rule: Parity = toml::from_str("share = 0.31").unwrap();
    assert_eq!(rule.required_copies(10, 0), 4);
}
#[test]
fn rejects_invalid_parity() {
    let example = include_str!("../murmur.example.toml");
    for field in [
        "nodes=0",
        "zones=-1",
        "share=0.0",
        "share=1.01",
        "share=nan",
        "eventually_all='all'",
        "unknown=1",
    ] {
        assert!(
            Config::from_toml(&format!(
                "{example}\n[tables.invalid]\ntype='stray'\n[tables.invalid.parity]\n{field}"
            ))
            .is_err(),
            "{field}"
        );
    }
}

#[test]
fn rejects_obsolete_parity_keys() {
    for (field, message) in [
        ("min_nodes=2", "rename parity.min_nodes to parity.nodes"),
        ("min_zones=2", "rename parity.min_zones to parity.zones"),
        (
            "preferred_nodes=['peer-1']",
            "unknown field `preferred_nodes`",
        ),
    ] {
        let example = include_str!("../murmur.example.toml");
        let error = Config::from_toml(&format!(
            "{example}\n[tables.old]\ntype='stray'\nparity.{field}"
        ))
        .unwrap_err();
        assert!(error.to_string().contains(message), "{error}");
    }
}

#[test]
fn rejects_obsolete_table_options() {
    let example = include_str!("../murmur.example.toml");
    for rule in [
        "type='roaming'",
        "type='synchronized'",
        "type='synced'\n[tables.old.parity]",
        "type='stray'\nstore_on='id'",
    ] {
        assert!(
            Config::from_toml(&format!("{example}\n[tables.old]\n{rule}")).is_err(),
            "{rule}"
        );
    }
}

#[test]
fn repair_grace_defaults_to_sixty_and_accepts_only_unsigned_seconds() {
    let example = include_str!("../murmur.example.toml");
    assert_eq!(
        Config::from_toml(example)
            .unwrap()
            .cluster
            .repair_grace_secs,
        60
    );
    let parse = |value: &str| {
        Config::from_toml(&example.replace(
            "[cluster]",
            &format!("[cluster]\nrepair_grace_secs={value}"),
        ))
    };
    assert_eq!(parse("0").unwrap().cluster.repair_grace_secs, 0);
    for invalid in ["-1", "2.5", "4294967296"] {
        assert!(parse(invalid).is_err());
    }
}

#[test]
fn redundancy_derives_voters_and_parity_and_refuses_what_contradicts_it() {
    let example = include_str!("../murmur.example.toml");
    // The example's cluster without its voters, and without its tables.
    let base = example[..example.find("[tables.").unwrap()].replace("voters = 5", "");
    let with = |cluster: &str, tables: &str| {
        Config::from_toml(&format!(
            "{}\n{tables}",
            base.replace("[cluster]", &format!("[cluster]\n{cluster}"))
        ))
    };
    let stray = "[tables.mail]\ntype='stray'\n";
    let parity = |c: &Config| match c.table("mail") {
        Table::Stray {
            parity: Some(p), ..
        } => (p.nodes.map(|n| n.get()), p.zones.map(|n| n.get())),
        _ => (None, None),
    };
    // Nothing set: redundancy 3, voters 3, two copies in two zones.
    let c = with("", stray).unwrap();
    assert_eq!((c.cluster.voters, parity(&c)), (3, (Some(2), Some(2))));
    for (n, copies) in [(1, 1), (3, 2), (5, 3), (7, 4)] {
        let c = with(&format!("redundancy = {n}"), stray).unwrap();
        assert_eq!(
            (c.cluster.voters, parity(&c)),
            (n, (Some(copies), Some(copies))),
            "redundancy {n}"
        );
    }
    // Overrides that keep the promise; and the voters of before, which read as before (no parity derived).
    let c = with("redundancy = 3\nvoters = 5", stray).unwrap();
    assert_eq!(c.cluster.voters, 5);
    let c = with(
        "redundancy = 3",
        "[tables.mail]\ntype='stray'\nparity.nodes=3\nparity.zones=2",
    )
    .unwrap();
    assert_eq!(parity(&c), (Some(3), Some(2)));
    let c = with("voters = 3", stray).unwrap();
    assert_eq!((c.cluster.voters, parity(&c)), (3, (None, None)));
    // Contradictions, refused with what to do.
    for (cluster, tables, says) in [
        (
            "redundancy = 3\nvoters = 1",
            stray,
            "voters = 1 survives fewer failures",
        ),
        (
            "redundancy = 5",
            "[tables.mail]\ntype='stray'\nparity.nodes=2",
            "tables.mail.parity keeps fewer",
        ),
        (
            "redundancy = 3",
            "[tables.mail]\ntype='stray'\nparity.zones=1",
            "tables.mail.parity keeps fewer",
        ),
        ("redundancy = 0", stray, "at least 1"),
    ] {
        let e = with(cluster, tables).unwrap_err();
        assert!(e.to_string().contains(says), "{cluster} {tables}: {e}");
    }
}
