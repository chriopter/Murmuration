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
    pub voters: usize,
    pub seeds: Vec<String>,
}
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Parity {
    pub min_nodes: Option<std::num::NonZeroUsize>,
    pub min_zones: Option<std::num::NonZeroUsize>,
    pub share: Option<f64>,
    pub preferred_nodes: Option<Vec<String>>,
}
impl Parity {
    pub fn required_copies(&self, members: usize, preferences: usize) -> usize {
        let minimum = self.min_nodes.map_or(preferences.max(1), |n| n.get());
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
        let cfg: Self = toml::from_str(input).map_err(err)?;
        cfg.validate()?;
        Ok(cfg)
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
            {
                if p.share.is_some_and(|s| !(s > 0.0 && s <= 1.0)) {
                    return Err(err("share must be greater than zero and at most one"));
                }
                if p.preferred_nodes
                    .as_ref()
                    .is_some_and(|ns| ns.is_empty() || ns.iter().any(|n| n.trim().is_empty()))
                {
                    return Err(err("preferred_nodes requires nonempty entries"));
                }
            }
        }
        Ok(())
    }
}
#[test]
fn loads_example() {
    let c = Config::from_toml(include_str!("../murmuration.example.toml")).unwrap();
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
    let example = include_str!("../murmuration.example.toml");
    for field in [
        "min_nodes=0",
        "min_zones=-1",
        "share=0.0",
        "share=1.01",
        "share=nan",
        "preferred_nodes='id'",
        "preferred_nodes=[' ']",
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
fn rejects_obsolete_table_options() {
    let example = include_str!("../murmuration.example.toml");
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
