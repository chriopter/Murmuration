use crate::{Result, err};
use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, net::SocketAddr, path::PathBuf};

#[derive(Clone, Debug, Deserialize)]
pub struct Peer {
    #[serde(default)]
    pub zone: String,
    pub id: u64,
    pub name: String,
    pub addr: SocketAddr,
    pub key: Vec<u8>,
}
// Empty zones were omitted from signed JSON admissions before zones were supported.
impl Serialize for Peer {
    fn serialize<S: serde::Serializer>(
        &self,
        serializer: S,
    ) -> std::result::Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let zone = !serializer.is_human_readable() || !self.zone.is_empty();
        let mut peer = serializer.serialize_struct("Peer", 4 + usize::from(zone))?;
        if zone {
            peer.serialize_field("zone", &self.zone)?;
        }
        peer.serialize_field("id", &self.id)?;
        peer.serialize_field("name", &self.name)?;
        peer.serialize_field("addr", &self.addr)?;
        peer.serialize_field("key", &self.key)?;
        peer.end()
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
        let doc: toml::Table = toml::from_str(input).map_err(err)?;
        if let Some(tables) = doc.get("tables").and_then(toml::Value::as_table) {
            for (name, rule) in tables {
                let kind = rule.get("type").and_then(toml::Value::as_str);
                if kind == Some("roaming") {
                    return Err(err("type 'roaming' was renamed to 'stray'"));
                }
                if rule.get("eventually_all").is_some()
                    || rule
                        .get("parity")
                        .and_then(|p| p.get("eventually_all"))
                        .is_some()
                {
                    return Err(err(
                        "replace eventually_all with share = 1.0 in the parity rule",
                    ));
                }
                if kind == Some("synchronized") {
                    return Err(err("type 'synchronized' was renamed to 'synced'"));
                }
                if kind == Some("synced") && rule.get("parity").is_some() {
                    return Err(err("parity on synced tables is not supported yet"));
                }
                for (old, new) in [
                    ("store_on", "preferred_nodes"),
                    ("eventually", "share = 1.0"),
                    ("spread", "share = 1.0"),
                    ("home", "preferred_nodes"),
                    ("key", "preferred_nodes"),
                    ("holders", "preferred_nodes"),
                    ("copies", "min_nodes"),
                    ("parity", "min_nodes or share"),
                ] {
                    if rule
                        .get(old)
                        .is_some_and(|v| old != "parity" || !v.is_table())
                    {
                        return Err(err(format!(
                            "replace {old} with {new} in [tables.{name}.parity]"
                        )));
                    }
                }
            }
        }
        let cfg: Self = doc.try_into().map_err(err)?;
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
fn rejects_old_configuration_with_migration_hints() {
    let example = include_str!("../murmuration.example.toml");
    for (rule, hint) in [
        ("type='roaming'", "stray"),
        (
            "type='stray'\n[tables.old.parity]\neventually_all=true",
            "share = 1.0",
        ),
        ("type='synchronized'", "synced"),
        ("type='synced'\n[tables.old.parity]", "not supported yet"),
        ("type='stray'\nparity='all'", "min_nodes"),
        ("type='stray'\nstore_on='id'", "preferred_nodes"),
        ("type='stray'\neventually='all'", "share = 1.0"),
        ("type='stray'\nspread='all'", "share = 1.0"),
        ("type='stray'\nhome='id'", "preferred_nodes"),
        ("type='stray'\nkey='id'", "preferred_nodes"),
        ("type='stray'\nholders=['id']", "preferred_nodes"),
        ("type='stray'\ncopies=2", "min_nodes"),
    ] {
        let error = Config::from_toml(&format!("{example}\n[tables.old]\n{rule}")).unwrap_err();
        assert!(error.to_string().contains(hint), "{error}");
    }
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
