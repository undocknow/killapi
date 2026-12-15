use serde::{Deserialize, Serialize};
use std::{collections::BTreeMap, fs::File, io::BufReader, path::Path};
use thiserror::Error;

/// The small, schema-stable portion of the SDE used by derived killmail tiers.
/// Tuple values intentionally serialize as the compact arrays in dims.json.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
pub struct Dims {
    pub build: u64,
    #[serde(default)]
    pub generated_at: u64,
    #[serde(default)]
    pub systems: BTreeMap<u32, (u32, u32, String)>,
    #[serde(default)]
    pub constellations: BTreeMap<u32, (u32, String)>,
    #[serde(default)]
    pub regions: BTreeMap<u32, String>,
    #[serde(default)]
    pub types: BTreeMap<u32, (u32, String)>,
    #[serde(default)]
    pub groups: BTreeMap<u32, (u32, String)>,
    #[serde(default)]
    pub categories: BTreeMap<u32, String>,
    #[serde(default)]
    pub security: BTreeMap<u32, f64>,
    #[serde(default)]
    pub coordinates: BTreeMap<u32, (f64, f64, f64)>,
    #[serde(default)]
    pub meta_groups: BTreeMap<u32, u32>,
    #[serde(default)]
    pub published: BTreeMap<u32, bool>,
}

impl Eq for Dims {}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct SystemDim<'a> {
    pub constellation_id: u32,
    pub region_id: u32,
    pub name: &'a str,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct TypeDim<'a> {
    pub group_id: u32,
    pub name: &'a str,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub struct GroupDim<'a> {
    pub category_id: u32,
    pub name: &'a str,
}

#[derive(Debug, Error)]
pub enum DimsError {
    #[error("open dimensions {path}: {source}")]
    Open {
        path: String,
        #[source]
        source: std::io::Error,
    },
    #[error("decode dimensions {path}: {source}")]
    Decode {
        path: String,
        #[source]
        source: serde_json::Error,
    },
}

impl Dims {
    pub fn new(build: u64) -> Self {
        Self {
            build,
            generated_at: std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs(),
            ..Self::default()
        }
    }

    /// Load dims.json without first making a second full-size byte copy.
    pub fn load(path: impl AsRef<Path>) -> Result<Self, DimsError> {
        let path = path.as_ref();
        let display = path.display().to_string();
        let file = File::open(path).map_err(|source| DimsError::Open {
            path: display.clone(),
            source,
        })?;
        serde_json::from_reader(BufReader::new(file)).map_err(|source| DimsError::Decode {
            path: display,
            source,
        })
    }

    pub fn system(&self, id: u32) -> Option<SystemDim<'_>> {
        self.systems
            .get(&id)
            .map(|(constellation_id, region_id, name)| SystemDim {
                constellation_id: *constellation_id,
                region_id: *region_id,
                name,
            })
    }

    /// Return (constellation, region), using zero for an unknown system.
    pub fn geography(&self, system_id: u32) -> (u32, u32) {
        self.system(system_id)
            .map_or((0, 0), |system| (system.constellation_id, system.region_id))
    }

    pub fn constellation(&self, id: u32) -> Option<(u32, &str)> {
        self.constellations
            .get(&id)
            .map(|(region, name)| (*region, name.as_str()))
    }

    pub fn region_name(&self, id: u32) -> Option<&str> {
        self.regions.get(&id).map(String::as_str)
    }

    pub fn type_info(&self, id: u32) -> Option<TypeDim<'_>> {
        self.types.get(&id).map(|(group_id, name)| TypeDim {
            group_id: *group_id,
            name,
        })
    }

    pub fn group(&self, id: u32) -> Option<GroupDim<'_>> {
        self.groups.get(&id).map(|(category_id, name)| GroupDim {
            category_id: *category_id,
            name,
        })
    }

    /// Return (group, category), using zero for an unknown type or group.
    pub fn type_hierarchy(&self, type_id: u32) -> (u32, u32) {
        let Some(type_info) = self.type_info(type_id) else {
            return (0, 0);
        };
        let category = self
            .group(type_info.group_id)
            .map_or(0, |group| group.category_id);
        (type_info.group_id, category)
    }

    pub fn category_name(&self, id: u32) -> Option<&str> {
        self.categories.get(&id).map(String::as_str)
    }

    pub fn security(&self, id: u32) -> Option<f64> {
        self.security.get(&id).copied()
    }

    pub fn coordinates(&self, id: u32) -> Option<(f64, f64, f64)> {
        self.coordinates.get(&id).copied()
    }

    pub fn is_published(&self, type_id: u32) -> bool {
        self.published.get(&type_id).copied().unwrap_or(true)
    }

    pub fn meta_group(&self, type_id: u32) -> Option<u32> {
        self.meta_groups.get(&type_id).copied()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn load_and_lookup_compact_dimensions() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("dims.json");
        let mut dims = Dims::new(42);
        dims.systems
            .insert(30000142, (20000020, 10000002, "Jita".into()));
        dims.constellations
            .insert(20000020, (10000002, "Kimotoro".into()));
        dims.regions.insert(10000002, "The Forge".into());
        dims.types.insert(587, (6, "Rifter".into()));
        dims.groups.insert(6, (6, "Frigate".into()));
        dims.categories.insert(6, "Ship".into());
        dims.generated_at = 123;
        dims.security.insert(30000142, 0.945913);
        dims.coordinates.insert(30000142, (1.0, 2.0, 3.0));
        dims.meta_groups.insert(587, 2);
        std::fs::write(&path, serde_json::to_vec(&dims).unwrap()).unwrap();

        let loaded = Dims::load(path).unwrap();
        assert_eq!(loaded, dims);
        assert_eq!(loaded.build, 42);
        assert_eq!(loaded.generated_at, 123);
        assert_eq!(loaded.geography(30000142), (20000020, 10000002));
        assert_eq!(loaded.geography(1), (0, 0));
        assert_eq!(loaded.type_hierarchy(587), (6, 6));
        assert_eq!(loaded.system(30000142).unwrap().name, "Jita");
        assert_eq!(loaded.region_name(10000002), Some("The Forge"));
        assert_eq!(loaded.category_name(6), Some("Ship"));
        assert_eq!(loaded.security(30000142), Some(0.945913));
        assert_eq!(loaded.coordinates(30000142), Some((1.0, 2.0, 3.0)));
        assert_eq!(loaded.meta_group(587), Some(2));
    }

    #[test]
    fn old_dimensions_without_metadata_still_load() {
        let dims: Dims = serde_json::from_value(serde_json::json!({
            "build": 42,
            "systems": {"30000142": [20000020, 10000002, "Jita"]}
        }))
        .unwrap();
        assert_eq!(dims.generated_at, 0);
        assert!(dims.security.is_empty());
        assert!(dims.coordinates.is_empty());
        assert!(dims.meta_groups.is_empty());
        assert_eq!(dims.security(30000142), None);
        assert_eq!(dims.coordinates(30000142), None);
        assert_eq!(dims.meta_group(587), None);
    }
}
