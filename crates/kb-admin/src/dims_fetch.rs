use crate::net::{atomic_write, client, download_to_file, ensure_success, get_with_retry};
use anyhow::{Context, Result, bail};
use kb_core::dims::Dims;
use reqwest::{StatusCode, header};
use serde::Deserialize;
use serde_json::Value;
use std::{
    fs::{self, File},
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
};

const ZIP_LIMIT: u64 = 4 * 1024 * 1024 * 1024;
const LINE_LIMIT: usize = 4 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct FetchOptions {
    pub out: PathBuf,
    pub url: String,
    pub user_agent: String,
}

#[derive(Debug, Deserialize)]
#[serde(untagged)]
enum LocalizedName {
    Text(String),
    Map(std::collections::BTreeMap<String, String>),
}

impl LocalizedName {
    fn into_en(self) -> Result<String> {
        match self {
            Self::Text(name) => Ok(name),
            Self::Map(mut names) => names.remove("en").context("localized name has no en value"),
        }
    }
}

#[derive(Debug, Deserialize)]
struct PositionRow {
    x: f64,
    y: f64,
    z: f64,
}

#[derive(Debug, Deserialize)]
struct SystemRow {
    #[serde(rename = "_key")]
    id: u32,
    #[serde(rename = "constellationID")]
    constellation: u32,
    #[serde(rename = "regionID")]
    region: u32,
    name: LocalizedName,
    #[serde(rename = "securityClass", default)]
    _security_class: Option<serde_json::Value>,
    #[serde(rename = "securityStatus", alias = "security", default)]
    security: Option<f64>,
    #[serde(default)]
    position: Option<PositionRow>,
    #[serde(default)]
    x: Option<f64>,
    #[serde(default)]
    y: Option<f64>,
    #[serde(default)]
    z: Option<f64>,
}

#[derive(Debug, Deserialize)]
struct ConstellationRow {
    #[serde(rename = "_key")]
    id: u32,
    #[serde(rename = "regionID")]
    region: u32,
    name: LocalizedName,
}

#[derive(Debug, Deserialize)]
struct NamedRow {
    #[serde(rename = "_key")]
    id: u32,
    name: LocalizedName,
}

#[derive(Debug, Deserialize)]
struct TypeRow {
    #[serde(rename = "_key")]
    id: u32,
    #[serde(rename = "groupID")]
    group: u32,
    name: LocalizedName,
    #[serde(default)]
    published: Option<bool>,
    #[serde(rename = "metaGroupID", default)]
    meta_group: Option<u32>,
}

#[derive(Debug, Deserialize)]
struct GroupRow {
    #[serde(rename = "_key")]
    id: u32,
    #[serde(rename = "categoryID")]
    category: u32,
    name: LocalizedName,
}

fn member_index<R: std::io::Read + std::io::Seek>(
    archive: &zip::ZipArchive<R>,
    wanted: &str,
) -> Result<usize> {
    (0..archive.len())
        .find(|index| {
            archive
                .name_for_index(*index)
                .is_some_and(|name| name == wanted || name.ends_with(&format!("/{wanted}")))
        })
        .with_context(|| format!("SDE zip is missing {wanted}"))
}

fn read_lines<R, F>(archive: &mut zip::ZipArchive<R>, wanted: &str, mut callback: F) -> Result<()>
where
    R: std::io::Read + std::io::Seek,
    F: FnMut(&[u8]) -> Result<()>,
{
    let index = member_index(archive, wanted)?;
    let mut reader = BufReader::new(archive.by_index(index)?);
    let mut line = Vec::new();
    loop {
        line.clear();
        let read = reader.read_until(b'\n', &mut line)?;
        if read == 0 {
            break;
        }
        if line.len() > LINE_LIMIT {
            bail!("{wanted} line exceeds {LINE_LIMIT} bytes")
        }
        while line
            .last()
            .is_some_and(|byte| *byte == b'\n' || *byte == b'\r')
        {
            line.pop();
        }
        if !line.is_empty() {
            callback(&line)?;
        }
    }
    Ok(())
}

fn build_from_value(value: &Value) -> Option<u64> {
    ["buildNumber", "build", "build_number"]
        .iter()
        .find_map(|key| {
            let value = value.get(*key)?;
            value.as_u64().or_else(|| value.as_str()?.parse().ok())
        })
}

pub fn build_from_url(url: &str) -> Option<u64> {
    let filename = url.rsplit('/').next()?.split('?').next()?;
    let stem = filename
        .strip_prefix("eve-online-static-data-")?
        .strip_suffix("-jsonl.zip")?;
    if stem == "latest" {
        None
    } else {
        stem.parse().ok()
    }
}

/// Parse only the needed members, one JSONL record at a time (types.jsonl is large).
pub fn parse_archive(path: &Path, build_hint: Option<u64>) -> Result<Dims> {
    let file = File::open(path).with_context(|| format!("open {}", path.display()))?;
    let mut archive = zip::ZipArchive::new(file).context("read SDE zip central directory")?;
    let mut build = build_hint;
    read_lines(&mut archive, "_sde.jsonl", |line| {
        let value: Value = serde_json::from_slice(line)?;
        if let Some(found) = build_from_value(&value) {
            build = Some(found);
        }
        Ok(())
    })?;
    let mut dims = Dims::new(build.context("SDE build number is missing")?);
    read_lines(&mut archive, "mapSolarSystems.jsonl", |line| {
        let row: SystemRow = serde_json::from_slice(line)?;
        if let Some(security) = row.security {
            dims.security.insert(row.id, security);
        }
        let coordinates = row
            .position
            .map(|position| (position.x, position.y, position.z))
            .or_else(|| match (row.x, row.y, row.z) {
                (Some(x), Some(y), Some(z)) => Some((x, y, z)),
                _ => None,
            });
        if let Some(coordinates) = coordinates {
            dims.coordinates.insert(row.id, coordinates);
        }
        dims.systems
            .insert(row.id, (row.constellation, row.region, row.name.into_en()?));
        Ok(())
    })?;
    read_lines(&mut archive, "mapConstellations.jsonl", |line| {
        let row: ConstellationRow = serde_json::from_slice(line)?;
        dims.constellations
            .insert(row.id, (row.region, row.name.into_en()?));
        Ok(())
    })?;
    read_lines(&mut archive, "mapRegions.jsonl", |line| {
        let row: NamedRow = serde_json::from_slice(line)?;
        dims.regions.insert(row.id, row.name.into_en()?);
        Ok(())
    })?;
    read_lines(&mut archive, "types.jsonl", |line| {
        let row: TypeRow = serde_json::from_slice(line)?;
        let published = row.published.unwrap_or(true);
        dims.published.insert(row.id, published);
        if published {
            if let Some(meta_group) = row.meta_group {
                dims.meta_groups.insert(row.id, meta_group);
            }
            dims.types.insert(row.id, (row.group, row.name.into_en()?));
        }
        Ok(())
    })?;
    read_lines(&mut archive, "groups.jsonl", |line| {
        let row: GroupRow = serde_json::from_slice(line)?;
        dims.groups
            .insert(row.id, (row.category, row.name.into_en()?));
        Ok(())
    })?;
    read_lines(&mut archive, "categories.jsonl", |line| {
        let row: NamedRow = serde_json::from_slice(line)?;
        dims.categories.insert(row.id, row.name.into_en()?);
        Ok(())
    })?;
    Ok(dims)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    #[test]
    fn zip_jsonl_uses_english_names_and_streams_all_dimensions() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("sde.zip");
        let file = File::create(&path).unwrap();
        let mut zip = zip::ZipWriter::new(file);
        let options = zip::write::SimpleFileOptions::default();
        let members = [
            ("_sde.jsonl", r#"{"buildNumber":123456}"#),
            (
                "mapSolarSystems.jsonl",
                concat!(
                    r#"{"_key":30000142,"constellationID":20,"regionID":10,"name":{"en":"Jita","de":"Jita-de"},"securityClass":"B","securityStatus":0.945913,"position":{"x":1.0,"y":2.0,"z":3.0}}"#,
                    "\n",
                    r#"{"_key":30000143,"constellationID":20,"regionID":10,"name":"Perimeter","security":0.44,"x":4.0,"y":5.0,"z":6.0}"#,
                ),
            ),
            (
                "mapConstellations.jsonl",
                r#"{"_key":20,"regionID":10,"name":"Kimotoro"}"#,
            ),
            (
                "mapRegions.jsonl",
                r#"{"_key":10,"name":{"en":"The Forge"}}"#,
            ),
            (
                "types.jsonl",
                "{\"_key\":587,\"groupID\":6,\"name\":{\"en\":\"Rifter\"},\"published\":true,\"metaGroupID\":2}\n{\"_key\":1,\"groupID\":2,\"name\":\"Hidden\",\"published\":false,\"metaGroupID\":4}\n",
            ),
            (
                "groups.jsonl",
                r#"{"_key":6,"categoryID":6,"name":{"en":"Frigate"}}"#,
            ),
            ("categories.jsonl", r#"{"_key":6,"name":"Ship"}"#),
        ];
        for (name, contents) in members {
            zip.start_file(name, options).unwrap();
            zip.write_all(contents.as_bytes()).unwrap();
        }
        zip.finish().unwrap();
        let dims = parse_archive(&path, None).unwrap();
        assert_eq!(dims.build, 123456);
        assert!(dims.generated_at > 0);
        assert_eq!(dims.systems[&30000142], (20, 10, "Jita".into()));
        assert_eq!(dims.constellations[&20], (10, "Kimotoro".into()));
        assert_eq!(dims.regions[&10], "The Forge");
        assert_eq!(dims.types.len(), 1);
        assert_eq!(dims.types[&587], (6, "Rifter".into()));
        assert_eq!(dims.groups[&6], (6, "Frigate".into()));
        assert_eq!(dims.categories[&6], "Ship");
        assert_eq!(dims.security(30000142), Some(0.945913));
        assert_eq!(dims.security(30000143), Some(0.44));
        assert_eq!(dims.coordinates(30000142), Some((1.0, 2.0, 3.0)));
        assert_eq!(dims.coordinates(30000143), Some((4.0, 5.0, 6.0)));
        assert_eq!(dims.meta_group(587), Some(2));
        assert_eq!(dims.meta_group(1), None);
    }

    #[test]
    fn build_number_comes_from_redirected_filename() {
        assert_eq!(
            build_from_url("https://example/eve-online-static-data-987-jsonl.zip"),
            Some(987)
        );
        assert_eq!(
            build_from_url("https://example/eve-online-static-data-latest-jsonl.zip"),
            None
        );
    }
}

pub async fn fetch(options: FetchOptions) -> Result<Dims> {
    let http = client(&options.user_agent)?;
    fs::create_dir_all(options.out.join("tmp"))?;
    let dims_path = options.out.join("dims.json");
    let etag_path = options.out.join("dims.etag");
    let old_etag = fs::read_to_string(&etag_path)
        .ok()
        .map(|etag| etag.trim().to_owned())
        .filter(|etag| !etag.is_empty());
    let response = get_with_retry(|| {
        let request = http.get(&options.url);
        if let Some(etag) = &old_etag {
            request.header(header::IF_NONE_MATCH, etag)
        } else {
            request
        }
    })
    .await
    .context("download SDE")?;
    if response.status() == StatusCode::NOT_MODIFIED {
        let dims = Dims::load(&dims_path)?;
        return Ok(dims);
    }
    let response = ensure_success(response).await?;
    let response_etag = response
        .headers()
        .get(header::ETAG)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let build_hint = build_from_url(response.url().as_str());
    let temporary = options
        .out
        .join("tmp")
        .join(format!("sde-{}.zip", std::process::id()));
    download_to_file(response, &temporary, ZIP_LIMIT).await?;
    let result = parse_archive(&temporary, build_hint);
    let _ = fs::remove_file(&temporary);
    let dims = result?;
    atomic_write(&dims_path, &serde_json::to_vec_pretty(&dims)?)?;
    if let Some(etag) = response_etag {
        atomic_write(&etag_path, etag.as_bytes())?;
    } else {
        let _ = fs::remove_file(&etag_path);
    }
    Ok(dims)
}
