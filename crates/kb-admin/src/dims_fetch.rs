use crate::net::{
    atomic_write, body_bytes, client, download_to_file, ensure_success, get_with_retry,
};
use anyhow::{Context, Result, bail};
use kb_core::dims::Dims;
use reqwest::{StatusCode, header};
use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::BTreeMap,
    fs::{self, File},
    io::{BufRead, BufReader},
    path::{Path, PathBuf},
};

const ZIP_LIMIT: u64 = 4 * 1024 * 1024 * 1024;
const LINE_LIMIT: usize = 4 * 1024 * 1024;
const METADATA_LIMIT: usize = 4 * 1024 * 1024;
const FLATBUFFER_LIMIT: usize = 512 * 1024 * 1024;
const ROWS_FIELD: u16 = 0;
const ENGLISH_FIELD: u16 = 1;

#[derive(Clone, Debug)]
pub struct FetchOptions {
    pub out: PathBuf,
    pub url: String,
    pub user_agent: String,
}

#[derive(Debug, Deserialize)]
struct ReleaseMetadata {
    #[serde(rename = "buildNumber")]
    build: u64,
    tables: BTreeMap<String, TableMetadata>,
}

#[derive(Debug, Deserialize)]
struct TableMetadata {
    flatbuffers: FlatBuffersMetadata,
}

#[derive(Debug, Deserialize)]
struct FlatBuffersMetadata {
    #[serde(rename = "binaryUrl")]
    binary_url: String,
}

#[derive(Debug, Default)]
struct FlatBufferTables {
    systems: Vec<u8>,
    constellations: Vec<u8>,
    regions: Vec<u8>,
    types: Vec<u8>,
    groups: Vec<u8>,
    categories: Vec<u8>,
}

#[cfg(test)]
const fn slot(field_id: u16) -> u16 {
    4 + field_id * 2
}

#[derive(Clone, Copy)]
struct FbTable<'a> {
    bytes: &'a [u8],
    pos: usize,
}

fn read_u16(bytes: &[u8], pos: usize) -> Result<u16> {
    let end = pos.checked_add(2).context("FlatBuffers offset overflow")?;
    let bytes = bytes
        .get(pos..end)
        .context("FlatBuffers u16 is out of bounds")?;
    Ok(u16::from_le_bytes(bytes.try_into().unwrap()))
}

fn read_u32(bytes: &[u8], pos: usize) -> Result<u32> {
    let end = pos.checked_add(4).context("FlatBuffers offset overflow")?;
    let bytes = bytes
        .get(pos..end)
        .context("FlatBuffers u32 is out of bounds")?;
    Ok(u32::from_le_bytes(bytes.try_into().unwrap()))
}

fn read_i32(bytes: &[u8], pos: usize) -> Result<i32> {
    let end = pos.checked_add(4).context("FlatBuffers offset overflow")?;
    let bytes = bytes
        .get(pos..end)
        .context("FlatBuffers i32 is out of bounds")?;
    Ok(i32::from_le_bytes(bytes.try_into().unwrap()))
}

fn read_f64(bytes: &[u8], pos: usize) -> Result<f64> {
    let end = pos.checked_add(8).context("FlatBuffers offset overflow")?;
    let bytes = bytes
        .get(pos..end)
        .context("FlatBuffers f64 is out of bounds")?;
    Ok(f64::from_le_bytes(bytes.try_into().unwrap()))
}

fn offset_target(bytes: &[u8], pos: usize) -> Result<usize> {
    let offset = usize::try_from(read_u32(bytes, pos)?).unwrap();
    pos.checked_add(offset)
        .context("FlatBuffers offset overflow")
}

impl<'a> FbTable<'a> {
    fn root(bytes: &'a [u8]) -> Result<Self> {
        Ok(Self {
            bytes,
            pos: offset_target(bytes, 0)?,
        })
    }

    fn field_pos(&self, field_id: u16) -> Result<Option<usize>> {
        let vtable_offset = read_i32(self.bytes, self.pos)?;
        let vtable = if vtable_offset >= 0 {
            self.pos
                .checked_sub(vtable_offset as usize)
                .context("FlatBuffers vtable is before the buffer")?
        } else {
            self.pos
                .checked_add(vtable_offset.unsigned_abs() as usize)
                .context("FlatBuffers vtable offset overflow")?
        };
        let vtable_size = usize::from(read_u16(self.bytes, vtable)?);
        let entry = 4 + usize::from(field_id) * 2;
        if entry + 2 > vtable_size {
            return Ok(None);
        }
        let offset = usize::from(read_u16(self.bytes, vtable + entry)?);
        if offset == 0 {
            return Ok(None);
        }
        self.pos
            .checked_add(offset)
            .map(Some)
            .context("FlatBuffers field offset overflow")
    }

    fn target(&self, field_id: u16) -> Result<Option<usize>> {
        self.field_pos(field_id)?
            .map(|pos| offset_target(self.bytes, pos))
            .transpose()
    }

    fn table(&self, field_id: u16) -> Result<Option<Self>> {
        Ok(self.target(field_id)?.map(|pos| Self {
            bytes: self.bytes,
            pos,
        }))
    }

    fn i32(&self, field_id: u16) -> Result<Option<i32>> {
        self.field_pos(field_id)?
            .map(|pos| read_i32(self.bytes, pos))
            .transpose()
    }

    fn f64(&self, field_id: u16) -> Result<Option<f64>> {
        self.field_pos(field_id)?
            .map(|pos| read_f64(self.bytes, pos))
            .transpose()
    }

    fn boolean(&self, field_id: u16) -> Result<Option<bool>> {
        self.field_pos(field_id)?
            .map(|pos| {
                self.bytes
                    .get(pos)
                    .copied()
                    .map(|value| value != 0)
                    .context("FlatBuffers bool is out of bounds")
            })
            .transpose()
    }

    fn string(&self, field_id: u16) -> Result<Option<String>> {
        let Some(pos) = self.target(field_id)? else {
            return Ok(None);
        };
        let len = usize::try_from(read_u32(self.bytes, pos)?).unwrap();
        let start = pos.checked_add(4).context("FlatBuffers string overflow")?;
        let end = start
            .checked_add(len)
            .context("FlatBuffers string length overflow")?;
        let bytes = self
            .bytes
            .get(start..end)
            .context("FlatBuffers string is out of bounds")?;
        Ok(Some(std::str::from_utf8(bytes)?.to_owned()))
    }
}

fn rows(bytes: &[u8]) -> Result<Vec<FbTable<'_>>> {
    let root = FbTable::root(bytes)?;
    let vector = root
        .target(ROWS_FIELD)?
        .context("FlatBuffers root is missing rows")?;
    let len = usize::try_from(read_u32(bytes, vector)?).unwrap();
    let start = vector
        .checked_add(4)
        .context("FlatBuffers vector overflow")?;
    let end = start
        .checked_add(
            len.checked_mul(4)
                .context("FlatBuffers vector length overflow")?,
        )
        .context("FlatBuffers vector length overflow")?;
    bytes
        .get(start..end)
        .context("FlatBuffers vector is out of bounds")?;
    let mut rows = Vec::with_capacity(len);
    for index in 0..len {
        let pos = start + index * 4;
        rows.push(FbTable {
            bytes,
            pos: offset_target(bytes, pos)?,
        });
    }
    Ok(rows)
}

fn required_id(row: &FbTable, field_id: u16, table: &str) -> Result<u32> {
    let value = row.i32(field_id)?.unwrap_or(0);
    u32::try_from(value).with_context(|| format!("{table} field {field_id} is not a valid u32"))
}

fn optional_id(row: &FbTable, field_id: u16, table: &str) -> Result<Option<u32>> {
    row.i32(field_id)?
        .map(|value| {
            u32::try_from(value)
                .with_context(|| format!("{table} field {field_id} is not a valid u32"))
        })
        .transpose()
}

fn required_name(row: &FbTable, field_id: u16, table: &str) -> Result<String> {
    let name = row
        .table(field_id)?
        .with_context(|| format!("{table} is missing name"))?;
    name.string(ENGLISH_FIELD)?
        .with_context(|| format!("{table} name is missing English text"))
}

fn required_f64(row: &FbTable, field_id: u16, _table: &str) -> Result<f64> {
    Ok(row.f64(field_id)?.unwrap_or(0.0))
}

fn parse_flatbuffers(build: u64, tables: &FlatBufferTables) -> Result<Dims> {
    let mut dims = Dims::new(build);
    for row in rows(&tables.systems)? {
        let id = required_id(&row, 0, "mapSolarSystems")?;
        let constellation = required_id(&row, 2, "mapSolarSystems")?;
        let region = required_id(&row, 16, "mapSolarSystems")?;
        let name = required_name(&row, 11, "mapSolarSystems")?;
        let security = required_f64(&row, 19, "mapSolarSystems")?;
        let position = row
            .table(13)?
            .context("mapSolarSystems is missing position")?;
        let coordinates = (
            required_f64(&position, 0, "mapSolarSystems.position")?,
            required_f64(&position, 1, "mapSolarSystems.position")?,
            required_f64(&position, 2, "mapSolarSystems.position")?,
        );
        dims.security.insert(id, security);
        dims.coordinates.insert(id, coordinates);
        dims.systems.insert(id, (constellation, region, name));
    }
    for row in rows(&tables.constellations)? {
        let id = required_id(&row, 0, "mapConstellations")?;
        let region = required_id(&row, 4, "mapConstellations")?;
        let name = required_name(&row, 2, "mapConstellations")?;
        dims.constellations.insert(id, (region, name));
    }
    for row in rows(&tables.regions)? {
        let id = required_id(&row, 0, "mapRegions")?;
        let name = required_name(&row, 4, "mapRegions")?;
        dims.regions.insert(id, name);
    }
    for row in rows(&tables.types)? {
        let id = required_id(&row, 0, "types")?;
        let group = required_id(&row, 6, "types")?;
        let published = row.boolean(17)?.unwrap_or(true);
        let meta_group = optional_id(&row, 12, "types")?;
        dims.published.insert(id, published);
        if published {
            if let Some(meta_group) = meta_group {
                dims.meta_groups.insert(id, meta_group);
            }
            let name = required_name(&row, 14, "types")?;
            dims.types.insert(id, (group, name));
        }
    }
    for row in rows(&tables.groups)? {
        let id = required_id(&row, 0, "groups")?;
        let category = required_id(&row, 3, "groups")?;
        let name = required_name(&row, 6, "groups")?;
        dims.groups.insert(id, (category, name));
    }
    for row in rows(&tables.categories)? {
        let id = required_id(&row, 0, "categories")?;
        let name = required_name(&row, 2, "categories")?;
        dims.categories.insert(id, name);
    }
    Ok(dims)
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
    use flatbuffers::{FlatBufferBuilder, TableFinishedWIPOffset, WIPOffset};
    use std::io::Write;

    fn finish_rows(
        builder: &mut FlatBufferBuilder,
        rows: &[WIPOffset<TableFinishedWIPOffset>],
    ) -> Vec<u8> {
        let rows = builder.create_vector(rows);
        let root = builder.start_table();
        builder.push_slot_always(slot(ROWS_FIELD), rows);
        let root = builder.end_table(root);
        builder.finish(root, None);
        builder.finished_data().to_vec()
    }

    fn localized(
        builder: &mut FlatBufferBuilder,
        english: &str,
        german: &str,
    ) -> WIPOffset<TableFinishedWIPOffset> {
        let german = builder.create_string(german);
        let english = builder.create_string(english);
        let name = builder.start_table();
        builder.push_slot_always(slot(0), german);
        builder.push_slot_always(slot(ENGLISH_FIELD), english);
        builder.end_table(name)
    }

    fn position(
        builder: &mut FlatBufferBuilder,
        x: f64,
        y: f64,
        z: f64,
    ) -> WIPOffset<TableFinishedWIPOffset> {
        let position = builder.start_table();
        builder.push_slot_always(slot(0), x);
        builder.push_slot_always(slot(1), y);
        builder.push_slot_always(slot(2), z);
        builder.end_table(position)
    }

    fn flatbuffer_tables() -> FlatBufferTables {
        let systems = {
            let mut builder = FlatBufferBuilder::new();
            let name = localized(&mut builder, "Jita", "Jita-de");
            let position = position(
                &mut builder,
                -1.29064861735e17,
                6.075530691e16,
                1.1746922706e17,
            );
            let row = builder.start_table();
            builder.push_slot_always(slot(0), 30000142_i32);
            builder.push_slot_always(slot(2), 20000020_i32);
            builder.push_slot_always(slot(11), name);
            builder.push_slot_always(slot(13), position);
            builder.push_slot_always(slot(16), 10000002_i32);
            builder.push_slot_always(slot(19), 0.945913_f64);
            let row = builder.end_table(row);
            finish_rows(&mut builder, &[row])
        };
        let constellations = {
            let mut builder = FlatBufferBuilder::new();
            let name = localized(&mut builder, "Kimotoro", "Kimotoro-de");
            let row = builder.start_table();
            builder.push_slot_always(slot(0), 20000020_i32);
            builder.push_slot_always(slot(2), name);
            builder.push_slot_always(slot(4), 10000002_i32);
            let row = builder.end_table(row);
            finish_rows(&mut builder, &[row])
        };
        let regions = {
            let mut builder = FlatBufferBuilder::new();
            let name = localized(&mut builder, "The Forge", "Die Forge");
            let row = builder.start_table();
            builder.push_slot_always(slot(0), 10000002_i32);
            builder.push_slot_always(slot(4), name);
            let row = builder.end_table(row);
            finish_rows(&mut builder, &[row])
        };
        let types = {
            let mut builder = FlatBufferBuilder::new();
            let name = localized(&mut builder, "Rifter", "Rifter-de");
            let row = builder.start_table();
            builder.push_slot_always(slot(0), 587_i32);
            builder.push_slot_always(slot(6), 25_i32);
            builder.push_slot_always(slot(12), 1_i32);
            builder.push_slot_always(slot(14), name);
            builder.push_slot_always(slot(17), true);
            let rifter = builder.end_table(row);
            let name = localized(&mut builder, "Hidden", "Versteckt");
            let row = builder.start_table();
            builder.push_slot_always(slot(0), 1_i32);
            builder.push_slot_always(slot(6), 2_i32);
            builder.push_slot_always(slot(12), 4_i32);
            builder.push_slot_always(slot(14), name);
            builder.push_slot_always(slot(17), false);
            let hidden = builder.end_table(row);
            let name = localized(&mut builder, "Zero", "Null");
            let row = builder.start_table();
            builder.push_slot_always(slot(14), name);
            let zero = builder.end_table(row);
            finish_rows(&mut builder, &[rifter, hidden, zero])
        };
        let groups = {
            let mut builder = FlatBufferBuilder::new();
            let name = localized(&mut builder, "Frigate", "Fregatte");
            let row = builder.start_table();
            builder.push_slot_always(slot(0), 25_i32);
            builder.push_slot_always(slot(3), 6_i32);
            builder.push_slot_always(slot(6), name);
            let row = builder.end_table(row);
            finish_rows(&mut builder, &[row])
        };
        let categories = {
            let mut builder = FlatBufferBuilder::new();
            let name = localized(&mut builder, "Ship", "Schiff");
            let row = builder.start_table();
            builder.push_slot_always(slot(0), 6_i32);
            builder.push_slot_always(slot(2), name);
            let row = builder.end_table(row);
            finish_rows(&mut builder, &[row])
        };
        FlatBufferTables {
            systems,
            constellations,
            regions,
            types,
            groups,
            categories,
        }
    }

    #[test]
    fn flatbuffers_use_official_dimensions_and_english_names() {
        let dims = parse_flatbuffers(3857798, &flatbuffer_tables()).unwrap();
        assert_eq!(dims.build, 3857798);
        assert_eq!(dims.systems[&30000142], (20000020, 10000002, "Jita".into()));
        assert_eq!(
            dims.constellations[&20000020],
            (10000002, "Kimotoro".into())
        );
        assert_eq!(dims.regions[&10000002], "The Forge");
        assert_eq!(dims.types.len(), 2);
        assert_eq!(dims.types[&587], (25, "Rifter".into()));
        assert_eq!(dims.types[&0], (0, "Zero".into()));
        assert_eq!(dims.groups[&25], (6, "Frigate".into()));
        assert_eq!(dims.categories[&6], "Ship");
        assert_eq!(dims.security(30000142), Some(0.945913));
        assert_eq!(
            dims.coordinates(30000142),
            Some((-1.29064861735e17, 6.075530691e16, 1.1746922706e17))
        );
        assert_eq!(dims.meta_group(587), Some(1));
        assert_eq!(dims.meta_group(1), None);
        assert_eq!(dims.meta_group(0), None);
        assert!(dims.is_published(587));
        assert!(!dims.is_published(1));
        assert!(dims.is_published(0));
        assert_eq!(dims.published.len(), 3);
    }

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

async fn download_table(
    http: &reqwest::Client,
    metadata: &ReleaseMetadata,
    name: &str,
) -> Result<Vec<u8>> {
    let url = metadata
        .tables
        .get(name)
        .with_context(|| format!("SDE metadata is missing table {name}"))?
        .flatbuffers
        .binary_url
        .as_str();
    let response = get_with_retry(|| http.get(url))
        .await
        .with_context(|| format!("download SDE table {name}"))?;
    let response = ensure_success(response).await?;
    body_bytes(response, FLATBUFFER_LIMIT)
        .await
        .with_context(|| format!("read SDE FlatBuffers table {name}"))
}

async fn fetch_release(http: &reqwest::Client, response: reqwest::Response) -> Result<Dims> {
    let metadata_bytes = body_bytes(response, METADATA_LIMIT)
        .await
        .context("read SDE release metadata")?;
    let metadata: ReleaseMetadata =
        serde_json::from_slice(&metadata_bytes).context("decode SDE release metadata")?;
    let tables = FlatBufferTables {
        systems: download_table(http, &metadata, "mapSolarSystems").await?,
        constellations: download_table(http, &metadata, "mapConstellations").await?,
        regions: download_table(http, &metadata, "mapRegions").await?,
        types: download_table(http, &metadata, "types").await?,
        groups: download_table(http, &metadata, "groups").await?,
        categories: download_table(http, &metadata, "categories").await?,
    };
    parse_flatbuffers(metadata.build, &tables)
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
    let is_zip = options
        .url
        .split('?')
        .next()
        .is_some_and(|url| url.ends_with(".zip"));
    let dims = if is_zip {
        let build_hint = build_from_url(response.url().as_str());
        let temporary = options
            .out
            .join("tmp")
            .join(format!("sde-{}.zip", std::process::id()));
        download_to_file(response, &temporary, ZIP_LIMIT).await?;
        let result = parse_archive(&temporary, build_hint);
        let _ = fs::remove_file(&temporary);
        result?
    } else {
        fetch_release(&http, response).await?
    };
    atomic_write(&dims_path, &serde_json::to_vec_pretty(&dims)?)?;
    if let Some(etag) = response_etag {
        atomic_write(&etag_path, etag.as_bytes())?;
    } else {
        let _ = fs::remove_file(&etag_path);
    }
    Ok(dims)
}
