use crate::net::{atomic_write, body_bytes, client, ensure_success, get_with_retry};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::PathBuf,
};

const DATE_LIMIT: usize = 1024 * 1024;
const OPENAPI_LIMIT: usize = 64 * 1024 * 1024;

#[derive(Clone, Debug)]
pub struct WatchOptions {
    pub base_url: String,
    pub data_dir: PathBuf,
    pub user_agent: String,
}

#[derive(Clone, Debug, Serialize, Deserialize)]
struct WatchState {
    compatibility_date: String,
    sha256: String,
    observed: Value,
}

pub fn newest_date(value: &Value) -> Result<String> {
    let dates = match value {
        Value::Array(dates) => dates,
        Value::Object(object) => object
            .get("compatibility_dates")
            .or_else(|| object.get("compatibilityDates"))
            .or_else(|| object.get("dates"))
            .and_then(Value::as_array)
            .context("compatibility-dates response has no date array")?,
        _ => bail!("compatibility-dates response is not an object or array"),
    };
    dates
        .iter()
        .filter_map(Value::as_str)
        .max_by_key(|date| *date)
        .map(str::to_owned)
        .context("compatibility-dates response has no dates")
}

pub fn canonical(value: &Value) -> Value {
    match value {
        Value::Object(object) => {
            let mut sorted = BTreeMap::new();
            for (key, value) in object {
                sorted.insert(key.clone(), canonical(value));
            }
            Value::Object(sorted.into_iter().collect())
        }
        Value::Array(values) => Value::Array(values.iter().map(canonical).collect()),
        _ => value.clone(),
    }
}

fn pointer<'a>(root: &'a Value, reference: &str) -> Result<&'a Value> {
    let path = reference
        .strip_prefix('#')
        .context("only local OpenAPI $ref values are supported")?;
    if path.is_empty() {
        return Ok(root);
    }
    let mut current = root;
    for component in path.strip_prefix('/').unwrap_or(path).split('/') {
        let component = component.replace("~1", "/").replace("~0", "~");
        current = current
            .get(&component)
            .with_context(|| format!("unresolved OpenAPI reference {reference}"))?;
    }
    Ok(current)
}

pub fn resolve_refs(value: &Value, root: &Value) -> Result<Value> {
    fn resolve(value: &Value, root: &Value, stack: &mut Vec<String>) -> Result<Value> {
        match value {
            Value::Object(object) => {
                if let Some(reference) = object.get("$ref").and_then(Value::as_str) {
                    if stack.iter().any(|active| active == reference) {
                        let mut cycle = Map::new();
                        cycle.insert("$ref".into(), Value::String(reference.into()));
                        return Ok(Value::Object(cycle));
                    }
                    stack.push(reference.to_owned());
                    let target = resolve(pointer(root, reference)?, root, stack)?;
                    stack.pop();
                    let mut merged = target.as_object().cloned().unwrap_or_default();
                    for (key, value) in object {
                        if key != "$ref" {
                            merged.insert(key.clone(), resolve(value, root, stack)?);
                        }
                    }
                    return Ok(Value::Object(merged));
                }
                let mut result = Map::new();
                for (key, value) in object {
                    result.insert(key.clone(), resolve(value, root, stack)?);
                }
                Ok(Value::Object(result))
            }
            Value::Array(values) => Ok(Value::Array(
                values
                    .iter()
                    .map(|value| resolve(value, root, stack))
                    .collect::<Result<_>>()?,
            )),
            _ => Ok(value.clone()),
        }
    }
    resolve(value, root, &mut Vec::new())
}

fn route_observation(openapi: &Value) -> Result<Value> {
    let paths = openapi
        .get("paths")
        .and_then(Value::as_object)
        .context("OpenAPI paths is missing")?;
    let route = [
        "/killmails/{killmail_id}/{killmail_hash}",
        "/killmails/{killmail_id}/{killmail_hash}/",
    ]
    .iter()
    .find_map(|path| paths.get(*path))
    .context("OpenAPI killmail route is missing")?;
    let operation = route
        .get("get")
        .context("OpenAPI killmail GET operation is missing")?;
    let schema = operation
        .pointer("/responses/200/content/application~1json/schema")
        .or_else(|| operation.pointer("/responses/200/schema"))
        .context("OpenAPI killmail 200 schema is missing")?;
    let extension = operation
        .get("x-compatibility-date")
        .or_else(|| route.get("x-compatibility-date"))
        .context("OpenAPI killmail x-compatibility-date extension is missing")?;
    Ok(json!({
        "schema": resolve_refs(schema, openapi)?,
        "x-compatibility-date": extension,
    }))
}

fn diff_values(before: &Value, after: &Value, path: &str, changes: &mut Vec<Value>) {
    if before == after {
        return;
    }
    match (before, after) {
        (Value::Object(old), Value::Object(new)) => {
            let keys: BTreeSet<&String> = old.keys().chain(new.keys()).collect();
            for key in keys {
                let child_path = if path.is_empty() {
                    key.clone()
                } else {
                    format!("{path}.{key}")
                };
                match (old.get(key), new.get(key)) {
                    (Some(old), Some(new)) => diff_values(old, new, &child_path, changes),
                    (old, new) => changes.push(json!({
                        "path": child_path,
                        "before": old.unwrap_or(&Value::Null),
                        "after": new.unwrap_or(&Value::Null),
                    })),
                }
            }
        }
        _ => changes.push(json!({"path": path, "before": before, "after": after})),
    }
}

pub fn diff(before: Option<&Value>, after: &Value) -> Vec<Value> {
    let mut changes = Vec::new();
    if let Some(before) = before {
        diff_values(before, after, "", &mut changes);
    } else {
        diff_values(&Value::Null, after, "", &mut changes);
    }
    changes
}

pub async fn run(options: WatchOptions) -> Result<(bool, Value)> {
    let http = client(&options.user_agent)?;
    let base = options.base_url.trim_end_matches('/');
    let dates_url = format!("{base}/meta/compatibility-dates");
    let response = get_with_retry(|| http.get(&dates_url))
        .await
        .context("fetch compatibility dates")?;
    let dates: Value =
        serde_json::from_slice(&body_bytes(ensure_success(response).await?, DATE_LIMIT).await?)?;
    let compatibility_date = newest_date(&dates)?;
    let openapi_url = format!("{base}/meta/openapi.json");
    let response = get_with_retry(|| {
        http.get(&openapi_url)
            .header("X-Compatibility-Date", &compatibility_date)
    })
    .await
    .context("fetch OpenAPI")?;
    let openapi: Value =
        serde_json::from_slice(&body_bytes(ensure_success(response).await?, OPENAPI_LIMIT).await?)?;
    let observed = route_observation(&openapi)?;
    let fingerprint = hex::encode(Sha256::digest(serde_json::to_vec(&canonical(&observed))?));
    let state_path = options.data_dir.join("schema-watch.json");
    let previous = if state_path.exists() {
        Some(serde_json::from_slice::<WatchState>(&std::fs::read(
            &state_path,
        )?)?)
    } else {
        None
    };
    let changed = previous
        .as_ref()
        .is_none_or(|state| state.sha256 != fingerprint);
    let changes = diff(previous.as_ref().map(|state| &state.observed), &observed);
    let state = WatchState {
        compatibility_date: compatibility_date.clone(),
        sha256: fingerprint.clone(),
        observed,
    };
    atomic_write(&state_path, &serde_json::to_vec_pretty(&state)?)?;
    let prom = format!(
        "# HELP kb_schema_watch_changed Whether the pinned killmail schema changed\n# TYPE kb_schema_watch_changed gauge\nkb_schema_watch_changed {}\n",
        if changed { 1 } else { 0 },
    );
    atomic_write(&options.data_dir.join("schema-watch.prom"), prom.as_bytes())?;
    let report = json!({
        "changed": changed,
        "compatibility_date": compatibility_date,
        "sha256": fingerprint,
        "changes": changes,
    });
    Ok((changed, report))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compatibility_dates_choose_newest_and_refs_resolve() {
        assert_eq!(
            newest_date(&json!({"compatibility_dates":["2020-01-01","2026-01-01"]})).unwrap(),
            "2026-01-01"
        );
        let root = json!({
            "components": {"schemas": {"Killmail": {"type":"object","properties":{"id":{"type":"integer"}}}}},
            "schema": {"$ref":"#/components/schemas/Killmail"}
        });
        let resolved = resolve_refs(root.get("schema").unwrap(), &root).unwrap();
        assert_eq!(resolved["properties"]["id"]["type"], "integer");
    }

    #[test]
    fn canonical_hash_input_sorts_object_keys_and_diff_is_structural() {
        let old = json!({"b":2,"a":{"x":1,"y":2}});
        let new = json!({"a":{"x":1,"y":3},"b":2});
        let same = json!({"a":{"y":2,"x":1},"b":2});
        assert_eq!(canonical(&old), canonical(&same));
        let changes = diff(Some(&old), &new);
        assert_eq!(changes.len(), 1);
        assert_eq!(changes[0]["path"], "a.y");
    }
}
