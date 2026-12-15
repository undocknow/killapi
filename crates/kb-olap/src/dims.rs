use crate::sql::insert_rows;
use clickhouse::{Client, Row};
use kb_core::dims::Dims;
use serde::Serialize;

#[derive(Clone, Debug, Serialize, Row)]
struct SystemRow {
    id: u32,
    constellation_id: u32,
    region_id: u32,
    name: String,
}
#[derive(Clone, Debug, Serialize, Row)]
struct ConstellationRow {
    id: u32,
    region_id: u32,
    name: String,
}
#[derive(Clone, Debug, Serialize, Row)]
struct RegionRow {
    id: u32,
    name: String,
}
#[derive(Clone, Debug, Serialize, Row)]
struct TypeRow {
    id: u32,
    group_id: u32,
    name: String,
}
#[derive(Clone, Debug, Serialize, Row)]
struct GroupRow {
    id: u32,
    category_id: u32,
    name: String,
}
#[derive(Clone, Debug, Serialize, Row)]
struct CategoryRow {
    id: u32,
    name: String,
}

pub async fn load_dims(client: &Client, dims: &Dims) -> anyhow::Result<()> {
    let systems: Vec<_> = dims
        .systems
        .iter()
        .map(
            |(&id, &(constellation_id, region_id, ref name))| SystemRow {
                id,
                constellation_id,
                region_id,
                name: name.clone(),
            },
        )
        .collect();
    let constellations: Vec<_> = dims
        .constellations
        .iter()
        .map(|(&id, &(region_id, ref name))| ConstellationRow {
            id,
            region_id,
            name: name.clone(),
        })
        .collect();
    let regions: Vec<_> = dims
        .regions
        .iter()
        .map(|(&id, name)| RegionRow {
            id,
            name: name.clone(),
        })
        .collect();
    let types: Vec<_> = dims
        .types
        .iter()
        .map(|(&id, &(group_id, ref name))| TypeRow {
            id,
            group_id,
            name: name.clone(),
        })
        .collect();
    let groups: Vec<_> = dims
        .groups
        .iter()
        .map(|(&id, &(category_id, ref name))| GroupRow {
            id,
            category_id,
            name: name.clone(),
        })
        .collect();
    let categories: Vec<_> = dims
        .categories
        .iter()
        .map(|(&id, name)| CategoryRow {
            id,
            name: name.clone(),
        })
        .collect();

    // A dimension load is a complete snapshot. Truncating first avoids stale
    // rows when an SDE removes an entity, and keeps the dictionaries small.
    for table in [
        "dim_system",
        "dim_constellation",
        "dim_region",
        "dim_type",
        "dim_group",
        "dim_category",
    ] {
        client
            .query_raw(&format!("TRUNCATE TABLE kb.{table}"))
            .execute()
            .await?;
    }
    insert_rows(client, "kb.dim_system", &systems, "dims-system").await?;
    insert_rows(
        client,
        "kb.dim_constellation",
        &constellations,
        "dims-constellation",
    )
    .await?;
    insert_rows(client, "kb.dim_region", &regions, "dims-region").await?;
    insert_rows(client, "kb.dim_type", &types, "dims-type").await?;
    insert_rows(client, "kb.dim_group", &groups, "dims-group").await?;
    insert_rows(client, "kb.dim_category", &categories, "dims-category").await?;
    for dictionary in ["system_names", "type_names"] {
        client
            .query_raw(&format!("SYSTEM RELOAD DICTIONARY kb.{dictionary}"))
            .execute()
            .await?;
    }
    Ok(())
}
