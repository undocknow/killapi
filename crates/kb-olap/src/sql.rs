use crate::grouping::MonthBucket;
use clickhouse::{Client, RowOwned};
use serde::Serialize;

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum Table {
    Attackers,
    Items,
    Kills,
}

impl Table {
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Attackers => "attackers",
            Self::Items => "items",
            Self::Kills => "kills",
        }
    }
}

#[derive(Clone, Debug)]
pub struct TableSet {
    pub attackers: String,
    pub items: String,
    pub kills: String,
}

impl TableSet {
    pub fn new(database: &str, next: bool) -> Self {
        let suffix = if next { "_next" } else { "" };
        Self {
            attackers: format!("{database}.attackers{suffix}"),
            items: format!("{database}.items{suffix}"),
            kills: format!("{database}.kills{suffix}"),
        }
    }

    pub fn table(&self, table: Table) -> &str {
        match table {
            Table::Attackers => &self.attackers,
            Table::Items => &self.items,
            Table::Kills => &self.kills,
        }
    }
}

impl Default for TableSet {
    fn default() -> Self {
        Self::new("kb", false)
    }
}

/// Build an anti-join using only server-bound parameters for values. The
/// identifier itself is chosen from TableSet, never supplied by a caller.
pub fn anti_join_sql(table: &str, _ids: &[u32]) -> String {
    format!(
        "SELECT killmail_id FROM {table} WHERE killmail_time >= {{t0:DateTime}} AND killmail_time < {{t1:DateTime}} AND killmail_id IN {{ids:Array(UInt32)}}"
    )
}

pub async fn existing_ids(
    client: &Client,
    table: &str,
    bucket: MonthBucket,
    ids: &[u32],
) -> clickhouse::error::Result<Vec<u32>> {
    if ids.is_empty() {
        return Ok(Vec::new());
    }
    let mut existing = Vec::new();
    // ClickHouse's HTTP form parser rejects very long query parameters. Keep
    // both the SQL and bound-parameter URL well below that limit on full packs.
    for chunk in ids.chunks(1_000) {
        let query = client
            .query_raw(&anti_join_sql(table, chunk))
            .param("t0", bucket.start)
            .param("t1", bucket.end)
            .param("ids", chunk);
        existing.extend(
            query
                .fetch_all::<crate::rows::IdRow>()
                .await?
                .into_iter()
                .map(|row| row.killmail_id),
        );
    }
    Ok(existing)
}

pub async fn insert_rows<T>(
    client: &Client,
    table: &str,
    rows: &[T],
    token: &str,
) -> clickhouse::error::Result<()>
where
    T: RowOwned + Serialize,
{
    if rows.is_empty() {
        return Ok(());
    }
    let mut insert = client
        .insert_unescaped::<T>(table)
        .await?
        .with_setting("insert_deduplication_token", token)
        .with_setting("async_insert", "0");
    for row in rows {
        insert.write(row).await?;
    }
    insert.end().await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn anti_join_binds_every_value_and_uses_month_bounds() {
        let sql = anti_join_sql("kb.kills", &[4, 8, 15]);
        assert_eq!(
            sql,
            "SELECT killmail_id FROM kb.kills WHERE killmail_time >= {t0:DateTime} AND killmail_time < {t1:DateTime} AND killmail_id IN {ids:Array(UInt32)}"
        );
        assert!(!sql.contains("4,8,15"));
        assert!(
            TableSet::default()
                .table(Table::Kills)
                .ends_with("kb.kills")
        );
        assert!(
            TableSet::new("kb", true)
                .table(Table::Items)
                .ends_with("kb.items_next")
        );
    }
}
