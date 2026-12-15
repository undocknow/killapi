use clickhouse::Client;

pub const SCHEMA_SQL: &str = include_str!("../../../deploy/clickhouse/schema.sql");

pub async fn apply_schema(client: &Client) -> anyhow::Result<()> {
    for statement in SCHEMA_SQL.split(';') {
        let statement = statement.trim();
        if !statement.is_empty() {
            client.query_raw(statement).execute().await?;
        }
    }
    Ok(())
}
