use clickhouse::Client;

pub const SCHEMA_SQL: &str = include_str!("../../../deploy/clickhouse/schema.sql");

pub async fn apply_schema(client: &Client) -> anyhow::Result<()> {
    for statement in SCHEMA_SQL.split(';') {
        let statement = statement.trim();
        if !statement.is_empty() {
            client.query_raw(statement).execute().await?;
        }
    }
    // Older deployments created kb.attackers.damage_done as UInt32. Keep the
    // schema idempotent while migrating existing tables to the signed type so
    // historical ESI records with negative damage can be stored without loss.
    client
        .query_raw("ALTER TABLE kb.attackers MODIFY COLUMN IF EXISTS damage_done Int64")
        .execute()
        .await?;
    client
        .query_raw("ALTER TABLE kb.kills MODIFY COLUMN IF EXISTS damage_taken Int64")
        .execute()
        .await?;
    Ok(())
}
