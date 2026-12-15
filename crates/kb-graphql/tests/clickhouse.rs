use clickhouse::Client;
use kb_graphql::compiler::{compile_killmails, compile_stats, compile_top};
use kb_graphql::model::{
    DateTime, EntityFilter, KillmailFilter, Order, Role, StatDimension, StatMetric, TimeRange,
    fetch_json,
};

fn test_client() -> Option<Client> {
    let url = std::env::var("KB_TEST_CLICKHOUSE_URL").ok()?;
    let user = std::env::var("KB_TEST_CLICKHOUSE_USER").unwrap_or_else(|_| "kb_graphql".into());
    let password = std::env::var("KB_TEST_CLICKHOUSE_PASSWORD")
        .or_else(|_| std::env::var("KB_CH_API_PASSWORD"))
        .unwrap_or_default();
    Some(
        Client::default()
            .with_url(url)
            .with_user(user)
            .with_password(password),
    )
}

fn filter() -> KillmailFilter {
    KillmailFilter {
        time: Some(TimeRange {
            from: DateTime(1_704_067_200),
            to: DateTime(1_704_153_600),
        }),
        ..Default::default()
    }
}

#[tokio::test]
async fn clickhouse_executes_all_query_shapes() {
    let Some(client) = test_client() else { return };
    let s1 = compile_killmails(Some(&filter()), 2, None, Order::Desc, 366).unwrap();
    fetch_json(&client, &s1).await.expect("S1 query");

    let mut s2_filter = filter();
    s2_filter.attacker = Some(EntityFilter {
        character: Some(vec![kb_graphql::model::Long(1)]),
        ..Default::default()
    });
    let s2 = compile_killmails(Some(&s2_filter), 2, None, Order::Asc, 366).unwrap();
    fetch_json(&client, &s2).await.expect("S2 query");

    let s3 = compile_stats(
        &filter(),
        &[StatDimension::AttackerCharacter],
        &[StatMetric::Kills, StatMetric::DamageDone],
        10,
        366,
    )
    .unwrap();
    fetch_json(&client, &s3).await.expect("S3 query");

    let top = compile_top(
        &filter(),
        StatDimension::AttackerShipType,
        Role::Attacker,
        10,
        366,
    )
    .unwrap();
    fetch_json(&client, &top).await.expect("top query");
}

#[tokio::test]
async fn clickhouse_graphql_user_is_read_only_when_selected() {
    let Some(client) = test_client() else { return };
    let current = client
        .query("SELECT currentUser() AS user FORMAT JSONEachRow")
        .fetch_bytes("JSONEachRow")
        .expect("current user query")
        .collect()
        .await
        .expect("current user response");
    let body = String::from_utf8(current.to_vec()).expect("UTF-8 current user response");
    let user = serde_json::from_str::<serde_json::Value>(body.lines().next().unwrap_or("{}"))
        .expect("current user JSON")
        .get("user")
        .and_then(serde_json::Value::as_str)
        .unwrap_or_default()
        .to_owned();
    if user != "kb_graphql" {
        return;
    }
    let table = format!("kb.__graphql_readonly_{}", std::process::id());
    let result = client
        .query(&format!("CREATE TABLE {table} (id UInt8) ENGINE = Memory"))
        .execute()
        .await;
    assert!(
        result.is_err(),
        "kb_graphql should not be able to create tables"
    );
}
