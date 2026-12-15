use async_graphql::{Request as GraphRequest, Variables};
use axum::{
    Router,
    body::{Body, to_bytes},
    extract::{Request, State},
    http::{Method, StatusCode},
    response::Response,
    routing::any,
};
use clickhouse::Client;
use kb_core::{
    ids::Hash20,
    store::{Event, FormatInfo, Record, RemoteState, StoreError, StoreView},
};
use kb_graphql::{build_schema, router};
use serde_json::{Value, json};
use std::{collections::VecDeque, sync::Arc};
use tokio::{net::TcpListener, sync::Mutex, task::JoinHandle};
use tower::ServiceExt;

#[derive(Clone)]
struct TestStore {
    record: Option<Record>,
    high_seq: u64,
}

#[async_trait::async_trait]
impl StoreView for TestStore {
    async fn has(&self, id: u32) -> Result<bool, StoreError> {
        Ok(self.record.as_ref().is_some_and(|record| record.id.0 == id))
    }
    async fn get(&self, _id: u32) -> Result<Option<Record>, StoreError> {
        Ok(self.record.clone())
    }
    async fn events_after(&self, _seq: u64, _limit: usize) -> Result<Vec<Event>, StoreError> {
        Ok(Vec::new())
    }
    async fn high_seq(&self) -> Result<u64, StoreError> {
        Ok(self.high_seq)
    }
    async fn status(&self) -> Result<RemoteState, StoreError> {
        Ok(RemoteState::default())
    }
    async fn format(&self, _id: u16) -> Result<Option<FormatInfo>, StoreError> {
        Ok(None)
    }
    async fn iter_pack(&self, _pack_no: u32) -> Result<Vec<Record>, StoreError> {
        Ok(Vec::new())
    }
    async fn iter_unsealed(&self) -> Result<Vec<Record>, StoreError> {
        Ok(Vec::new())
    }
}

struct JsonClickHouse {
    client: Client,
    requests: Arc<Mutex<Vec<String>>>,
    task: JoinHandle<()>,
}

impl JsonClickHouse {
    async fn new(responses: Vec<String>) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let responses = Arc::new(Mutex::new(VecDeque::from(responses)));
        let requests = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new()
            .fallback(any(
                |State((responses, requests)): State<(
                    Arc<Mutex<VecDeque<String>>>,
                    Arc<Mutex<Vec<String>>>,
                )>,
                 request: Request| async move {
                    let body = to_bytes(request.into_body(), 16 * 1024 * 1024)
                        .await
                        .unwrap();
                    requests
                        .lock()
                        .await
                        .push(String::from_utf8_lossy(&body).into_owned());
                    let body = responses.lock().await.pop_front().unwrap_or_default();
                    Response::builder()
                        .status(StatusCode::OK)
                        .body(Body::from(body))
                        .unwrap()
                },
            ))
            .with_state((responses, requests.clone()));
        let task = tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        Self {
            client: Client::default().with_url(format!("http://{addr}")),
            requests,
            task,
        }
    }

    async fn query_bodies(&self) -> Vec<String> {
        self.requests.lock().await.clone()
    }
}

impl Drop for JsonClickHouse {
    fn drop(&mut self) {
        self.task.abort();
    }
}

fn store() -> Arc<TestStore> {
    Arc::new(TestStore {
        record: Some(Record::new(
            42,
            Hash20([7; 20]),
            1,
            br#"{"killmail_id":42}"#.as_slice(),
        )),
        high_seq: 10,
    })
}

fn kill_row() -> Value {
    json!({
        "killmail_id": 42,
        "killmail_time": 1_704_067_200,
        "solar_system_id": 30_000_142,
        "constellation_id": 20_000_020,
        "region_id": 10_000_002,
        "war_id": 0,
        "victim_character_id": 9007199254740993_u64,
        "victim_corporation_id": 100,
        "victim_alliance_id": 0,
        "victim_faction_id": 0,
        "victim_ship_type_id": 17,
        "victim_ship_group_id": 25,
        "victim_ship_category_id": 6,
        "damage_taken": 1234,
        "attackers_count": 1,
        "npc_only": 0,
        "solo": 1,
        "fb_character_id": 55,
        "fb_corporation_id": 100,
        "fb_alliance_id": 0,
        "fb_faction_id": 0,
        "fb_ship_type_id": 18,
        "fb_weapon_type_id": 19
    })
}

#[tokio::test]
async fn killmail_queries_decode_rows_and_resolve_store_fields() {
    let clickhouse = JsonClickHouse::new(vec![
        format!("{}\n", kill_row()),
        format!("{}\n", kill_row()),
    ])
    .await;
    let schema = build_schema(clickhouse.client.clone(), store(), 366);
    let response = schema.execute(r#"{ killmail(id: 42) { id hash time systemId constellationId regionId victim { characterId corporationId shipTypeId shipGroupId shipCategoryId damageTaken } finalBlow { characterId shipTypeId weaponTypeId } attackersCount raw } }"#).await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json().unwrap();
    let item = &data["killmail"];
    assert_eq!(item["id"], 42);
    assert_eq!(item["hash"], "0707070707070707070707070707070707070707");
    assert_eq!(item["time"], "2024-01-01T00:00:00Z");
    assert_eq!(item["victim"]["characterId"], 9_007_199_254_740_993_u64);
    assert_eq!(item["raw"], "{\"killmail_id\":42}");
    assert_eq!(item["finalBlow"]["weaponTypeId"], 19);

    let response = schema
        .execute("{ killmails(first: 1) { items { id hash raw } next } }")
        .await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json().unwrap();
    assert_eq!(data["killmails"]["items"].as_array().unwrap().len(), 1);
    assert!(data["killmails"]["next"].is_null());
    let bodies = clickhouse.query_bodies().await;
    assert_eq!(bodies.len(), 2);
    assert!(bodies[0].contains("killmail_id = {p0:UInt32}"));
    assert!(bodies[1].contains("LIMIT {p0:UInt32}"));
}

#[tokio::test]
async fn stats_top_and_status_decode_dynamic_json_rows() {
    let clickhouse = JsonClickHouse::new(vec![
        "{\"key0\":\"2024-01-01\",\"value0\":2,\"value1\":1234}\n".into(),
        "{\"id\":17,\"name\":\"Rifter\",\"kills\":2,\"value\":12.5}\n".into(),
        "{\"cursor\":4,\"kills\":9,\"extractor_version\":1}\n".into(),
    ])
    .await;
    let schema = build_schema(clickhouse.client.clone(), store(), 366);
    let time = "time: {from: \"2024-01-01T00:00:00Z\", to: \"2024-01-02T00:00:00Z\"}";
    let response = schema.execute(format!("{{ stats(filter: {{{time}}}, groupBy: [DAY], metrics: [KILLS, DAMAGE_TAKEN]) {{ keys values }} }}")).await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json().unwrap();
    assert_eq!(data["stats"][0]["keys"], json!(["2024-01-01"]));
    assert_eq!(data["stats"][0]["values"], json!([2.0, 1234.0]));

    let response = schema
        .execute(format!(
            "{{ top(filter: {{{time}}}, entity: ATTACKER_SHIP_TYPE) {{ id name kills value }} }}"
        ))
        .await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json().unwrap();
    assert_eq!(
        data["top"][0],
        json!({"id": 17, "name": "Rifter", "kills": 2, "value": 12.5})
    );

    let response = schema
        .execute("{ olapStatus { lagEvents kills extractorVersion } }")
        .await;
    assert!(response.errors.is_empty(), "{:?}", response.errors);
    let data = response.data.into_json().unwrap();
    assert_eq!(
        data["olapStatus"],
        json!({"lagEvents": 6, "kills": 9, "extractorVersion": 1})
    );
}

#[tokio::test]
async fn http_headers_cors_and_standard_request_errors() {
    let clickhouse = JsonClickHouse::new(Vec::new()).await;
    let schema = build_schema(clickhouse.client.clone(), store(), 366);
    let app = router(schema, 30);
    let query = "{ __schema { queryType { name } } }";
    let response = app
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri(format!("/graphql?query={}", urlencoding(query)))
                .method(Method::GET)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()["cache-control"],
        "public, max-age=30, stale-while-revalidate=120"
    );
    assert_eq!(response.headers()["access-control-allow-origin"], "*");

    let response = app
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/graphql")
                .method(Method::POST)
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&GraphRequest::new(query)).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");

    let response = app
        .oneshot(
            axum::http::Request::builder()
                .uri("/graphql?query=not-a-query")
                .method(Method::GET)
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "no-store");
}

fn urlencoding(value: &str) -> String {
    value
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (byte as char).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect()
}

#[test]
fn variables_are_accepted_for_normalized_http_requests() {
    let request =
        GraphRequest::new("query Q($first: Int) { killmails(first: $first) { items { id } } }")
            .variables(Variables::from_json(json!({"first": 1})));
    assert!(
        matches!(request.variables.get("first"), Some(async_graphql::Value::Number(number)) if number.as_u64() == Some(1))
    );
}
