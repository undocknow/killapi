# GraphQL

`POST /graphql` serves queries and subscriptions. Introspection is enabled through the normal `__schema` and `__type` fields. The Portal embeds Apollo GraphiQL for documentation, completion, variables, history, and query execution.

Queries use a 250 ms deadline. A timeout is an explicit error, not an incomplete result. Subscription responses use `text/event-stream`, not WebSocket:

```http
POST /graphql
Accept: text/event-stream
Content-Type: application/json
```

```json
{"query":"subscription { killmail(after: 0) { id hash time systemId raw } }"}
```

`after` is the store event sequence. Each `next` event contains a normal GraphQL response in its `data` field. The stream ends with `complete` when the operation completes. `/graphql/stream` accepts the same request body. `POST /graphql` also accepts `text/event-stream` for Apollo GraphiQL subscriptions.

The subscription returns `id`, `hash`, `time`, `systemId`, and `raw` from the store record, so it does not depend on ClickHouse or Tantivy catching up.
