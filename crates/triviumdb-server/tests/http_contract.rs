use axum::{
    body::Body,
    http::{Request, StatusCode, header},
};
use http_body_util::BodyExt;
use serde_json::Value;
use std::time::Duration;
use tower::ServiceExt;
use triviumdb::database::{Config, StorageMode};
use triviumdb_server::{ServerConfig, build_app};

#[tokio::test]
async fn 解析前请求身份与路径和方法拒绝保留统一信封() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("transport.tdb");
    let (app, shutdown) = triviumdb_server::build_app_with_shutdown(ServerConfig {
        database_path: path.clone(),
        database: Config {
            dim: 2,
            auto_build_quiver: false,
            ..Default::default()
        },
        max_body_bytes: 8,
        ..Default::default()
    })
    .await
    .unwrap();
    for (method, uri, raw, status, code, legacy, field) in [
        (
            "GET",
            "/v1/nodes/invalid",
            "",
            StatusCode::BAD_REQUEST,
            "TDB_INVALID_INPUT",
            "INVALID_REQUEST",
            Some("path"),
        ),
        (
            "POST",
            "/v1/nodes/1",
            "",
            StatusCode::METHOD_NOT_ALLOWED,
            "TDB_HTTP_METHOD_NOT_ALLOWED",
            "METHOD_NOT_ALLOWED",
            None,
        ),
        (
            "POST",
            "/v1/tql",
            "{",
            StatusCode::BAD_REQUEST,
            "TDB_INVALID_INPUT",
            "INVALID_REQUEST",
            None,
        ),
        (
            "POST",
            "/v1/tql",
            "123456789",
            StatusCode::PAYLOAD_TOO_LARGE,
            "TDB_HTTP_REQUEST_TOO_LARGE",
            "PAYLOAD_TOO_LARGE",
            None,
        ),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method(method)
                    .uri(uri)
                    .header("x-request-id", "before-body")
                    .header("content-type", "application/json")
                    .body(Body::from(raw))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), status);
        assert_eq!(response.headers()["x-request-id"], "before-body");
        let error = json(response).await;
        assert_eq!(error["schema_version"], 1);
        assert_eq!(error["code"], code);
        assert_eq!(error["legacyCode"], legacy);
        assert_eq!(error["retryable"], false);
        assert!(error.get("write").is_none());
        if let Some(field) = field {
            assert_eq!(error["target"], serde_json::json!({"field":field}));
        }
    }
    shutdown.shutdown().await.unwrap();
    let mut reopened =
        triviumdb::Database::<f32>::open_read_only(path.to_str().unwrap(), 2).unwrap();
    assert!(reopened.all_node_ids().unwrap().is_empty());
    reopened.close().unwrap();
}

#[tokio::test]
async fn plan_execute来源与写入结果按共享契约传递() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("query-sources.tdb");
    let config = Config {
        dim: 2,
        auto_build_quiver: false,
        max_query_rows: Some(1),
        row_overflow: triviumdb::database::RowOverflowPolicy::Throw,
        ..Default::default()
    };
    let mut seed =
        triviumdb::Database::<f32>::open_with_config(path.to_str().unwrap(), config).unwrap();
    seed.insert_with_id(7, &[1., 0.], serde_json::json!({"kind":"alpha"}))
        .unwrap();
    seed.insert_with_id(8, &[0., 1.], serde_json::json!({"kind":"beta"}))
        .unwrap();
    seed.create_unique_index("kind").unwrap();
    seed.close().unwrap();
    let (app, shutdown) = triviumdb_server::build_app_with_shutdown(ServerConfig {
        database_path: path.clone(),
        database: config,
        ..Default::default()
    })
    .await
    .unwrap();
    let cases: Value = serde_json::from_str(include_str!(
        "../../../tests/contracts/query_execution_diagnostics.json"
    ))
    .unwrap();
    for case in cases["cases"].as_array().unwrap() {
        let response = request(
            app.clone(),
            "POST",
            "/v1/tql",
            Some(serde_json::json!({"query":case["query"],"mutation":case["mutation"]})),
            &[],
        )
        .await;
        assert_eq!(
            response.status().as_u16(),
            case["http_status"].as_u64().unwrap() as u16,
            "{case}"
        );
        let error = json(response).await;
        assert_eq!(error["schema_version"], 1);
        assert_eq!(error["code"], case["code"], "{case}");
        assert_eq!(error["stage"], case["stage"], "{case}");
        assert_eq!(
            error["target"],
            serde_json::json!({"query_span":case["span"]}),
            "{case}"
        );
        assert_eq!(error["write"], case["write"], "{case}");
        assert_eq!(error["retryable"], false);
    }
    shutdown.shutdown().await.unwrap();
    let mut reopened =
        triviumdb::Database::<f32>::open_with_config(path.to_str().unwrap(), config).unwrap();
    assert_eq!(reopened.all_node_ids().unwrap(), vec![7, 8]);
    for (id, vector, kind) in [(7, vec![1., 0.], "alpha"), (8, vec![0., 1.], "beta")] {
        let node = reopened.get(id).unwrap().unwrap();
        assert_eq!(node.vector, vector);
        assert_eq!(node.payload, serde_json::json!({"kind":kind}));
        assert!(node.edges.is_empty());
    }
    reopened.close().unwrap();
}

#[tokio::test]
async fn tql错误阶段及源码位置遵守共享契约() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("diagnostics.tdb");
    let config = Config {
        dim: 2,
        auto_build_quiver: false,
        ..Default::default()
    };
    let mut seed =
        triviumdb::Database::<f32>::open_with_config(path.to_str().unwrap(), config).unwrap();
    seed.insert_with_id(7, &[1., 0.], serde_json::json!({"saved":"完整事实"}))
        .unwrap();
    seed.close().unwrap();
    let (app, shutdown) = triviumdb_server::build_app_with_shutdown(ServerConfig {
        database_path: path.clone(),
        database: config,
        ..Default::default()
    })
    .await
    .unwrap();
    let cases: Value = serde_json::from_str(include_str!(
        "../../../tests/contracts/query_diagnostics.json"
    ))
    .unwrap();
    for case in cases["cases"].as_array().unwrap() {
        let response = request(
            app.clone(),
            "POST",
            "/v1/tql",
            Some(serde_json::json!({
                "query":case["query"],"mutation":case["mutation"] == true
            })),
            &[],
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{case}");
        let error = json(response).await;
        assert_eq!(error["schema_version"], 1);
        assert_eq!(error["code"], "TDB_QUERY_PARSE");
        assert_eq!(error["legacyCode"], "QUERY_PARSE_ERROR");
        assert_eq!(error["retryable"], false);
        assert_eq!(error["stage"], case["stage"], "{case}");
        assert_eq!(error["target"]["query_span"], case["span"], "{case}");
        if case["mutation"] == true {
            assert_eq!(
                error["write"],
                serde_json::json!({"phase":"validation","outcome":"not_committed"})
            );
        }
        if case["span"].is_null() {
            assert!(error.get("target").is_none());
        }
        assert!(error["details"]["reason"].is_string());
    }
    let cases: Value = serde_json::from_str(include_str!(
        "../../../tests/contracts/prepared_diagnostics.json"
    ))
    .unwrap();
    for case in cases["cases"].as_array().unwrap() {
        let prepared = request(
            app.clone(),
            "POST",
            "/v1/prepared",
            Some(serde_json::json!({"query":case["query"]})),
            &[],
        )
        .await;
        assert_eq!(prepared.status(), StatusCode::OK, "{case}");
        let prepared = json(prepared).await;
        let id = prepared["preparedId"].as_str().unwrap();
        let response = request(
            app.clone(),
            "POST",
            &format!("/v1/prepared/{id}/execute"),
            Some(serde_json::json!({"parameters":case["parameters"]})),
            &[],
        )
        .await;
        let expected_status = if case["code"] == "TDB_QUERY_EXECUTION" {
            StatusCode::UNPROCESSABLE_ENTITY
        } else {
            StatusCode::BAD_REQUEST
        };
        assert_eq!(response.status(), expected_status, "{case}");
        let error = json(response).await;
        assert_eq!(error["code"], case["code"]);
        assert_eq!(error["stage"], "bind");
        let mut target = serde_json::json!({"parameter":case["parameter"]});
        if let Some(span) = case.get("span") {
            target["query_span"] = span.clone();
        }
        assert_eq!(error["target"], target, "{case}");
        assert_eq!(error["retryable"], false);
        if let Some(details) = case.get("details") {
            assert_eq!(&error["details"], details);
        } else {
            assert_eq!(error["details"].as_object().unwrap().len(), 1);
            assert!(!error["details"]["reason"].as_str().unwrap().is_empty());
        }
    }
    let response = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "operations":[{"op":"insert","vector":[1],"payload":{"state":"rejected"}}]
        })),
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let error = json(response).await;
    assert_eq!(error["code"], "TDB_DIMENSION_MISMATCH");
    assert_eq!(error["details"], serde_json::json!({"expected":2,"got":1}));
    assert_eq!(
        error["write"],
        serde_json::json!({"phase":"validation","outcome":"not_committed","transaction_consumed":true})
    );
    assert_eq!(error["retryable"], false);
    shutdown.shutdown().await.unwrap();
    let mut reopened =
        triviumdb::Database::<f32>::open_with_config(path.to_str().unwrap(), config).unwrap();
    assert_eq!(reopened.all_node_ids().unwrap(), vec![7]);
    let node = reopened.get(7).unwrap().unwrap();
    assert_eq!(node.vector, vec![1., 0.]);
    assert_eq!(node.payload, serde_json::json!({"saved":"完整事实"}));
    assert!(node.edges.is_empty());
    reopened.close().unwrap();
}

#[tokio::test]
async fn 关闭句柄完成后保留router仍释放数据库文件并拒绝新查询() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("shutdown.tdb");
    let (router, shutdown) = triviumdb_server::build_app_with_shutdown(ServerConfig {
        database_path: path.clone(),
        database: Config {
            dim: 2,
            auto_build_quiver: false,
            ..Default::default()
        },
        ..Default::default()
    })
    .await
    .unwrap();
    let response = request(
        router.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query":"CREATE ({name: \"saved\"})",
            "mutation":true
        })),
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json(response).await["affected"], 1);
    shutdown.shutdown().await.unwrap();
    let response = request(
        router.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query":"MATCH (n) RETURN n"
        })),
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let error = json(response).await;
    assert_eq!(error["schema_version"], 1);
    assert_eq!(error["code"], "TDB_DATABASE_CLOSED");
    assert_eq!(error["details"], serde_json::json!({}));
    assert_eq!(error["legacyCode"], "SERVICE_UNAVAILABLE");
    assert_eq!(error["retryable"], false);
    // 关闭后写入与读取使用同一类别，已确认的数据继续保留。
    let response = request(
        router.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query":"CREATE ({name: \"rejected\"})", "mutation":true})),
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(json(response).await["code"], "TDB_DATABASE_CLOSED");
    #[cfg(windows)]
    for entry in std::fs::read_dir(directory.path()).unwrap() {
        use std::os::windows::fs::OpenOptionsExt;
        std::fs::OpenOptions::new()
            .read(true)
            .write(true)
            .share_mode(0)
            .open(entry.unwrap().path())
            .unwrap();
    }
    let mut reopened = triviumdb::Database::<f32>::open(&path.to_string_lossy(), 2).unwrap();
    let ids = reopened.all_node_ids().unwrap();
    assert_eq!(ids.len(), 1);
    assert_eq!(
        reopened.get_payload(ids[0]).unwrap().unwrap(),
        serde_json::json!({"name":"saved"})
    );
    reopened.close().unwrap();
    drop((router, shutdown));
}

async fn app(name: &str) -> (axum::Router, tempfile::TempDir) {
    app_with(name, 16, 4, Duration::from_secs(5)).await
}

async fn app_with(
    name: &str,
    write_queue_capacity: usize,
    max_concurrent_reads: usize,
    timeout: Duration,
) -> (axum::Router, tempfile::TempDir) {
    let directory = tempfile::tempdir().unwrap();
    let router = build_app(ServerConfig {
        database_path: directory.path().join(format!("{name}.tdb")),
        database: Config {
            dim: 2,
            storage_mode: StorageMode::Rom,
            max_query_rows: Some(100),
            ..Config::default()
        },
        write_queue_capacity,
        max_concurrent_reads,
        idempotency_capacity: 32,
        max_write_batch_size: 16,
        max_write_batch_delay: Duration::from_millis(1),
        prepared_cache_capacity: 8,
        request_timeout: timeout,
        max_body_bytes: 4096,
    })
    .await
    .unwrap();
    (router, directory)
}

async fn json(response: axum::response::Response) -> Value {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap()
}

async fn text(response: axum::response::Response) -> String {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    String::from_utf8(bytes.to_vec()).unwrap()
}

/// 按请求的传输格式逐行核对独立预期，同时返回同一查询的 profile。
async fn assert_query_response(
    response: axum::response::Response,
    media_type: &str,
    columns: &Value,
    expected_rows: &[Value],
) -> Value {
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .split(';')
            .next(),
        Some(media_type)
    );
    if media_type == "application/json" {
        let body = json(response).await;
        assert_eq!(&body["columns"], columns);
        assert_eq!(body["rows"].as_array().unwrap(), expected_rows);
        return body["profile"].clone();
    }
    assert_eq!(media_type, "application/x-ndjson");
    let body = text(response).await;
    let mut frames = body
        .lines()
        .map(|line| serde_json::from_str::<Value>(line).unwrap());
    let meta = frames.next().expect("缺少 meta");
    assert_eq!(meta["type"], "meta");
    assert_eq!(&meta["columns"], columns);
    for row in expected_rows {
        let frame = frames.next().expect("缺少数据行");
        assert_eq!(frame["type"], "row");
        assert_eq!(frame.get("row"), Some(row));
    }
    let summary = frames.next().expect("缺少 summary");
    assert_eq!(summary["type"], "summary");
    assert_eq!(
        summary["rowCount"].as_u64(),
        Some(expected_rows.len() as u64)
    );
    assert!(frames.next().is_none(), "summary 后有多余帧");
    summary["profile"].clone()
}

async fn request(
    app: axum::Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
    headers: &[(&str, &str)],
) -> axum::response::Response {
    let mut builder = Request::builder().method(method).uri(uri);
    if body.is_some() {
        builder = builder.header("content-type", "application/json");
    }
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    app.oneshot(
        builder
            .body(body.map_or_else(Body::empty, |body| Body::from(body.to_string())))
            .unwrap(),
    )
    .await
    .unwrap()
}

async fn raw_request(
    app: axum::Router,
    method: &str,
    uri: &str,
    body: Vec<u8>,
    headers: &[(&str, &str)],
) -> axum::response::Response {
    let mut builder = Request::builder().method(method).uri(uri);
    for (name, value) in headers {
        builder = builder.header(*name, *value);
    }
    app.oneshot(builder.body(Body::from(body)).unwrap())
        .await
        .unwrap()
}

#[tokio::test]
async fn 未消费响应计入取消且deadline计入超时指标() {
    let (app, _directory) = app_with("cancel-metric", 16, 4, Duration::from_nanos(1)).await;
    let cancelled = request(app.clone(), "GET", "/health/live", None, &[]).await;
    drop(cancelled);

    let timeout = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query": "FIND {} RETURN *"})),
        &[],
    )
    .await;
    assert_eq!(timeout.status(), StatusCode::GATEWAY_TIMEOUT);
    let _ = text(timeout).await;

    let metrics = text(request(app, "GET", "/metrics", None, &[]).await).await;
    assert!(metrics.contains("triviumdb_request_cancelled_total 1"));
    assert!(metrics.contains("triviumdb_request_timeout_total 1"));
}

#[tokio::test]
async fn request_id自动生成传播且冲突指标只统计occ冲突() {
    let (app, _directory) = app("observability").await;
    let live = request(app.clone(), "GET", "/health/live", None, &[]).await;
    let generated = live
        .headers()
        .get("x-request-id")
        .and_then(|value| value.to_str().ok())
        .unwrap();
    assert_eq!(generated.len(), 32);
    let _ = text(live).await;

    let propagated = request(
        app.clone(),
        "GET",
        "/health/live",
        None,
        &[("x-request-id", "client-request-42")],
    )
    .await;
    assert_eq!(propagated.headers()["x-request-id"], "client-request-42");
    let _ = text(propagated).await;

    let mutation = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query": "CREATE ({name: \"Alice\"})",
            "mutation": true
        })),
        &[],
    )
    .await;
    let generation = mutation.headers()[header::ETAG]
        .to_str()
        .unwrap()
        .to_owned();
    let _ = text(mutation).await;
    let stale = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query": "CREATE ({name: \"Bob\"})",
            "mutation": true
        })),
        &[("if-match", &generation)],
    )
    .await;
    assert_eq!(stale.status(), StatusCode::OK);
    let _ = text(stale).await;
    let conflict = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query": "CREATE ({name: \"Carol\"})",
            "mutation": true
        })),
        &[("if-match", &generation)],
    )
    .await;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    let _ = text(conflict).await;

    let metrics = text(request(app, "GET", "/metrics", None, &[]).await).await;
    assert!(metrics.contains("triviumdb_request_cancelled_total 0"));
    assert!(metrics.contains("triviumdb_request_timeout_total 0"));
    assert!(metrics.contains("triviumdb_occ_conflict_total 1"));
}

#[tokio::test]
async fn indexed_equality_与_ngram_lookup_http_契约() {
    let (app, _directory) = app("lookup_contract").await;
    let seed = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({"operations": [
            {"op": "insert", "id": 1, "vector": [1.0, 0.0], "payload": {"tenant": "a", "text": "向量数据库检索"}},
            {"op": "insert", "id": 2, "vector": [0.0, 1.0], "payload": {"tenant": "b", "text": "天气预报服务"}}
        ]})),
        &[],
    )
    .await;
    assert_eq!(seed.status(), StatusCode::OK);
    for body in [
        serde_json::json!({"kind": "hash", "fields": ["tenant"]}),
        serde_json::json!({"kind": "ngram", "fields": ["text"]}),
    ] {
        assert_eq!(
            request(app.clone(), "POST", "/v1/indexes", Some(body), &[])
                .await
                .status(),
            StatusCode::OK
        );
    }
    let equality = json(
        request(
            app.clone(),
            "POST",
            "/v1/lookup/equality",
            Some(serde_json::json!({"equalities": {"tenant": "a"}})),
            &[],
        )
        .await,
    )
    .await;
    assert_eq!(equality["ids"], serde_json::json!(["1"]));
    let substring = json(
        request(
            app,
            "POST",
            "/v1/lookup/substring",
            Some(serde_json::json!({"field": "text", "needle": "向量数据库"})),
            &[],
        )
        .await,
    )
    .await;
    assert_eq!(substring["ids"], serde_json::json!(["1"]));
}

#[tokio::test]
async fn unique_cas_与批量删除_http_契约() {
    let (app, _directory) = app("unique_cas_delete").await;
    let first = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({"operations": [
            {"op": "insert", "id": 1, "vector": [1.0, 0.0], "payload": {"email": "a", "version": 1}},
            {"op": "insert", "id": 2, "vector": [0.0, 1.0], "payload": {"email": "b", "version": 1}}
        ]})),
        &[],
    )
    .await;
    assert_eq!(first.status(), StatusCode::OK);

    let index = request(
        app.clone(),
        "POST",
        "/v1/indexes",
        Some(serde_json::json!({"kind": "unique", "fields": ["email"]})),
        &[],
    )
    .await;
    assert_eq!(index.status(), StatusCode::OK);

    let cas = request(
        app.clone(),
        "POST",
        "/v1/nodes/1/compare-and-set",
        Some(serde_json::json!({"field": "version", "expected": 1, "replacement": 2})),
        &[],
    )
    .await;
    assert_eq!(cas.status(), StatusCode::OK);
    let stale = request(
        app.clone(),
        "POST",
        "/v1/nodes/1/compare-and-set",
        Some(serde_json::json!({"field": "version", "expected": 1, "replacement": 3})),
        &[],
    )
    .await;
    assert_eq!(stale.status(), StatusCode::CONFLICT);
    let stale_error = json(stale).await;
    assert_eq!(stale_error["code"], "TDB_CONDITIONAL_UPDATE_NOT_MATCHED");
    assert_eq!(stale_error["details"], serde_json::json!({"id":1}));
    assert_eq!(stale_error["legacyCode"], "CONDITIONAL_UPDATE_NOT_MATCHED");

    let deleted = request(
        app,
        "POST",
        "/v1/nodes/delete-many",
        Some(serde_json::json!({"ids": [2, 1, 2]})),
        &[],
    )
    .await;
    assert_eq!(deleted.status(), StatusCode::OK);
    assert_eq!(json(deleted).await["affected"], 2);
}

#[tokio::test]
async fn 健康检查与未知路由使用标准状态码和双语消息() {
    let (app, _directory) = app("health").await;
    let live = request(app.clone(), "GET", "/health/live", None, &[]).await;
    assert_eq!(live.status(), StatusCode::OK);
    assert!(json(live).await["message"].as_str().unwrap().contains('('));

    let details = request(app.clone(), "GET", "/health/details", None, &[]).await;
    assert_eq!(details.status(), StatusCode::OK);
    let details = json(details).await;
    assert_eq!(details["status"], "ready");
    assert_eq!(details["reason"], "ready");
    assert_eq!(details["writerAlive"], true);
    assert!(details["quiverWarmup"].as_str().is_some());

    let ready = request(app.clone(), "GET", "/health/ready", None, &[]).await;
    assert_eq!(ready.status(), StatusCode::OK);

    let missing = request(app, "GET", "/missing", None, &[]).await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    let body = json(missing).await;
    assert_eq!(body["code"], "TDB_HTTP_ROUTE_NOT_FOUND");
    assert!(body["title"].as_str().unwrap().contains("Route not found"));
}

#[tokio::test]
async fn tql查询写入解析错误和预算错误映射稳定http契约() {
    let (app, _directory) = app("tql").await;
    let mutation = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query": "CREATE ({name: \"Alice\"})",
            "mutation": true
        })),
        &[],
    )
    .await;
    assert_eq!(mutation.status(), StatusCode::OK);
    assert_eq!(json(mutation).await["affected"], 1);

    let query = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query": "FIND {name: \"Alice\"} RETURN *"})),
        &[],
    )
    .await;
    assert_eq!(query.status(), StatusCode::OK);
    let query_body = json(query).await;
    assert_eq!(query_body["rowCount"], 1);
    assert_eq!(query_body["rows"][0]["_"]["id"], "1");

    let invalid = request(
        app,
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query": "BROKEN QUERY"})),
        &[],
    )
    .await;
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    let error = json(invalid).await;
    assert_eq!(error["code"], "TDB_QUERY_PARSE");
    assert_eq!(error["legacyCode"], "QUERY_PARSE_ERROR");
    assert_eq!(error["schema_version"], 1);
    assert!(error["details"]["reason"].is_string());
}

#[tokio::test]
async fn 关闭幂等缓存时带键写入在分配节点前被拒绝() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("receipts.tdb");
    let (app, shutdown) = triviumdb_server::build_app_with_shutdown(ServerConfig {
        database_path: path.clone(),
        database: Config {
            dim: 1,
            ..Default::default()
        },
        idempotency_capacity: 0,
        ..Default::default()
    })
    .await
    .unwrap();
    let body =
        serde_json::json!({"operations":[{"op":"insert","vector":[1],"payload":{"ok":true}}]});
    for _ in 0..2 {
        let response = request(
            app.clone(),
            "POST",
            "/v1/transactions",
            Some(body.clone()),
            &[("idempotency-key", "once")],
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let error = json(response).await;
        assert_eq!(error["code"], "TDB_INVALID_INPUT");
        assert_eq!(error["target"]["field"], "Idempotency-Key");
        assert_eq!(error["write"]["outcome"], "not_committed");
    }
    let response = request(app, "POST", "/v1/transactions", Some(body), &[]).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json(response).await["createdIds"], serde_json::json!(["1"]));
    shutdown.shutdown().await.unwrap();
    let db = triviumdb::Database::<f32>::open_read_only(path.to_str().unwrap(), 1).unwrap();
    assert_eq!(db.all_node_ids().unwrap(), [1]);
    assert_eq!(
        db.get(1).unwrap().unwrap().payload,
        serde_json::json!({"ok":true})
    );
}

#[tokio::test]
async fn 幂等键重放不重复写且同键不同请求返回409() {
    let (app, _directory) = app("idempotency").await;
    let body = serde_json::json!({
        "query": "CREATE ({name: \"once\"})",
        "mutation": true
    });
    let first = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(body.clone()),
        &[("idempotency-key", "once-1")],
    )
    .await;
    assert_eq!(first.status(), StatusCode::OK);
    assert_eq!(json(first).await["replayed"], false);

    let replay = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(body),
        &[("idempotency-key", "once-1")],
    )
    .await;
    assert_eq!(replay.status(), StatusCode::OK);
    assert_eq!(json(replay).await["replayed"], true);

    let conflict = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query": "CREATE ({name: \"other\"})",
            "mutation": true
        })),
        &[("idempotency-key", "once-1")],
    )
    .await;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    assert_eq!(json(conflict).await["code"], "TDB_IDEMPOTENCY_CONFLICT");

    let count = request(
        app,
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query": "MATCH (n) RETURN count(*) AS total"})),
        &[],
    )
    .await;
    assert_eq!(json(count).await["rows"][0]["total"]["value"], 1);
}

#[tokio::test]
async fn 全局generation通过etag和if_match实施409冲突() {
    let (app, _directory) = app("global_occ").await;
    let first = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query": "CREATE ({n: 1})", "mutation": true})),
        &[],
    )
    .await;
    let first_etag = first.headers()[header::ETAG].to_str().unwrap().to_owned();
    assert_eq!(first.status(), StatusCode::OK);

    let second = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query": "CREATE ({n: 2})", "mutation": true})),
        &[("if-match", &first_etag)],
    )
    .await;
    assert_eq!(second.status(), StatusCode::OK);

    let stale = request(
        app,
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query": "CREATE ({n: 3})", "mutation": true})),
        &[("if-match", &first_etag)],
    )
    .await;
    assert_eq!(stale.status(), StatusCode::CONFLICT);
    let body = json(stale).await;
    assert_eq!(body["code"], "TDB_HTTP_PRECONDITION_FAILED");
    assert_eq!(body["retryable"], true);
}

#[tokio::test]
async fn 节点级occ允许无关节点更新并拒绝过期版本() {
    let (app, _directory) = app("node_occ").await;
    let create = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "operations": [
                {"op": "insert", "id": 1, "vector": [1.0, 0.0], "payload": {"v": 1}},
                {"op": "insert", "id": 2, "vector": [0.0, 1.0], "payload": {"v": 1}}
            ]
        })),
        &[],
    )
    .await;
    assert_eq!(create.status(), StatusCode::OK);

    let node1 = request(app.clone(), "GET", "/v1/nodes/1", None, &[]).await;
    let node1_etag = node1.headers()[header::ETAG].to_str().unwrap().to_owned();
    let node2 = request(app.clone(), "GET", "/v1/nodes/2", None, &[]).await;
    let node2_etag = node2.headers()[header::ETAG].to_str().unwrap().to_owned();

    let update1 = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "expectedNodes": {"1": node1_etag},
            "operations": [{"op": "updatePayload", "id": 1, "payload": {"v": 2}}]
        })),
        &[],
    )
    .await;
    assert_eq!(update1.status(), StatusCode::OK);

    let new_node2 = request(app.clone(), "GET", "/v1/nodes/2", None, &[]).await;
    assert_ne!(
        new_node2.headers()[header::ETAG].to_str().unwrap(),
        node2_etag
    );
    let unrelated = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "expectedNodes": {"2": node2_etag},
            "operations": [{"op": "updatePayload", "id": 2, "payload": {"v": 2}}]
        })),
        &[],
    )
    .await;
    assert_eq!(unrelated.status(), StatusCode::OK);

    let stale = request(
        app,
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "expectedNodes": {"1": node1_etag},
            "operations": [{"op": "updatePayload", "id": 1, "payload": {"v": 3}}]
        })),
        &[],
    )
    .await;
    assert_eq!(stale.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn 边级occ和多操作事务保持原子且冲突不部分写() {
    let (app, _directory) = app("edge_occ").await;
    let seed = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "operations": [
                {"op": "insert", "id": 1, "vector": [1.0, 0.0], "payload": {}},
                {"op": "insert", "id": 2, "vector": [0.0, 1.0], "payload": {}},
                {"op": "link", "source": 1, "target": 2, "label": "knows", "weight": 1.0}
            ]
        })),
        &[],
    )
    .await;
    assert_eq!(seed.status(), StatusCode::OK);
    let node = request(app.clone(), "GET", "/v1/nodes/1", None, &[]).await;
    let node_body = json(node).await;
    let edge_etag = node_body["edgeVersions"][0]["etag"]
        .as_str()
        .unwrap()
        .to_owned();
    let edge_success = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "expectedEdges": [{"source": 1, "target": 2, "label": "knows", "etag": edge_etag}],
            "operations": [{"op": "link", "source": 1, "target": 2, "label": "knows", "weight": 2.0}]
        })),
        &[],
    )
    .await;
    assert_eq!(edge_success.status(), StatusCode::OK);
    let edge_stale = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "expectedEdges": [{"source": 1, "target": 2, "label": "knows", "etag": edge_etag}],
            "operations": [{"op": "unlink", "source": 1, "target": 2, "label": "knows"}]
        })),
        &[],
    )
    .await;
    assert_eq!(edge_stale.status(), StatusCode::CONFLICT);
    let generation = edge_success.headers()[header::ETAG]
        .to_str()
        .unwrap()
        .to_owned();

    let stale = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "expectedGeneration": "\"stale-g0\"",
            "operations": [
                {"op": "updatePayload", "id": 1, "payload": {"bad": true}},
                {"op": "delete", "id": 2}
            ]
        })),
        &[],
    )
    .await;
    assert_eq!(stale.status(), StatusCode::CONFLICT);
    assert_eq!(
        request(app.clone(), "GET", "/v1/nodes/2", None, &[])
            .await
            .status(),
        StatusCode::OK
    );

    let success = request(
        app,
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "expectedGeneration": generation,
            "operations": [{"op": "unlink", "source": 1, "target": 2, "label": "knows"}]
        })),
        &[],
    )
    .await;
    assert_eq!(success.status(), StatusCode::OK);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn 并发读与串行写在压力下保持完整结果和单调generation() {
    let (app, _directory) = app_with("concurrency", 64, 4, Duration::from_secs(10)).await;
    let mut writes = Vec::new();
    for index in 0..20u64 {
        let app = app.clone();
        writes.push(tokio::spawn(async move {
            request(
                app,
                "POST",
                "/v1/transactions",
                Some(serde_json::json!({
                    "operations": [{
                        "op": "insert",
                        "id": index + 1,
                        "vector": [1.0, 0.0],
                        "payload": {"index": index}
                    }]
                })),
                &[],
            )
            .await
        }));
    }
    let mut reads = Vec::new();
    for _ in 0..20 {
        let app = app.clone();
        reads.push(tokio::spawn(async move {
            request(
                app,
                "POST",
                "/v1/tql",
                Some(serde_json::json!({"query": "MATCH (n) RETURN count(*) AS total"})),
                &[],
            )
            .await
        }));
    }
    for write in writes {
        assert_eq!(write.await.unwrap().status(), StatusCode::OK);
    }
    for read in reads {
        assert_eq!(read.await.unwrap().status(), StatusCode::OK);
    }
    let live = request(app.clone(), "GET", "/health/live", None, &[]).await;
    assert_eq!(live.status(), StatusCode::OK);
    let details = request(app.clone(), "GET", "/health/details", None, &[]).await;
    assert_eq!(details.status(), StatusCode::OK);
    let details = json(details).await;
    assert_eq!(details["writerAlive"], true);
    assert_eq!(details["writerFailed"], false);
    assert_eq!(details["writeQueueDepth"], 0);
    assert_eq!(details["activeReads"], 0);
    assert_eq!(details["waitingReads"], 0);
    assert_eq!(details["waitingWriters"], 0);
    let metrics = text(request(app.clone(), "GET", "/metrics", None, &[]).await).await;
    assert!(metrics.contains("triviumdb_active_reads 0"));
    assert!(metrics.contains("triviumdb_waiting_reads 0"));
    assert!(metrics.contains("triviumdb_writer_alive 1"));
    let final_count = request(
        app,
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query": "MATCH (n) RETURN count(*) AS total"})),
        &[],
    )
    .await;
    assert_eq!(json(final_count).await["rows"][0]["total"]["value"], 20);
}

#[tokio::test]
async fn 删除关联节点与整组解链使所有实际边版本冲突且保留无关边版本() {
    for mode in [StorageMode::Rom, StorageMode::Mmap] {
        for operation in ["transaction", "delete-many", "unlink"] {
            let root = tempfile::tempdir().unwrap();
            let path = root.path().join("incident-edges.tdb");
            let cfg = Config {
                dim: 2,
                storage_mode: mode,
                auto_build_quiver: false,
                ..Default::default()
            };
            let mut db =
                triviumdb::Database::<f32>::open_with_config(path.to_str().unwrap(), cfg).unwrap();
            for id in 1..=3 {
                db.insert_with_id(id, &[1.0, 0.0], serde_json::json!({"state":"before"}))
                    .unwrap();
            }
            for (source, target, label) in [
                (1, 2, "rel"),
                (1, 2, "alt"),
                (2, 1, "reverse"),
                (1, 3, "keep"),
            ] {
                db.link(source, target, label, 1.0).unwrap();
            }
            db.close().unwrap();
            let (app, shutdown) = triviumdb_server::build_app_with_shutdown(ServerConfig {
                database_path: path,
                database: cfg,
                ..Default::default()
            })
            .await
            .unwrap();
            let before = request(app.clone(), "GET", "/v1/nodes/1", None, &[]).await;
            assert_eq!(before.status(), StatusCode::OK);
            let node_etag = before.headers()[header::ETAG].to_str().unwrap().to_owned();
            let before = json(before).await;
            let reverse = json(request(app.clone(), "GET", "/v1/nodes/2", None, &[]).await).await;
            let mut removed = before["edgeVersions"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|edge| edge["targetId"] == "2")
                .map(|edge| (1, edge.clone()))
                .collect::<Vec<_>>();
            if operation != "unlink" {
                removed.extend(
                    reverse["edgeVersions"]
                        .as_array()
                        .unwrap()
                        .iter()
                        .map(|edge| (2, edge.clone())),
                );
            }
            assert_eq!(removed.len(), if operation == "unlink" { 2 } else { 3 });
            let keep = before["edgeVersions"]
                .as_array()
                .unwrap()
                .iter()
                .find(|edge| edge["label"] == "keep")
                .unwrap()
                .clone();
            let rejected = request(app.clone(), "POST", "/v1/transactions", Some(serde_json::json!({
                "operations":[{"op":"delete","id":2},{"op":"updatePayload","id":999,"payload":{}}]
            })), &[]).await;
            assert_eq!(rejected.status(), StatusCode::NOT_FOUND);
            let unchanged = request(app.clone(), "GET", "/v1/nodes/1", None, &[]).await;
            assert_eq!(unchanged.headers()[header::ETAG], node_etag);
            assert_eq!(
                json(unchanged).await["edgeVersions"],
                before["edgeVersions"]
            );
            let (route, body) = match operation {
                "transaction" => (
                    "/v1/transactions",
                    serde_json::json!({"operations":[{"op":"delete","id":2}]}),
                ),
                "delete-many" => ("/v1/nodes/delete-many", serde_json::json!({"ids":[2]})),
                _ => (
                    "/v1/transactions",
                    serde_json::json!({"operations":[{"op":"unlink","source":1,"target":2}]}),
                ),
            };
            let response = request(app.clone(), "POST", route, Some(body), &[]).await;
            assert_eq!(response.status(), StatusCode::OK, "{mode:?}, {operation}");
            for (source, edge) in removed {
                let target = edge["targetId"].as_str().unwrap().parse::<u64>().unwrap();
                let response = request(app.clone(), "POST", "/v1/transactions", Some(serde_json::json!({
                    "expectedEdges":[{"source":source,"target":target,"label":edge["label"],"etag":edge["etag"]}],
                    "operations":[{"op":"updatePayload","id":1,"payload":{"state":"stale"}}]
                })), &[]).await;
                assert_eq!(
                    response.status(),
                    StatusCode::CONFLICT,
                    "{mode:?}, {operation}, {edge}"
                );
                let error = json(response).await;
                assert_eq!(error["code"], "TDB_HTTP_PRECONDITION_FAILED");
                assert_eq!(error["legacyCode"], "WRITE_CONFLICT");
            }
            let stale_node = request(
                app.clone(),
                "POST",
                "/v1/transactions",
                Some(serde_json::json!({
                    "expectedNodes":{"1":node_etag},
                    "operations":[{"op":"updatePayload","id":1,"payload":{"state":"stale"}}]
                })),
                &[],
            )
            .await;
            assert_eq!(stale_node.status(), StatusCode::CONFLICT);
            let current = json(request(app.clone(), "GET", "/v1/nodes/1", None, &[]).await).await;
            assert_eq!(
                current["node"]["payload"],
                serde_json::json!({"state":"before"})
            );
            assert_eq!(current["edgeVersions"], serde_json::json!([keep.clone()]));
            let fresh = request(
                app,
                "POST",
                "/v1/transactions",
                Some(serde_json::json!({
                    "expectedEdges":[{"source":1,"target":3,"label":"keep","etag":keep["etag"]}],
                    "operations":[{"op":"updatePayload","id":1,"payload":{"state":"fresh"}}]
                })),
                &[],
            )
            .await;
            assert_eq!(fresh.status(), StatusCode::OK);
            shutdown.shutdown().await.unwrap();
        }
    }
}

#[tokio::test]
async fn 数值查询经http返回有限主题权重与完整调和中心性() {
    for mode in [StorageMode::Rom, StorageMode::Mmap] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("numeric-scores.tdb");
        let cfg = Config {
            dim: 2,
            storage_mode: mode,
            auto_build_quiver: false,
            ..Default::default()
        };
        let mut db =
            triviumdb::Database::<f32>::open_with_config(path.to_str().unwrap(), cfg).unwrap();
        for (id, vector) in [(1, [1e30, 0.0]), (2, [0.0, 1e30]), (3, [1e30, 1e30])] {
            db.insert_with_id(id, &vector, serde_json::json!({}))
                .unwrap();
        }
        let weight = 1e-40f32;
        db.link(1, 2, "rel", weight).unwrap();
        db.close().unwrap();
        let (app, shutdown) = triviumdb_server::build_app_with_shutdown(ServerConfig {
            database_path: path,
            database: cfg,
            ..Default::default()
        })
        .await
        .unwrap();
        for (name, stage, expression) in [
            ("NMF", "TOPICS seed K 2 ITERATIONS 8", "topic_score(ranked)"),
            (
                "调和中心性",
                "HARMONIC_CENTRALITY seed LABEL rel",
                "harmonic_centrality(ranked)",
            ),
        ] {
            let query = format!(
                "SEARCH VECTOR [1, 0] TOP 3 AS seed WITH seed {stage} AS ranked WITH ranked RETURN ranked.id AS id, {expression} AS score ORDER BY id"
            );
            let response = request(
                app.clone(),
                "POST",
                "/v1/tql",
                Some(serde_json::json!({"query":query})),
                &[],
            )
            .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = json(response).await;
            let rows = body["rows"].as_array().unwrap();
            assert_eq!(rows.len(), 3);
            for (index, row) in rows.iter().enumerate() {
                assert_eq!(row["id"]["value"], index + 1);
                let score = row["score"]["value"].as_f64().unwrap();
                assert!(score.is_finite(), "{mode:?}, {name}, {row}");
                if name == "NMF" {
                    assert!(score > 0.0);
                } else {
                    let expected = if index == 0 {
                        1.0 / f64::from(weight)
                    } else {
                        0.0
                    };
                    assert!((score - expected).abs() <= expected * 1e-14);
                }
            }
        }
        shutdown.shutdown().await.unwrap();
    }
}

#[tokio::test]
async fn tql写入保守失效此前签发的节点和边etag() {
    let (app, _directory) = app("tql_fine_grained_occ").await;
    let seed = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "operations": [
                {"op": "insert", "id": 1, "vector": [1.0, 0.0], "payload": {"v": 1}},
                {"op": "insert", "id": 2, "vector": [0.0, 1.0], "payload": {}},
                {"op": "link", "source": 1, "target": 2, "label": "knows", "weight": 1.0}
            ]
        })),
        &[],
    )
    .await;
    assert_eq!(seed.status(), StatusCode::OK);
    let node = request(app.clone(), "GET", "/v1/nodes/1", None, &[]).await;
    let node_etag = node.headers()[header::ETAG].to_str().unwrap().to_owned();
    let node_body = json(node).await;
    let edge_etag = node_body["edgeVersions"][0]["etag"]
        .as_str()
        .unwrap()
        .to_owned();

    let mutation = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query": "MATCH (a) WHERE a.v == 1 SET a.v == 2",
            "mutation": true
        })),
        &[],
    )
    .await;
    assert_eq!(mutation.status(), StatusCode::OK);

    let stale_node = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "expectedNodes": {"1": node_etag},
            "operations": [{"op": "updatePayload", "id": 1, "payload": {"v": 3}}]
        })),
        &[],
    )
    .await;
    assert_eq!(stale_node.status(), StatusCode::CONFLICT);

    let stale_edge = request(
        app,
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "expectedEdges": [{"source": 1, "target": 2, "label": "knows", "etag": edge_etag}],
            "operations": [{"op": "unlink", "source": 1, "target": 2, "label": "knows"}]
        })),
        &[],
    )
    .await;
    assert_eq!(stale_edge.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn 条件与幂等header边界被严格验证() {
    let (app, _directory) = app("header_validation").await;
    for invalid in ["stale-g0", "W/\"weak\"", "\"multiple\", \"values\""] {
        let response = request(
            app.clone(),
            "POST",
            "/v1/tql",
            Some(serde_json::json!({"query": "CREATE ({n: 1})", "mutation": true})),
            &[("if-match", invalid)],
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        assert_eq!(json(response).await["code"], "TDB_INVALID_INPUT");
    }

    for invalid in ["", "含中文"] {
        let response = request(
            app.clone(),
            "POST",
            "/v1/tql",
            Some(serde_json::json!({"query": "CREATE ({n: 1})", "mutation": true})),
            &[("idempotency-key", invalid)],
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    let too_long = "x".repeat(129);
    let response = request(
        app,
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query": "CREATE ({n: 1})", "mutation": true})),
        &[("idempotency-key", &too_long)],
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn 事务失败保持原子且幂等重放不重复提交() {
    let (app, _directory) = app("transaction_atomicity").await;
    let invalid = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "operations": [
                {"op": "insert", "id": 1, "vector": [1.0, 0.0], "payload": {}},
                {"op": "insert", "id": 2, "vector": [1.0], "payload": {}}
            ]
        })),
        &[],
    )
    .await;
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    assert_eq!(
        request(app.clone(), "GET", "/v1/nodes/1", None, &[])
            .await
            .status(),
        StatusCode::NOT_FOUND
    );

    let body = serde_json::json!({
        "operations": [{"op": "insert", "id": 1, "vector": [1.0, 0.0], "payload": {}}]
    });
    let first = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(body.clone()),
        &[("idempotency-key", "transaction-1")],
    )
    .await;
    assert_eq!(first.status(), StatusCode::OK);
    let first_generation = first.headers()[header::ETAG].to_str().unwrap().to_owned();
    assert_eq!(json(first).await["replayed"], false);
    let replay = request(
        app,
        "POST",
        "/v1/transactions",
        Some(body),
        &[("idempotency-key", "transaction-1")],
    )
    .await;
    assert_eq!(replay.status(), StatusCode::OK);
    assert_eq!(replay.headers()[header::ETAG], first_generation);
    assert_eq!(json(replay).await["replayed"], true);
}

#[tokio::test]
async fn 事务header与body全局前置条件冲突时拒绝请求() {
    let (app, _directory) = app("transaction_precondition_sources").await;
    let response = request(
        app,
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "expectedGeneration": "\"body-g1\"",
            "operations": [{"op": "insert", "id": 1, "vector": [1.0, 0.0], "payload": {}}]
        })),
        &[("if-match", "\"header-g1\"")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(json(response).await["code"], "TDB_INVALID_INPUT");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn 动态batching合并并发写且metrics暴露queue与fsync() {
    let (app, _directory) = app_with("group_commit", 64, 4, Duration::from_secs(10)).await;
    let mut writes = Vec::new();
    for id in 1..=16u64 {
        let app = app.clone();
        writes.push(tokio::spawn(async move {
            request(
                app,
                "POST",
                "/v1/transactions",
                Some(serde_json::json!({
                    "operations": [{
                        "op": "insert",
                        "id": id,
                        "vector": [1.0, 0.0],
                        "payload": {"id": id}
                    }]
                })),
                &[],
            )
            .await
        }));
    }
    for write in writes {
        assert_eq!(write.await.unwrap().status(), StatusCode::OK);
    }

    let metrics = request(app, "GET", "/metrics", None, &[]).await;
    assert_eq!(metrics.status(), StatusCode::OK);
    assert!(
        metrics.headers()[header::CONTENT_TYPE]
            .to_str()
            .unwrap()
            .starts_with("text/plain")
    );
    let body = text(metrics).await;
    assert!(body.contains("triviumdb_write_queue_capacity 64"));
    assert!(body.contains("triviumdb_write_queued_total 16"));
    let max_batch = body
        .lines()
        .find_map(|line| line.strip_prefix("triviumdb_write_batch_max "))
        .unwrap()
        .parse::<usize>()
        .unwrap();
    assert!(max_batch > 1, "并发写必须触发动态合批，实际指标: {body}");
}

#[tokio::test]
async fn prepared_cache参数绑定profile和淘汰契约完整() {
    let (app, _directory) = app("prepared").await;
    for id in 1..=3u64 {
        let response = request(
            app.clone(),
            "POST",
            "/v1/transactions",
            Some(serde_json::json!({
                "operations": [{"op": "insert", "id": id, "vector": [1.0, 0.0], "payload": {"rank": id}}]
            })),
            &[],
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
    }
    let prepared = request(
        app.clone(),
        "POST",
        "/v1/prepared",
        Some(serde_json::json!({
            "query": "MATCH (n) WHERE n.rank >= $min RETURN n"
        })),
        &[],
    )
    .await;
    assert_eq!(prepared.status(), StatusCode::OK);
    let prepared = json(prepared).await;
    assert_eq!(prepared["parameters"], serde_json::json!(["min"]));
    let id = prepared["preparedId"].as_str().unwrap();
    let executed = request(
        app.clone(),
        "POST",
        &format!("/v1/prepared/{id}/execute"),
        Some(serde_json::json!({"parameters": {"min": 2}, "profile": true})),
        &[],
    )
    .await;
    assert_eq!(executed.status(), StatusCode::OK);
    let body = json(executed).await;
    assert_eq!(body["rowCount"], 2);
    assert_eq!(body["profile"]["preparedCacheHit"], true);

    let missing = request(
        app,
        "POST",
        "/v1/prepared/missing/execute",
        Some(serde_json::json!({"parameters": {}})),
        &[],
    )
    .await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    assert_eq!(json(missing).await["code"], "TDB_PREPARED_NOT_FOUND");
}

#[tokio::test]
async fn ndjson分块协议包含meta_rows_summary与profile() {
    let (app, _directory) = app("ndjson").await;
    for (accept, status) in [
        (
            "application/x-ndjson;q=0, application/*;q=0.8",
            StatusCode::OK,
        ),
        (
            "application/json;q=0, application/x-ndjson;q=0",
            StatusCode::NOT_ACCEPTABLE,
        ),
    ] {
        let response = request(
            app.clone(),
            "POST",
            "/v1/tql",
            Some(serde_json::json!({"query": r#"FIND {kind: "stream"} RETURN _.id AS id"#})),
            &[("accept", accept)],
        )
        .await;
        assert_eq!(response.status(), status);
        if status == StatusCode::OK {
            assert_eq!(response.headers()[header::VARY], "accept");
            assert!(
                response.headers()[header::CONTENT_TYPE]
                    .to_str()
                    .unwrap()
                    .starts_with("application/json")
            );
            assert_eq!(json(response).await["rows"], serde_json::json!([]));
        } else {
            assert_eq!(json(response).await["code"], "TDB_HTTP_NOT_ACCEPTABLE");
        }
    }
    let inserted = raw_request(
        app.clone(),
        "POST",
        "/v1/import/nodes",
        br#"{"id":1,"vector":[1,0],"payload":{"kind":"stream"}}"#.to_vec(),
        &[("content-type", "application/x-ndjson")],
    )
    .await;
    assert_eq!(inserted.status(), StatusCode::OK);
    let response = request(
        app,
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query": "FIND {kind: \"stream\"} RETURN *", "profile": true})),
        &[(
            "accept",
            "application/json;q=0.4, application/x-ndjson;q=1.0",
        )],
    )
    .await;
    let profile = assert_query_response(response, "application/x-ndjson",
        &serde_json::json!([{"name":"_","kind":"node"}]),
        &[serde_json::json!({"_":{"type":"node","id":"1","vector":[1.0,0.0],"payload":{"kind":"stream"},"edges":[]}})]).await;
    assert_eq!(profile["preparedCacheHit"], false);
}

#[tokio::test]
async fn 导入按媒体类型对象形态和单份事实深度准入() {
    let (app, _dir) = app("ndjson-wire-boundaries").await;
    let media = [("content-type", "application/x-ndjson; charset=UTF-8")];
    let path = "/v1/import/nodes";
    let row = |id, depth| {
        format!(
            "{{\"id\":{id},\"vector\":[1,0],\"payload\":{}42{}}}",
            "[".repeat(depth),
            "]".repeat(depth)
        )
    };
    for headers in [&[][..], &[("content-type", "text/plain")][..]] {
        let response =
            raw_request(app.clone(), "POST", path, row(1, 1).into_bytes(), headers).await;
        assert_eq!(response.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
    }
    for (endpoint, data) in [
        (path, format!("{}\n[2,[1,0],null]", row(1, 1))),
        ("/v1/import/edges", String::from("[1,2,\"rel\",1]")),
        (path, format!("{}\n{}", row(1, 1), row(2, 128))),
    ] {
        let response = raw_request(app.clone(), "POST", endpoint, data.into_bytes(), &media).await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    }
    assert_eq!(
        request(app.clone(), "GET", "/v1/nodes/1", None, &[])
            .await
            .status(),
        StatusCode::NOT_FOUND
    );
    for (id, depth, status) in [(9, 127, StatusCode::OK), (10, 128, StatusCode::BAD_REQUEST)] {
        let operation = row(id, depth).replacen('{', r#"{"op":"insert","#, 1);
        let body = format!(r#"{{"operations":[{operation}]}}"#);
        let res = raw_request(
            app.clone(),
            "POST",
            "/v1/transactions",
            body.into_bytes(),
            &[("content-type", "application/json")],
        )
        .await;
        assert_eq!(res.status(), status);
    }
    let response = raw_request(app.clone(), "POST", path, row(1, 127).into_bytes(), &media).await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = request(app, "GET", "/v1/nodes/1", None, &[]).await;
    assert_eq!(response.status(), StatusCode::OK);
    #[derive(serde::Deserialize)]
    struct NodeBody<'a> {
        #[serde(borrow)]
        payload: &'a serde_json::value::RawValue,
    }
    #[derive(serde::Deserialize)]
    struct Envelope<'a> {
        #[serde(borrow)]
        node: NodeBody<'a>,
    }
    let body = text(response).await;
    let response: Envelope = serde_json::from_str(&body).unwrap();
    assert_eq!(
        response.node.payload.get(),
        format!("{}42{}", "[".repeat(127), "]".repeat(127))
    );
}

#[tokio::test]
async fn 节点导入遇到文档归档字段时整批拒绝() {
    let (app, _directory) = app("import_document_reference").await;
    let response = raw_request(
        app.clone(),
        "POST",
        "/v1/import/nodes",
        br#"{"id":1,"vector":[1,0],"payload":{"v":1}}
{"id":2,"vector":[0,1],"payload":{"_tdb_document":{"archive":7}}}
"#
        .to_vec(),
        &[("content-type", "application/x-ndjson")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(json(response).await["code"], "TDB_INVALID_INPUT");
    for id in [1, 2] {
        let node = request(app.clone(), "GET", &format!("/v1/nodes/{id}"), None, &[]).await;
        assert_eq!(node.status(), StatusCode::NOT_FOUND);
    }
}

#[tokio::test]
async fn 两种导入均重放已确认回执并在写入前检查版本() {
    let (app, _dir) = app("import-receipt").await;
    let nodes = br#"{"vector":[1,0],"payload":{}}
{"vector":[0,1],"payload":{}}"#;
    let edge = br#"{"source":1,"target":2,"label":"rel","weight":1}"#;
    let mut stale = String::new();
    for (path, body, key) in [
        ("/v1/import/nodes", nodes.as_slice(), "nodes"),
        ("/v1/import/edges", edge.as_slice(), "edges"),
    ] {
        let first = raw_request(
            app.clone(),
            "POST",
            path,
            body.to_vec(),
            &[
                ("idempotency-key", key),
                ("content-type", "application/x-ndjson"),
            ],
        )
        .await;
        assert_eq!(first.status(), StatusCode::OK);
        let etag = first.headers()[header::ETAG].to_str().unwrap().to_owned();
        let receipt = json(first).await;
        assert_eq!(receipt["generation"], etag);
        assert_eq!(receipt["replayed"], false);
        let retry = json(
            raw_request(
                app.clone(),
                "POST",
                path,
                body.to_vec(),
                &[
                    ("idempotency-key", key),
                    ("content-type", "application/x-ndjson"),
                ],
            )
            .await,
        )
        .await;
        assert_eq!(retry["createdIds"], receipt["createdIds"]);
        assert_eq!(retry["generation"], etag);
        assert_eq!(retry["replayed"], true);
        if path.ends_with("nodes") {
            assert_eq!(receipt["createdIds"], serde_json::json!(["1", "2"]));
            stale = etag;
        }
    }
    for (path, body) in [
        ("/v1/import/nodes", nodes.as_slice()),
        ("/v1/import/edges", edge.as_slice()),
    ] {
        let rejected = raw_request(
            app.clone(),
            "POST",
            path,
            body.to_vec(),
            &[
                ("if-match", &stale),
                ("content-type", "application/x-ndjson"),
            ],
        )
        .await;
        assert_eq!(rejected.status(), StatusCode::CONFLICT);
        assert_eq!(json(rejected).await["code"], "TDB_HTTP_PRECONDITION_FAILED");
    }
    assert_eq!(
        request(app, "GET", "/v1/nodes/3", None, &[]).await.status(),
        StatusCode::NOT_FOUND
    );
}

#[tokio::test]
async fn 投影列类型与行顺序和传输编码无关() {
    let (app, _dir) = app("mixed-columns").await;
    let rows = br#"{"id":1,"vector":[1,0],"payload":{"k":1,"v":42}}
{"id":2,"vector":[0,1],"payload":{"k":1,"v":"word"}}"#;
    assert_eq!(
        raw_request(
            app.clone(),
            "POST",
            "/v1/import/nodes",
            rows.to_vec(),
            &[("content-type", "application/x-ndjson")]
        )
        .await
        .status(),
        StatusCode::OK
    );
    let number = serde_json::json!({"v":{"type":"int","value":42}});
    let word = serde_json::json!({"v":{"type":"string","value":"word"}});
    for (direction, expected) in [
        ("ASC", [number.clone(), word.clone()]),
        ("DESC", [word, number]),
    ] {
        let input = serde_json::json!({"query": format!("FIND {{k:1}} RETURN _.v AS v ORDER BY _.id {direction}")});
        let prepared = request(
            app.clone(),
            "POST",
            "/v1/prepared",
            Some(input.clone()),
            &[],
        )
        .await;
        assert_eq!(prepared.status(), StatusCode::OK);
        let prepared = json(prepared).await;
        let route = format!(
            "/v1/prepared/{}/execute",
            prepared["preparedId"].as_str().unwrap()
        );
        for (route, input) in [("/v1/tql", input), (route.as_str(), serde_json::json!({}))] {
            for accept in ["application/json", "application/x-ndjson"] {
                let response = request(
                    app.clone(),
                    "POST",
                    route,
                    Some(input.clone()),
                    &[("accept", accept)],
                )
                .await;
                assert_query_response(
                    response,
                    accept,
                    &serde_json::json!([{"name":"v","kind":"mixed"}]),
                    &expected,
                )
                .await;
            }
        }
    }
}

#[tokio::test]
async fn 索引管理quiver状态与ndjson导入形成完整http契约() {
    let (app, _directory) = app("management_import").await;
    let nodes = raw_request(
        app.clone(),
        "POST",
        "/v1/import/nodes",
        br#"{"id":1,"vector":[1.0,0.0],"payload":{"type":"event"}}
{"id":2,"vector":[0.0,1.0],"payload":{"type":"person"}}
"#
        .to_vec(),
        &[("content-type", "application/x-ndjson")],
    )
    .await;
    assert_eq!(nodes.status(), StatusCode::OK);

    let edge = raw_request(
        app.clone(),
        "POST",
        "/v1/import/edges",
        br#"{"source":1,"target":2,"label":"knows","weight":1.0}
"#
        .to_vec(),
        &[("content-type", "application/x-ndjson")],
    )
    .await;
    assert_eq!(edge.status(), StatusCode::OK);

    let created = request(
        app.clone(),
        "POST",
        "/v1/indexes",
        Some(serde_json::json!({"kind":"hash","fields":["type"]})),
        &[],
    )
    .await;
    assert_eq!(created.status(), StatusCode::OK);
    let indexes = json(request(app.clone(), "GET", "/v1/indexes", None, &[]).await).await;
    assert_eq!(indexes["indexes"].as_array().unwrap().len(), 1);

    for query in [
        r#"FIND {type:"event"} RETURN *"#,
        r#"FIND {"type":"event"} RETURN *"#,
    ] {
        let result = json(
            request(
                app.clone(),
                "POST",
                "/v1/tql",
                Some(serde_json::json!({"query":query})),
                &[],
            )
            .await,
        )
        .await;
        assert_eq!(result["rowCount"], 1);
        assert_eq!(result["indexAdvice"], serde_json::json!([]));
    }

    let quiver = json(request(app.clone(), "GET", "/v1/indexes/quiver", None, &[]).await).await;
    assert!(quiver["status"].as_str().is_some());

    let deleted = request(
        app.clone(),
        "DELETE",
        "/v1/indexes/delete",
        Some(serde_json::json!({"kind":"hash","fields":["type"]})),
        &[],
    )
    .await;
    assert_eq!(deleted.status(), StatusCode::OK);
    let malformed = raw_request(
        app,
        "POST",
        "/v1/import/nodes",
        b"not-json\n".to_vec(),
        &[("content-type", "application/x-ndjson")],
    )
    .await;
    assert_eq!(malformed.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn pelorus发布后可通过tql按双曲距离查询() {
    let (app, _directory) = app("pelorus").await;
    let imported = raw_request(
        app.clone(),
        "POST",
        "/v1/import/nodes",
        br#"{"id":1,"vector":[0.5,0.0],"payload":{}}
{"id":2,"vector":[0.25,0.0],"payload":{}}
"#
        .to_vec(),
        &[("content-type", "application/x-ndjson")],
    )
    .await;
    assert_eq!(imported.status(), StatusCode::OK);
    let published = request(
        app.clone(),
        "POST",
        "/v1/indexes/pelorus",
        Some(serde_json::json!({"curvature":1.0})),
        &[],
    )
    .await;
    assert_eq!(published.status(), StatusCode::OK);
    assert_eq!(json(published).await["status"], "published");

    let result = request(
        app,
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query":"SEARCH PELORUS {vector:[0,0],options:{top_k:1}} RETURN _.id AS id,similarity(_) AS score"
        })),
        &[],
    ).await;
    assert_eq!(result.status(), StatusCode::OK);
    let result = json(result).await;
    let rows = result["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["id"], serde_json::json!({"type":"int","value":2}));
    assert_eq!(rows[0]["score"]["type"], "float");
    let score = rows[0]["score"]["value"].as_f64().unwrap();
    assert!((score + (5.0f64 / 3.0).ln()).abs() < 1e-14);
}

#[tokio::test]
async fn 图探索端点批量返回真实节点边和路径() {
    let (app, _directory) = app("graph_exploration").await;
    let seeded = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({"operations": [
            {"op":"insert","id":1,"vector":[1.0,0.0],"payload":{"name":"a"}},
            {"op":"insert","id":2,"vector":[0.0,1.0],"payload":{"name":"b"}},
            {"op":"insert","id":3,"vector":[0.5,0.5],"payload":{"name":"c","type":"keep"}},
            {"op":"link","source":1,"target":2,"label":"knows","weight":1.0},
            {"op":"link","source":2,"target":3,"label":"knows","weight":0.5}
        ]})),
        &[],
    )
    .await;
    assert_eq!(seeded.status(), StatusCode::OK);

    let neighbors = json(
        request(
            app.clone(),
            "GET",
            "/v1/nodes/1/neighbors?depth=2&direction=both",
            None,
            &[],
        )
        .await,
    )
    .await;
    assert_eq!(neighbors["nodes"].as_array().unwrap().len(), 3);
    assert_eq!(neighbors["edges"].as_array().unwrap().len(), 2);
    assert_eq!(neighbors["truncated"], false);
    for (limit, ids, truncated) in [(1, vec!["1"], true), (2, vec!["1", "3"], false)] {
        let url = format!("/v1/nodes/1/neighbors?depth=2&direction=out&types=keep&limit={limit}");
        let filtered = json(request(app.clone(), "GET", &url, None, &[]).await).await;
        assert_eq!(
            filtered["nodes"]
                .as_array()
                .unwrap()
                .iter()
                .map(|node| node["id"].as_str().unwrap())
                .collect::<Vec<_>>(),
            ids
        );
        assert_eq!(filtered["truncated"], truncated);
        assert_eq!(filtered["edges"], serde_json::json!([]));
    }

    let edges = json(
        request(
            app.clone(),
            "GET",
            "/v1/nodes/2/edges?direction=both&limit=1",
            None,
            &[],
        )
        .await,
    )
    .await;
    assert_eq!(edges["edges"].as_array().unwrap().len(), 1);
    assert_eq!(edges["total"], 2);
    assert_eq!(edges["hasMore"], true);

    let batch = json(
        request(
            app.clone(),
            "POST",
            "/v1/nodes/batch-get",
            Some(serde_json::json!({"ids":[3,1,404]})),
            &[],
        )
        .await,
    )
    .await;
    assert_eq!(batch["nodes"].as_array().unwrap().len(), 2);
    assert_eq!(batch["missingIds"], serde_json::json!(["404"]));

    let paths = json(
        request(
            app.clone(),
            "GET",
            "/v1/nodes/1/paths/to/3?maxHops=3",
            None,
            &[],
        )
        .await,
    )
    .await;
    assert_eq!(
        paths["paths"][0]["nodes"],
        serde_json::json!(["1", "2", "3"])
    );
    assert_eq!(paths["paths"][0]["edges"][0]["label"], "knows");
    let self_path = json(
        request(
            app.clone(),
            "GET",
            "/v1/nodes/1/paths/to/1?maxHops=1",
            None,
            &[],
        )
        .await,
    )
    .await;
    assert_eq!(
        self_path["paths"],
        serde_json::json!([{"nodes":["1"],"edges":[]}])
    );
    assert_eq!(self_path["truncated"], false);

    let tql = json(
        request(
            app,
            "POST",
            "/v1/tql",
            Some(serde_json::json!({"query":"MATCH (a)-[r:knows]->(b) RETURN a, r, b LIMIT 1"})),
            &[],
        )
        .await,
    )
    .await;
    assert_eq!(tql["rows"][0]["r"]["type"], "edge");
    assert_eq!(tql["columns"][1]["kind"], "node");
    assert!(
        tql["columns"]
            .as_array()
            .unwrap()
            .iter()
            .any(|column| column["kind"] == "edge")
    );
}

#[tokio::test]
async fn tql_set_vector更新向量且维度错误原子拒绝() {
    let (app, _directory) = app("set_vector").await;
    let seed = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({"operations":[{"op":"insert","id":1,"vector":[1.0,0.0],"payload":{"name":"node"}}]})),
        &[],
    )
    .await;
    assert_eq!(seed.status(), StatusCode::OK);
    let updated = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query":"MATCH (n {id: 1}) SET VECTOR(n) == [0.0, 1.0]","mutation":true})),
        &[],
    )
    .await;
    assert_eq!(updated.status(), StatusCode::OK);
    let invalid = request(
        app,
        "POST",
        "/v1/tql",
        Some(
            serde_json::json!({"query":"MATCH (n {id: 1}) SET VECTOR(n) == [1.0]","mutation":true}),
        ),
        &[],
    )
    .await;
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn 搜索参数受服务端硬上限和有限值约束() {
    let (app, _directory) = app("search_limits").await;
    for uri in [
        "/v1/search/vector?top_k=0",
        "/v1/search/vector?top_k=10001",
        "/v1/search/vector?top_k=1&recall_k=100001",
        "/v1/search/vector?top_k=1&rerank_k=100001",
        "/v1/search/vector?top_k=1&ann_rerank_limit=0",
        "/v1/search/vector?top_k=1&ann_rerank_limit=100001",
    ] {
        let response = raw_request(
            app.clone(),
            "POST",
            uri,
            [1.0f32.to_le_bytes(), 0.0f32.to_le_bytes()].concat(),
            &[("content-type", "application/vnd.triviumdb.vector+f32")],
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{uri}");
    }
}

#[tokio::test]
async fn ndjson导入失败保持事务原子性() {
    let (app, _directory) = app("import_atomic").await;
    let response = raw_request(
        app.clone(),
        "POST",
        "/v1/import/nodes",
        br#"{"id":1,"vector":[1.0,0.0],"payload":{}}
{"id":2,"vector":[1.0],"payload":{}}
"#
        .to_vec(),
        &[("content-type", "application/x-ndjson")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let count = request(
        app,
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query":"MATCH (n) RETURN count(*) AS total"})),
        &[],
    )
    .await;
    assert_eq!(json(count).await["rows"][0]["total"]["value"], 0);
}

#[tokio::test]
async fn 节点图与检索响应按编码后字节数拒绝超限结果() {
    let directory = tempfile::tempdir().unwrap();
    let path = directory.path().join("response-limit.tdb");
    let config = Config {
        dim: 2,
        auto_build_quiver: false,
        ..Default::default()
    };
    {
        let mut db =
            triviumdb::Database::<f32>::open_with_config(path.to_str().unwrap(), config).unwrap();
        // 三个节点的 JSON 字符串转义后各占 6 MiB，任一节点均符合单条写入上限。
        let payload = serde_json::json!("\n".repeat(3 * 1024 * 1024));
        for id in 1..=3 {
            db.insert_with_id(id, &[1., 0.], payload.clone()).unwrap();
        }
        // 单节点和图分页也使用相同的编码上限，边元数据须计入实际输出。
        for (target, label) in [(2, "a"), (2, "b"), (3, "c")] {
            db.upsert_edge(1, target, label, 1., payload.clone())
                .unwrap();
        }
        db.close().unwrap();
    }
    let (app, shutdown) = triviumdb_server::build_app_with_shutdown(ServerConfig {
        database_path: path,
        database: config,
        ..Default::default()
    })
    .await
    .unwrap();
    let vector = [1.0f32.to_le_bytes(), 0.0f32.to_le_bytes()].concat();
    for response in [
        request(app.clone(), "GET", "/v1/nodes/1", None, &[]).await,
        request(app.clone(), "GET", "/v1/nodes/1/neighbors", None, &[]).await,
        request(app.clone(), "GET", "/v1/nodes/1/edges", None, &[]).await,
        raw_request(
            app.clone(),
            "POST",
            "/v1/search/vector?top_k=3&force_brute_force=true",
            vector,
            &[("content-type", "application/vnd.triviumdb.vector+f32")],
        )
        .await,
        request(
            app.clone(),
            "POST",
            "/v1/nodes/batch-get",
            Some(serde_json::json!({"ids":["1","1","1"]})),
            &[],
        )
        .await,
    ] {
        assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
        let error = json(response).await;
        assert_eq!(error["code"], "TDB_HTTP_RESPONSE_TOO_LARGE");
    }
    shutdown.shutdown().await.unwrap();
}

#[tokio::test]
async fn 二进制f32向量检索与边界校验() {
    let (app, _directory) = app("binary_vector").await;
    request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "operations": [
                {"op": "insert", "id": 1, "vector": [1.0, 0.0], "payload": {"name": "near"}},
                {"op": "insert", "id": 2, "vector": [0.0, 1.0], "payload": {}},
                {"op": "link", "source": 1, "target": 2, "label": "edge", "weight": 1.0}
            ]
        })),
        &[],
    )
    .await;
    let bytes = [1.0f32.to_le_bytes(), 0.0f32.to_le_bytes()].concat();
    let response = raw_request(
        app.clone(),
        "POST",
        "/v1/search/vector?top_k=2&min_score=0.9&force_brute_force=true",
        bytes,
        &[("content-type", "Application/Vnd.Triviumdb.Vector+F32")],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        json(response).await["hits"],
        serde_json::json!([{"id":"1", "score":1.0, "payload":{"name":"near"}}])
    );

    let invalid = raw_request(
        app.clone(),
        "POST",
        "/v1/search/vector",
        vec![1, 2, 3],
        &[("content-type", "application/vnd.triviumdb.vector+f32")],
    )
    .await;
    assert_eq!(invalid.status(), StatusCode::BAD_REQUEST);
    let unsupported = raw_request(
        app,
        "POST",
        "/v1/search/vector",
        vec![0; 8],
        &[("content-type", "application/octet-stream")],
    )
    .await;
    assert_eq!(unsupported.status(), StatusCode::UNSUPPORTED_MEDIA_TYPE);
}

#[tokio::test]
async fn explain_analyze通过http返回实际行数和执行耗时() {
    let (app, _directory) = app("explain_analyze").await;
    request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query": "CREATE ({kind: \"profiled\"})", "mutation": true})),
        &[],
    )
    .await;
    let response = request(
        app,
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query": "EXPLAIN ANALYZE FIND {kind: \"profiled\"} RETURN *"
        })),
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json(response).await;
    assert_eq!(body["rowCount"], 1);
    let plan = body["rows"][0]["plan"]["payload"].to_string();
    assert!(plan.contains("actual_rows") || plan.contains("actualRows"));
    assert!(plan.contains("elapsed_ms") || plan.contains("elapsedMs"));
}

#[tokio::test]
async fn 请求级profile和索引建议只建议未索引字段() {
    let (app, _directory) = app("profile_advice").await;
    let response = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query": "FIND {age: {$gte: 18}} RETURN *",
            "profile": true
        })),
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json(response).await;
    assert!(body["profile"]["elapsedMicros"].is_number());
    assert!(body["profile"]["queueWaitMicros"].is_number());
    assert!(body["profile"]["executionMicros"].is_number());
    assert_eq!(body["indexAdvice"][0]["kind"], "ordered");
    assert_eq!(body["indexAdvice"][0]["fields"][0], "age");
    for (kind, fields, expected) in [
        ("composite", vec!["category", "age"], true),
        ("hash", vec!["age"], true),
        ("ordered", vec!["age"], false),
    ] {
        let res = request(
            app.clone(),
            "POST",
            "/v1/indexes",
            Some(serde_json::json!({"kind":kind,"fields":fields})),
            &[],
        )
        .await;
        assert!(res.status().is_success(), "{}", res.status());
        let res = request(
            app.clone(),
            "POST",
            "/v1/tql",
            Some(serde_json::json!({"query":"FIND {age: {$gte: 18}} RETURN *"})),
            &[],
        )
        .await;
        let body = json(res).await;
        let advice = body["indexAdvice"].as_array().unwrap();
        assert_eq!(advice.len(), usize::from(expected));
        if expected {
            assert_eq!(advice[0]["kind"], "ordered");
        }
    }
    let res = request(
        app,
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query":"MATCH (n {id:1}) RETURN n.id AS id"})),
        &[],
    )
    .await;
    assert_eq!(json(res).await["indexAdvice"], serde_json::json!([]));
}

#[tokio::test]
async fn 非法json也返回统一双语错误结构() {
    let (app, _directory) = app("invalid_json").await;
    let response = app
        .oneshot(
            Request::post("/v1/tql")
                .header("content-type", "application/json")
                .body(Body::from("{"))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    assert_eq!(json(response).await["code"], "TDB_INVALID_INPUT");
}

#[tokio::test]
async fn 请求体上限使用标准payload_too_large状态码() {
    let (app, _directory) = app("body_limit").await;
    let response = app
        .oneshot(
            Request::post("/v1/tql")
                .header("content-type", "application/json")
                .body(Body::from("x".repeat(5000)))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::PAYLOAD_TOO_LARGE);
    assert_eq!(json(response).await["code"], "TDB_HTTP_REQUEST_TOO_LARGE");
}

#[tokio::test]
async fn 非法查询参数返回统一problem_json而不是text_plain() {
    let (app, _directory) = app("invalid_query_string").await;
    // 先建立一个真实节点，确保 400 来自参数解析而不是节点不存在
    let created = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query": "CREATE ({name: \"Alice\", type: \"person\"})",
            "mutation": true
        })),
        &[],
    )
    .await;
    assert_eq!(created.status(), StatusCode::OK);

    for uri in [
        "/v1/nodes/1/edges?limit=oops",
        "/v1/nodes/1/edges?direction=sideways",
        "/v1/nodes/1/neighbors?depth=oops",
        "/v1/nodes/1/paths/to/1?maxHops=oops",
    ] {
        let response = request(app.clone(), "GET", uri, None, &[]).await;
        assert_eq!(
            response.status(),
            StatusCode::BAD_REQUEST,
            "{uri} 应返回 400"
        );
        assert_eq!(
            response.headers()[header::CONTENT_TYPE],
            "application/json",
            "{uri} 应返回统一 JSON 错误体，而不是 text/plain"
        );
        let body = json(response).await;
        assert_eq!(body["code"], "TDB_INVALID_INPUT", "{uri} 错误码应统一");
        assert_eq!(body["status"], 400);
        assert_eq!(body["retryable"], false);
        assert!(
            body["type"]
                .as_str()
                .is_some_and(|value| value.starts_with("https://triviumdb.dev/errors/")),
            "{uri} 应符合 problem JSON type 契约: {body}"
        );
        assert!(
            body["detail"]
                .as_str()
                .is_some_and(|value| value.contains("查询参数无效") && value.len() > 12),
            "{uri} detail 应可定位非法参数: {body}"
        );
    }

    // 合法参数仍按原语义返回 200；越界的业务校验仍是 400 JSON（不是解析错误）
    let ok = request(
        app.clone(),
        "GET",
        "/v1/nodes/1/edges?limit=10&offset=0&direction=both",
        None,
        &[],
    )
    .await;
    assert_eq!(ok.status(), StatusCode::OK);
    let depth = request(
        app.clone(),
        "GET",
        "/v1/nodes/1/neighbors?depth=9&limit=10",
        None,
        &[],
    )
    .await;
    assert_eq!(depth.status(), StatusCode::BAD_REQUEST);
    let depth_body = json(depth).await;
    assert_eq!(depth_body["code"], "TDB_INVALID_INPUT");
    assert!(
        depth_body["detail"]
            .as_str()
            .is_some_and(|value| value.contains("depth 必须为 1..=3")),
        "原有业务校验语义与文案应保留: {depth_body}"
    );
    let vector = request(
        app,
        "POST",
        "/v1/search/vector?top_k=oops",
        None,
        &[("content-type", "application/vnd.triviumdb.vector+f32")],
    )
    .await;
    assert_eq!(vector.status(), StatusCode::BAD_REQUEST);
    assert_eq!(vector.headers()[header::CONTENT_TYPE], "application/json");
}

#[tokio::test]
async fn 读语句带mutation标志走读路径而不是500() {
    let (app, _directory) = app("read_with_mutation").await;
    let response = request(
        app,
        "POST",
        "/v1/tql",
        Some(serde_json::json!({"query": "FIND {type: \"person\"} RETURN *", "mutation": true})),
        &[],
    )
    .await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "read query with mutation=true must fall back to the read path"
    );
    let body = json(response).await;
    assert!(body.get("rows").is_some(), "expected read rows, got {body}");
}

#[tokio::test]
async fn http_preserves_large_node_ids_across_writes_reads_and_projections() {
    let (app, _directory) = app("wide-http-id").await;
    let id = 9_007_199_254_740_993u64;
    let inserted = request(app.clone(), "POST", "/v1/transactions", Some(serde_json::json!({
        "operations":[{"op":"insert","id":id.to_string(),"vector":[1,0],"payload":{"signed":-9_007_199_254_740_993_i64}}]
    })), &[]).await;
    assert_eq!(inserted.status(), StatusCode::OK);
    let node = json(request(app.clone(), "GET", &format!("/v1/nodes/{id}"), None, &[]).await).await;
    let returned = &node["node"]["id"];
    assert_eq!(returned, "9007199254740993");
    for input in [returned.clone(), serde_json::json!(id)] {
        let response = request(
            app.clone(),
            "POST",
            "/v1/nodes/batch-get",
            Some(serde_json::json!({"ids":[input]})),
            &[],
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(json(response).await["nodes"][0]["id"], returned.clone());
    }
    let expected = serde_json::json!({
        "ident":{"type":"int","value":"9007199254740993"},
        "signed":{"type":"int","value":"-9007199254740993"}
    });
    let query =
        Some(serde_json::json!({"query":"MATCH (n) RETURN n.id AS ident, n.signed AS signed"}));
    for accept in ["application/json", "application/x-ndjson"] {
        let response = request(
            app.clone(),
            "POST",
            "/v1/tql",
            query.clone(),
            &[("accept", accept)],
        )
        .await;
        assert_query_response(
            response,
            accept,
            &serde_json::json!([{"name":"ident","kind":"int"},{"name":"signed","kind":"int"}]),
            std::slice::from_ref(&expected),
        )
        .await;
    }
}

#[tokio::test]
async fn empty_projection_and_crlf_diagnostics_preserve_source() {
    let (app, _directory) = app("empty-columns-and-crlf").await;
    let query = serde_json::json!({"query":"FIND {x:1} RETURN x AS field"});
    let prepared = json(
        request(
            app.clone(),
            "POST",
            "/v1/prepared",
            Some(query.clone()),
            &[],
        )
        .await,
    )
    .await;
    let id = prepared["preparedId"].as_str().unwrap();
    for (route, input) in [
        ("/v1/tql".to_owned(), query),
        (format!("/v1/prepared/{id}/execute"), serde_json::json!({})),
    ] {
        for accept in ["application/json", "application/x-ndjson"] {
            let response = request(
                app.clone(),
                "POST",
                &route,
                Some(input.clone()),
                &[("accept", accept)],
            )
            .await;
            assert_query_response(
                response,
                accept,
                &serde_json::json!([{"name":"field","kind":"null"}]),
                &[],
            )
            .await;
        }
    }
    for route in ["/v1/tql", "/v1/prepared"] {
        let response = request(
            app.clone(),
            "POST",
            route,
            Some(serde_json::json!({"query":"\r\n  MATCH (123) RETURN n"})),
            &[],
        )
        .await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST);
        let error = json(response).await;
        assert_eq!(error["target"]["query_span"]["line"], 2);
        assert_eq!(error["target"]["query_span"]["start_byte"], 11);
    }
}

#[tokio::test]
async fn zero_prepared_capacity_rejects_registration() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("no-prepare.tdb");
    let (app, shutdown) = triviumdb_server::build_app_with_shutdown(ServerConfig {
        database_path: path,
        database: Config {
            dim: 2,
            auto_build_quiver: false,
            ..Default::default()
        },
        prepared_cache_capacity: 0,
        ..Default::default()
    })
    .await
    .unwrap();
    let result = request(
        app,
        "POST",
        "/v1/prepared",
        Some(serde_json::json!({"query":"MATCH (n) RETURN n"})),
        &[],
    )
    .await;
    assert_eq!(result.status(), StatusCode::SERVICE_UNAVAILABLE);
    let error = json(result).await;
    assert_eq!(error["code"], "TDB_PREPARED_DISABLED");
    assert!(!error["retryable"].as_bool().unwrap());
    assert!(error.get("preparedId").is_none());
    shutdown.shutdown().await.unwrap();
}

#[cfg(feature = "test-hooks")]
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn 写请求在_wal_前断开时无业务副作用() {
    use triviumdb::test_hooks::{ConcurrencyPoint, pause_at_request};
    let (app, _directory) = app("cancel-in-core").await;
    let gate = pause_at_request(ConcurrencyPoint::BeforeTransactionWal, "cancel-in-core");
    let client = tokio::spawn(request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query":r#"CREATE (n {name: "cancelled"})"#, "mutation":true
        })),
        &[("x-request-id", "cancel-in-core")],
    ));
    gate.wait_until_arrived();
    client.abort();
    assert!(client.await.unwrap_err().is_cancelled());
    gate.release();
    let response = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(serde_json::json!({
            "query":"MATCH (n) RETURN count(*) AS total"
        })),
        &[],
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json(response).await["rows"][0]["total"]["value"], 0);
    let inserted = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(serde_json::json!({
            "operations":[{"op":"insert","id":1,"vector":[1,0],"payload":{"v":1}}]
        })),
        &[],
    )
    .await;
    assert_eq!(inserted.status(), StatusCode::OK);
    for (uri, body, point) in [
        (
            "/v1/transactions",
            serde_json::json!({"operations":[{"op":"delete","id":1}]}),
            ConcurrencyPoint::BeforeTransactionWal,
        ),
        (
            "/v1/nodes/delete-many",
            serde_json::json!({"ids":[1,1]}),
            ConcurrencyPoint::BeforeTransactionWal,
        ),
        (
            "/v1/nodes/1/compare-and-set",
            serde_json::json!({"field":"v","expected":1,"replacement":2}),
            ConcurrencyPoint::DirectWriteWalLockAcquired,
        ),
    ] {
        let gate = pause_at_request(point, "cancel-in-core");
        let client = tokio::spawn(request(
            app.clone(),
            "POST",
            uri,
            Some(body),
            &[("x-request-id", "cancel-in-core")],
        ));
        while !gate.is_arrived() {
            assert!(!client.is_finished(), "请求应进入内核提交屏障 {uri}");
            tokio::task::yield_now().await;
        }
        client.abort();
        assert!(client.await.unwrap_err().is_cancelled());
        gate.release();
        let response = request(app.clone(), "GET", "/v1/nodes/1", None, &[]).await;
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            json(response).await["node"]["payload"],
            serde_json::json!({"v":1})
        );
    }
}

#[tokio::test]
async fn 大整数在整节点和单列投影中保留精度和嵌套结构() {
    use serde_json::json;
    let (app, _dir) = app("exact-http-json").await;
    let payload = json!({"wide":9007199254740993u64, "values":[9007199254740991i64, i64::MIN, {"max":u64::MAX,"literal":"001"}]});
    let expected = json!({"wide":"9007199254740993","values":[9007199254740991i64,"-9223372036854775808",{"max":"18446744073709551615","literal":"001"}]});
    let tx = request(
        app.clone(),
        "POST",
        "/v1/transactions",
        Some(json!({"operations":[{"op":"insert","id":1,"vector":[1.,0.],"payload":payload}]})),
        &[],
    )
    .await;
    assert_eq!(tx.status(), StatusCode::OK);
    let get = request(app.clone(), "GET", "/v1/nodes/1", None, &[]).await;
    assert_eq!(get.status(), StatusCode::OK);
    assert_eq!(json(get).await["node"]["payload"], expected);
    // 同一命中可代表两个组。传输层按组保留行，并将超出安全整数范围的组号编码为字符串。
    let grouped = request(
        app.clone(),
        "POST",
        "/v1/tql",
        Some(json!({"query":"CANDIDATES {vector:[1,0],groups:[{group_id:18446744073709551615,ids:[1]},{group_id:0,ids:[1]}]} RETURN *"})),
        &[],
    )
    .await;
    assert_eq!(grouped.status(), StatusCode::OK);
    let grouped = json(grouped).await;
    let rows = grouped["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 2);
    for (row, group) in rows.iter().zip([json!(0), json!("18446744073709551615")]) {
        assert_eq!(row.as_object().unwrap().len(), 3);
        assert_eq!(row["group_id"]["value"], group);
        assert_eq!(row["node_id"]["value"], 1);
        assert_eq!(row["score"]["value"], 1.0);
    }
    let tql = request(
        app,
        "POST",
        "/v1/tql",
        Some(json!({"query":"MATCH (n) RETURN n, n.wide AS wide, n.values AS items"})),
        &[],
    )
    .await;
    assert_eq!(tql.status(), StatusCode::OK);
    let body = json(tql).await;
    let rows = body["rows"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["n"]["payload"], expected);
    assert_eq!(rows[0]["wide"]["value"], expected["wide"]);
    assert_eq!(rows[0]["items"]["value"], expected["values"]);
}

#[tokio::test]
async fn 超时超出时钟范围时在打开数据库前拒绝启动() {
    use axum::response::IntoResponse;
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("unopened.tdb");
    let response = build_app(ServerConfig {
        database_path: path.clone(),
        request_timeout: Duration::MAX,
        ..Default::default()
    })
    .await
    .unwrap_err()
    .into_response();
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body: Value =
        serde_json::from_slice(&response.into_body().collect().await.unwrap().to_bytes()).unwrap();
    assert_eq!(body["code"], "TDB_INVALID_INPUT");
    assert_eq!(body["target"]["field"], "request_timeout");
    assert_eq!(dir.path().read_dir().unwrap().count(), 0);
}

#[test]
fn 旧库启动失败时向运维报告一次性迁移入口和切换路径() {
    use std::{fs, path::Path, process::Command};

    let source = Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../tests/fixtures/release_090/f32/mmap/checkpoint");
    let dir = tempfile::tempdir().unwrap();
    for entry in fs::read_dir(source).unwrap() {
        let entry = entry.unwrap();
        fs::copy(entry.path(), dir.path().join(entry.file_name())).unwrap();
    }
    for format in ["pretty", "json"] {
        let output = Command::new(env!("CARGO_BIN_EXE_triviumdb-server"))
            .arg("--database")
            .arg(dir.path().join("sample.tdb"))
            .args([
                "--dim",
                "2",
                "--listen",
                "127.0.0.1:0",
                "--log-format",
                format,
            ])
            .env("RUST_LOG", "off")
            .output()
            .unwrap();
        let stderr = String::from_utf8(output.stderr).unwrap();
        assert_eq!(output.status.code(), Some(1), "{stderr}");
        let first = stderr.lines().next().expect("缺少迁移诊断");
        if format == "pretty" {
            assert!(first.starts_with("TDB_MIGRATION_REQUIRED"), "{stderr}");
            assert!(first.contains("scripts/migrate.py"), "{stderr}");
        } else {
            let diagnostic: Value = serde_json::from_str(first).unwrap();
            assert_eq!(diagnostic["code"], "TDB_MIGRATION_REQUIRED");
            assert_eq!(diagnostic["details"]["component"], "database");
            assert_eq!(diagnostic["details"]["found"], 10);
            assert_eq!(
                diagnostic["details"]["current"],
                triviumdb::storage::file_format::CURRENT_VERSION
            );
            assert_eq!(
                diagnostic["details"]["migration_entrypoint"],
                "scripts/migrate.py"
            );
        }
        assert!(
            first.contains("TRIVIUMDB_DATABASE") && first.contains("database.tdb"),
            "{stderr}"
        );
    }
}
