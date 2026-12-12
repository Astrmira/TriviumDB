use serde_json::json;
use std::collections::HashMap;
use triviumdb::query::tql_executor::{
    QueryControl, TqlLimits, TqlValue, TqlValueResult, execute_tql_values_with_limits,
    result_columns,
};
use triviumdb::query::tql_parser::parse_tql;
use triviumdb::query::tql_prepared::TqlParamValue;
use triviumdb::storage::memtable::MemTable;
use triviumdb::{Database, TriviumError};

fn fixture(dir: &tempfile::TempDir) -> Database<f32> {
    let mut db = Database::open(dir.path().join("candidates.tdb").to_str().unwrap(), 2).unwrap();
    for (id, vector) in [
        (1, [1., 0.]),
        (2, [3., 4.]),
        (3, [0., 1.]),
        (4, [2., 0.]),
        (5, [-1., 0.]),
    ] {
        db.insert_with_id(id, &vector, json!({"name":format!("n{id}")}))
            .unwrap();
    }
    db
}

fn int(value: &TqlValue<f32>) -> u64 {
    match value {
        TqlValue::Int(value) => u64::try_from(*value).unwrap(),
        TqlValue::UInt(value) => *value,
        other => panic!("预期得到整数，实际为 {other:?}"),
    }
}

fn assert_hits(rows: &TqlValueResult<f32>, expected: &[(Option<u64>, u64, f64)]) {
    assert_eq!(rows.len(), expected.len());
    for (row, &(group, id, score)) in rows.iter().zip(expected) {
        assert_eq!(row.len(), 2 + usize::from(group.is_some()), "{row:?}");
        assert_eq!(row.get("group_id").map(int), group);
        assert_eq!(int(&row["node_id"]), id);
        assert!(
            matches!(row["score"], TqlValue::Float(value) if (value-score).abs() < 1e-6),
            "{row:?}"
        );
    }
}

#[test]
fn 仅对给定候选评分且阈值含边界() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir);
    let q = "CANDIDATES {vector:[1,0],ids:[5,3,99,2,4,2],min_score:0.6} RETURN *";
    // 节点 1 得满分但不在输入中。节点 2 的余弦恰为 3/5。
    assert_hits(&db.tql(q).unwrap(), &[(None, 4, 1.), (None, 2, 0.6)]);
    assert_eq!(result_columns(&parse_tql(q).unwrap()), ["node_id", "score"]);
    let q = "CANDIDATES {vector:[1,0],ids:[4,1,2,5],top_k:3} RETURN node_id,score";
    assert_hits(
        &db.tql(q).unwrap(),
        &[(None, 1, 1.), (None, 4, 1.), (None, 2, 0.6)],
    );
    assert_hits(
        &db.tql(&format!("{q} ORDER BY score ASC LIMIT 1")).unwrap(),
        &[(None, 2, 0.6)],
    );
    assert!(
        db.tql("CANDIDATES {vector:[1,0],ids:[]} RETURN *")
            .unwrap()
            .is_empty()
    );
}

const GROUPED: &str = "CANDIDATES {vector:[1,0],groups:[
    {group_id:7,ids:[4,1,1]},{group_id:0,ids:[4]},
    {group_id:3,ids:[2,3]},{group_id:11,ids:[99]},
    {group_id:8,ids:[2]},{group_id:3,ids:[1]},{group_id:12,ids:[]}]}";

#[test]
fn 组内同分选最小节点且跨组共享节点保留多行() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir);
    let expected = [
        (Some(0), 4, 1.),
        (Some(3), 1, 1.),
        (Some(7), 1, 1.),
        (Some(8), 2, 0.6),
    ];
    for projection in [
        "RETURN *",
        "WITH _,group_id,node_id,score RETURN group_id,node_id,score",
    ] {
        let q = format!("{GROUPED} {projection}");
        assert_hits(&db.tql(&q).unwrap(), &expected);
        assert_hits(
            &db.tql(&format!("{q} LIMIT 2 OFFSET 1")).unwrap(),
            &expected[1..3],
        );
    }
    let q = format!("{GROUPED} WITH node_id,score WHERE score > 0.9 RETURN node_id,score");
    assert_hits(
        &db.tql(&q).unwrap(),
        &[(None, 4, 1.), (None, 1, 1.), (None, 1, 1.)],
    );
    let q = format!("{GROUPED} RETURN _.name AS name,similarity(_) AS s LIMIT 1");
    let rows = db.tql(&q).unwrap();
    assert!(matches!(&rows[0]["name"],TqlValue::String(name) if name=="n4"));
    assert!(matches!(rows[0]["s"],TqlValue::Float(score) if score==1.));
}

#[test]
fn 候选计划不全扫且共享节点只读一次向量() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir);
    let q = format!("{GROUPED} RETURN * LIMIT 2 OFFSET 1");
    let plan = |prefix: &str| {
        db.tql_nodes(&format!("{prefix} {q}")).unwrap()[0]["plan"]
            .payload
            .clone()
    };
    let explain = plan("EXPLAIN");
    let actual = plan("EXPLAIN ANALYZE");
    for plan in [&explain, &actual] {
        assert_eq!(plan["entry"], "CANDIDATES");
        assert_eq!(
            plan["access_path"],
            json!({"kind":"candidates","grouped":true})
        );
        assert_eq!(
            plan["pipeline_stages"][0]["operator"],
            "exact_candidate_search"
        );
    }
    let stages = actual["pipeline_stage_actuals"].as_array().unwrap();
    assert_eq!(stages.len(), 2);
    assert_eq!(stages[0]["actual_rows"], 4);
    assert_eq!(stages[0]["vector_read_bytes"], 4 * 2 * 4);
    assert_eq!(stages[1]["actual_rows"], 2);
    for stage in stages {
        assert_eq!(stage["payload_lookups"], 0);
        assert_eq!(stage["payload_parsed_bytes"], 0);
    }
}

#[test]
fn 命名图先约束候选再决定组内胜者() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = fixture(&dir);
    db.put_named_graph(
        triviumdb::named_graph::NamedGraphWrite {
            graph_id: "subset".into(),
            members: vec![2, 3],
            edges: vec![],
            metadata: json!(null),
        },
        None,
    )
    .unwrap();
    let source = "GRAPH {graph_ids:['subset']} CANDIDATES {vector:[1,0],top_k:1,";
    for (selection, group) in [
        ("ids:[1,2,3]", None),
        ("groups:[{group_id:11,ids:[1,2,3]}]", Some(11)),
    ] {
        let q = format!("{source}{selection}}} RETURN *");
        assert_hits(&db.tql(&q).unwrap(), &[(group, 2, 0.6)]);
    }
}

#[test]
fn 二进制查询字面量保留低位差异() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = Database::<u64>::open(dir.path().join("bits.tdb").to_str().unwrap(), 1).unwrap();
    db.insert_with_id(1, &[u64::MAX - 1], json!({})).unwrap();
    db.insert_with_id(2, &[u64::MAX], json!({})).unwrap();
    // 两个指纹转换为浮点数后无法区分，汉明相似度应相差一位。
    let rows = db
        .tql("CANDIDATES {vector:[18446744073709551615],ids:[1,2]} RETURN *")
        .unwrap();
    assert_eq!(rows.len(), 2);
    for (row, (id, score)) in rows.iter().zip([(2, 64.), (1, 63.)]) {
        assert!(matches!(row["node_id"], TqlValue::Int(value) if value == id));
        assert!(matches!(row["score"], TqlValue::Float(value) if value == score));
    }
}

#[test]
fn 候选参数重绑定保留无符号组号与数值精度() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir);
    let query = db.prepare_tql("CANDIDATES {vector:[$x,0],groups:[{group_id:$g,ids:[$id,5]}],top_k:$k} RETURN group_id,node_id,score").unwrap();
    let mut parameters = HashMap::from([
        ("x".into(), TqlParamValue::Int(1)),
        ("g".into(), TqlParamValue::UInt(u64::MAX)),
        ("id".into(), TqlParamValue::Int(2)),
        ("k".into(), TqlParamValue::Int(1)),
    ]);
    for (x, node, score) in [(1, 2, 0.6), (-1, 5, 1.)] {
        parameters.insert("x".into(), TqlParamValue::Int(x));
        assert_hits(
            &db.execute_prepared_tql(&query, &parameters).unwrap(),
            &[(Some(u64::MAX), node, score)],
        );
    }
    parameters.remove("id");
    assert!(
        matches!(db.execute_prepared_tql(&query,&parameters).unwrap_err().underlying(), TriviumError::MissingQueryParameter { parameter } if parameter == "id")
    );
}

#[test]
fn 候选预算先于去重并在解释与执行中一致() {
    let dir = tempfile::tempdir().unwrap();
    let db = fixture(&dir);
    for prefix in ["", "EXPLAIN", "EXPLAIN ANALYZE"] {
        for (selection, reason) in [
            ("ids:[1,1]", "candidate_references"),
            ("groups:[{group_id:1,ids:[1,1]}]", "candidate_references"),
            (
                "groups:[{group_id:1,ids:[]},{group_id:1,ids:[]}]",
                "candidate_groups",
            ),
        ] {
            let q = format!(
                "{prefix} CANDIDATES {{vector:[1,0],{selection},max_candidates:1}} RETURN *"
            );
            let err = db.tql(&q).unwrap_err();
            assert!(
                matches!(err.underlying(),TriviumError::ResourceBudgetExceeded { resource, requested:2,limit:1,..} if *resource==reason),
                "{q}，{err:?}"
            );
        }
        for config in [
            "vector:[1,0]",
            "vector:[1,0],ids:[],groups:[]",
            "vector:[1,0],ids:[0]",
            "vector:[1,0],ids:[2],top_k:0",
            "vector:[1,0],ids:[2],typo:1",
            "vector:[1],ids:[2]",
        ] {
            let q = format!("{prefix} CANDIDATES {{{config}}} RETURN *");
            let err = db.tql(&q).unwrap_err();
            assert_eq!(
                serde_json::to_value(err.info()).unwrap()["stage"],
                "plan",
                "{q}，{err:?}"
            );
        }
    }
    let q = "CANDIDATES {vector:[1,0],ids:[1]} RETURN *";
    let control = QueryControl::default();
    control.cancel();
    assert!(matches!(
        db.tql_with_control(q, control).unwrap_err().underlying(),
        TriviumError::QueryCancelled
    ));
    let mt = MemTable::<f32>::new(2);
    let limits = TqlLimits {
        memory_limit: 1,
        ..Default::default()
    };
    let err = execute_tql_values_with_limits(&parse_tql(q).unwrap(), &mt, limits).unwrap_err();
    assert!(matches!(
        err.underlying(),
        TriviumError::ResourceBudgetExceeded {
            resource: "query_memory_bytes",
            ..
        }
    ));
    assert_hits(&db.tql(q).unwrap(), &[(None, 1, 1.)]);
}

#[cfg(feature = "test-hooks")]
#[test]
fn 独立管线从查询额度继承候选评分取消信号() {
    // 无外层请求时管线共用默认请求名，独立进程防止其他并发查询提前触发屏障。
    let dir = tempfile::tempdir().unwrap();
    let result = dir.path().join("cancelled");
    let status = crate::query_child_command()
        .args([
            "--exact",
            "tql_candidates::candidate_cancel_worker",
            "--ignored",
        ])
        .env("TRIVIUM_CANDIDATE_CANCEL_RESULT", &result)
        .status()
        .unwrap();
    assert!(status.success());
    assert_eq!(
        std::fs::read_to_string(result).unwrap(),
        "两种候选来源均已取消"
    );
}

#[cfg(feature = "test-hooks")]
#[test]
#[ignore = "由父用例在独立进程执行"]
fn candidate_cancel_worker() {
    use triviumdb::test_hooks::{ConcurrencyPoint, pause_at_request};
    let mut mt = MemTable::<f32>::new(2);
    mt.insert_with_id(1, &[1., 0.], json!({})).unwrap();
    for selection in ["ids:[1]", "groups:[{group_id:0,ids:[1]}]"] {
        let q = parse_tql(&format!("CANDIDATES {{vector:[1,0],{selection}}} RETURN *")).unwrap();
        let control = QueryControl::default();
        let limits = TqlLimits {
            query_control: Some(control.clone()),
            ..Default::default()
        };
        let gate = pause_at_request(ConcurrencyPoint::ExactScanStep, "pipeline");
        std::thread::scope(|scope| {
            let worker = scope.spawn(|| execute_tql_values_with_limits(&q, &mt, limits));
            gate.wait_until_arrived();
            control.cancel();
            gate.release();
            let err = worker.join().unwrap().unwrap_err();
            assert!(
                matches!(err.underlying(), TriviumError::QueryCancelled),
                "{err:?}"
            );
        });
        let rows = execute_tql_values_with_limits(&q, &mt, Default::default()).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(int(&rows[0]["node_id"]), 1);
        assert!(matches!(rows[0]["score"], TqlValue::Float(1.)));
    }
    std::fs::write(
        std::env::var_os("TRIVIUM_CANDIDATE_CANCEL_RESULT").unwrap(),
        "两种候选来源均已取消",
    )
    .unwrap();
}
