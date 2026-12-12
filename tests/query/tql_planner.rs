use serde_json::json;
use triviumdb::Database;
use triviumdb::filter::{ComparableValue, Filter, RangeOp};
use triviumdb::query::planner::{AccessPath, plan_filter_with_limit};
use triviumdb::storage::memtable::MemTable;

const DIM: usize = 4;

fn path(name: &str) -> String {
    let directory = std::env::temp_dir().join("triviumdb_planner_tests");
    std::fs::create_dir_all(&directory).unwrap();
    directory
        .join(format!("{name}_{}", std::process::id()))
        .to_string_lossy()
        .into_owned()
}

fn cleanup(path: &str) {
    crate::cleanup_files::database(path);
}

fn build(name: &str) -> (String, Database<f32>) {
    let path = path(name);
    cleanup(&path);
    let mut db = Database::<f32>::open(&path, DIM).unwrap();
    let mut ids = Vec::with_capacity(200);
    for sequence in 0..200usize {
        let id = db
            .insert(
                &[sequence as f32, 0.0, 0.0, 0.0],
                json!({
                    "sequence": sequence,
                    "group": format!("group_{}", sequence % 10),
                    "rare": format!("rare_{sequence}"),
                    "side": if sequence == 199 { "target" } else { "source" },
                }),
            )
            .unwrap();
        ids.push(id);
    }
    for source in ids.iter().take(199) {
        db.link(*source, ids[199], "points_to", 1.0).unwrap();
    }
    (path, db)
}

fn plan(db: &Database<f32>, query: &str) -> serde_json::Value {
    db.tql_nodes(query).unwrap()[0]["plan"].payload.clone()
}

#[test]
fn 有序范围键碰撞时按完整精度排序再分页() {
    use triviumdb::query::tql_executor::TqlValue;

    let path = path("ordered_range_collision");
    cleanup(&path);
    let mut db = Database::<f32>::open(&path, 1).unwrap();
    for (id, value) in [(1, (1u64 << 53) + 1), (2, 1 << 53), (3, (1 << 53) + 4)] {
        db.insert_with_id(id, &[1.], json!({"n": value})).unwrap();
    }
    let check = |db: &Database<f32>| {
        for (direction, expected) in [("ASC", [2, 1, 3]), ("DESC", [3, 1, 2])] {
            let query =
                format!("FIND {{n: {{$gt: 0}}}} RETURN _.id AS id ORDER BY _.n {direction}");
            let ids = |query: &str| {
                db.tql(query)
                    .unwrap()
                    .iter()
                    .map(|row| match &row["id"] {
                        TqlValue::Int(id) => *id,
                        other => panic!("节点 ID 的值类型错误：{other:?}"),
                    })
                    .collect::<Vec<_>>()
            };
            assert_eq!(ids(&query), expected);
            for (offset, id) in expected.into_iter().enumerate() {
                assert_eq!(ids(&format!("{query} LIMIT 1 OFFSET {offset}")), [id]);
            }
        }
    };
    check(&db);
    db.create_ordered_index("n").unwrap();
    check(&db);
    db.close().unwrap();
    let mut reopened = Database::<f32>::open(&path, 1).unwrap();
    assert_eq!(reopened.index_info().unwrap()[0].fields, ["n"]);
    check(&reopened);
    reopened.close().unwrap();
    cleanup(&path);
}

#[test]
fn planner_投影排序和其他字段排序保留完整输入且解释一致() {
    use triviumdb::query::tql_executor::execute_tql;
    use triviumdb::query::tql_parser::parse_tql;
    let mut mt = MemTable::<f32>::new(DIM);
    for (id, rank, nested) in [(1, 1, 30), (2, 2, 20), (3, 3, 10)] {
        mt.insert_with_id(
            id,
            &[1., 0., 0., 0.],
            json!({"rank":rank, "nested":{"rank":nested}, "same":0}),
        )
        .unwrap();
    }
    mt.register_ordered_property_index("rank");
    for order in ["picked.rank", "_.same"] {
        let query = format!(
            "EXPLAIN FIND {{rank: {{$gt:0}}}} RETURN _.nested AS picked ORDER BY {order} LIMIT 1"
        );
        let result = execute_tql(&parse_tql(&query).unwrap(), &mt).unwrap();
        let plan = &result[0]["plan"].payload;
        assert_eq!(plan["access_path"]["kind"], "ordered_property_index");
        assert_eq!(plan["estimated_rows"], 3);
        assert!(
            !plan["optimizations"]
                .as_array()
                .unwrap()
                .contains(&json!("LIMIT early termination")),
            "{query}: {plan}"
        );
    }
    let query = "EXPLAIN FIND {rank: {$gt:0}} RETURN _.id AS id ORDER BY _.rank LIMIT 1";
    let result = execute_tql(&parse_tql(query).unwrap(), &mt).unwrap();
    assert!(
        result[0]["plan"].payload["optimizations"]
            .as_array()
            .unwrap()
            .contains(&json!("LIMIT early termination"))
    );
}

#[test]
fn planner_稳定选择主键属性交集和标签索引() {
    let (path, mut db) = build("access_paths");
    db.create_index("group").unwrap();
    db.create_index("rare").unwrap();

    let primary = plan(&db, "EXPLAIN MATCH (a {id: 1}) RETURN a");
    assert_eq!(primary["access_path"]["kind"], "primary_key");
    assert_eq!(primary["estimated_rows"], 1);

    let property = plan(&db, r#"EXPLAIN FIND {rare: "rare_7"} RETURN *"#);
    assert_eq!(property["access_path"]["kind"], "property_index");
    assert_eq!(property["estimated_rows"], 1);

    let intersection = plan(
        &db,
        r#"EXPLAIN FIND {group: "group_7", rare: "rare_7"} RETURN *"#,
    );
    assert_eq!(
        intersection["access_path"]["kind"],
        "property_index_intersection"
    );
    assert_eq!(intersection["estimated_rows"], 1);

    let label = plan(
        &db,
        "EXPLAIN MATCH (a)-[:points_to]->(b) RETURN a, b LIMIT 10",
    );
    assert_eq!(label["access_path"]["kind"], "edge_label_index");

    drop(db);
    cleanup(&path);
}

#[test]
fn planner_按选择性反转单链_match_且结果不变() {
    let (path, mut db) = build("reverse");
    db.create_index("side").unwrap();
    let query = r#"MATCH (a)-[:points_to]->(b {side: "target"}) RETURN a, b"#;
    let expected = db.tql_nodes(query).unwrap();
    assert_eq!(expected.len(), 199);

    let explain = plan(
        &db,
        r#"EXPLAIN MATCH (a)-[:points_to]->(b {side: "target"}) RETURN a, b"#,
    );
    assert_eq!(explain["reversed"], true);
    assert_eq!(explain["estimated_rows"], 1);
    assert_eq!(explain["access_path"]["kind"], "property_index");

    let mut pairs: Vec<_> = expected
        .iter()
        .map(|row| (row["a"].id, row["b"].id))
        .collect();
    pairs.sort_unstable();
    assert_eq!(pairs.first().unwrap().1, pairs.last().unwrap().1);

    drop(db);
    cleanup(&path);
}

#[test]
fn planner_不反转可变长和_optional_match() {
    let (path, mut db) = build("safe_reverse_gate");
    db.create_index("side").unwrap();

    let variable = plan(
        &db,
        r#"EXPLAIN MATCH (a)-[:points_to*1..2]->(b {side: "target"}) RETURN a, b"#,
    );
    assert_eq!(variable["reversed"], false);

    let optional = plan(
        &db,
        r#"EXPLAIN OPTIONAL MATCH (a)-[:points_to]->(b {side: "target"}) RETURN a, b"#,
    );
    assert_eq!(optional["reversed"], false);

    drop(db);
    cleanup(&path);
}

#[test]
fn explain_analyze_返回估算实际行数和耗时() {
    let (path, mut db) = build("analyze");
    db.create_index("rare").unwrap();
    let explain = plan(&db, r#"EXPLAIN ANALYZE FIND {rare: "rare_7"} RETURN *"#);
    assert_eq!(explain["analyze"], true);
    assert_eq!(explain["estimated_rows"], 1);
    assert_eq!(explain["actual_rows"], 1);
    assert!(explain["elapsed_ms"].as_f64().unwrap() >= 0.0);
    assert_eq!(explain["property_index_stats"][0]["distinct_count"], 200);

    drop(db);
    cleanup(&path);
}

#[test]
fn planner_复合与_bitmap_访问路径和扫描结果一致() {
    let (path, mut db) = build("composite_bitmap");
    let composite_query = r#"FIND {group: "group_7", rare: "rare_7"} RETURN *"#;
    let bitmap_query = r#"FIND {$or: [{group: "group_1"}, {group: "group_3"}]} RETURN *"#;
    let composite_reference = canonical(&db.tql_nodes(composite_query).unwrap());
    let bitmap_reference = canonical(&db.tql_nodes(bitmap_query).unwrap());

    db.create_composite_index(&["group".into(), "rare".into()])
        .unwrap();
    db.create_bitmap_index("group").unwrap();
    assert_eq!(
        canonical(&db.tql_nodes(composite_query).unwrap()),
        composite_reference
    );
    assert_eq!(
        canonical(&db.tql_nodes(bitmap_query).unwrap()),
        bitmap_reference
    );

    let composite = plan(
        &db,
        r#"EXPLAIN FIND {group: "group_7", rare: "rare_7"} RETURN *"#,
    );
    assert_eq!(composite["access_path"]["kind"], "composite_property_index");
    let before = db.payload_memory_stats();
    assert!(
        db.tql_nodes(r#"FIND {group: "group_7", rare: "missing"} RETURN * LIMIT 10"#)
            .unwrap()
            .is_empty()
    );
    let after = db.payload_memory_stats();
    assert_eq!(after.payload_lookups, before.payload_lookups);
    assert_eq!(after.payload_parsed_bytes, before.payload_parsed_bytes);
    let empty = plan(
        &db,
        r#"EXPLAIN FIND {group: "group_7", rare: "missing"} RETURN * LIMIT 10"#,
    );
    assert_eq!(empty["access_path"]["kind"], "composite_property_index");
    assert_eq!(empty["estimated_rows"], 0);
    let bitmap = plan(
        &db,
        r#"EXPLAIN FIND {$or: [{group: "group_1"}, {group: "group_3"}]} RETURN *"#,
    );
    assert_eq!(bitmap["access_path"]["kind"], "bitmap_property_index");

    drop(db);
    cleanup(&path);
}

#[test]
fn planner_find_limit_保留安全提前停止且不截断残余过滤() {
    let mut mt = MemTable::<f32>::new(DIM);
    for sequence in 0..200usize {
        mt.insert(
            &[sequence as f32, 0.0, 0.0, 0.0],
            json!({
                "sequence": sequence,
                "group": format!("group_{}", sequence % 10),
                "side": if sequence == 199 { "target" } else { "source" },
            }),
        )
        .unwrap();
    }

    let unindexed =
        plan_filter_with_limit(&Filter::Eq("group".into(), json!("group_1")), Some(10), &mt);
    assert!(matches!(unindexed.access_path, AccessPath::FullNodeScan));
    assert!(unindexed.candidates.is_empty());

    mt.register_ordered_property_index("sequence");
    let range = Filter::Range(
        "sequence".into(),
        RangeOp::Gte,
        ComparableValue::Number(0.into()),
    );
    let ordered = plan_filter_with_limit(&range, Some(10), &mt);
    assert!(matches!(
        ordered.access_path,
        AccessPath::OrderedPropertyIndex { .. }
    ));
    assert_eq!(ordered.candidates.len(), 10);

    let residual_filter = Filter::And(vec![range, Filter::Eq("side".into(), json!("target"))]);
    let residual = plan_filter_with_limit(&residual_filter, Some(1), &mt);
    assert!(matches!(
        residual.access_path,
        AccessPath::OrderedPropertyIndex { .. }
    ));
    assert_eq!(residual.candidates.len(), 200);
    assert_eq!(
        residual
            .candidates
            .iter()
            .filter_map(|id| mt.get_payload(*id))
            .filter(|payload| residual_filter.matches(payload))
            .count(),
        1
    );

    let (path, mut db) = build("find_limit_runtime");
    let before = db.payload_memory_stats().payload_lookups;
    let rows = db
        .tql_nodes(r#"FIND {group: "group_1"} RETURN * LIMIT 10"#)
        .unwrap();
    let unindexed_lookups = db.payload_memory_stats().payload_lookups - before;
    assert_eq!(rows.len(), 10);
    assert!(unindexed_lookups < 200);

    db.create_ordered_index("sequence").unwrap();
    let before = db.payload_memory_stats().payload_lookups;
    let rows = db
        .tql_nodes("FIND {sequence: {$gte: 0}} RETURN * LIMIT 10")
        .unwrap();
    let ordered_lookups = db.payload_memory_stats().payload_lookups - before;
    assert_eq!(rows.len(), 10);
    assert!(ordered_lookups <= 11);

    let rows = db
        .tql_nodes(r#"FIND {sequence: {$gte: 0}, side: "target"} RETURN * LIMIT 1"#)
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["_"].payload["side"], "target");

    drop(db);
    cleanup(&path);
}

#[test]
fn planner_有无索引执行结果差分一致() {
    let (path, mut db) = build("differential");
    let queries = [
        r#"FIND {group: "group_3"} RETURN *"#,
        r#"FIND {rare: "missing"} RETURN *"#,
        r#"MATCH (a {group: "group_3"})-[:points_to]->(b) RETURN a, b"#,
        r#"MATCH (a)-[:points_to]->(b {side: "target"}) RETURN a, b"#,
    ];
    let without: Vec<Vec<Vec<u64>>> = queries
        .iter()
        .map(|query| canonical(&db.tql_nodes(query).unwrap()))
        .collect();

    for field in ["group", "rare", "side"] {
        db.create_index(field).unwrap();
    }
    for (query, expected) in queries.iter().zip(without) {
        assert_eq!(
            canonical(&db.tql_nodes(query).unwrap()),
            expected,
            "{query}"
        );
    }

    drop(db);
    cleanup(&path);
}

#[cfg(feature = "test-hooks")]
#[test]
fn planner_限流与_explain_不物化无索引全集() {
    use triviumdb::query::tql_executor::execute_tql;
    use triviumdb::query::tql_parser::parse_tql;

    let mut mt = MemTable::<f32>::new(DIM);
    for sequence in 0..200usize {
        mt.insert(
            &[1.0, 0.0, 0.0, 0.0],
            json!({"sequence": sequence, "group": sequence % 10}),
        )
        .unwrap();
    }
    let queries = [
        "FIND {group: 1} RETURN * LIMIT 10",
        "FIND {sequence: {$gte: 10}} RETURN * LIMIT 10",
        "FIND {group: 1, sequence: {$gte: 10}} RETURN * LIMIT 10",
        "FIND {$or: [{group: 1}, {group: 3}]} RETURN * LIMIT 10",
    ];
    for query in queries {
        let before = mt.id_materializations();
        assert_eq!(
            execute_tql(&parse_tql(query).unwrap(), &mt).unwrap().len(),
            10
        );
        let explained = execute_tql(&parse_tql(&format!("EXPLAIN {query}")).unwrap(), &mt).unwrap();
        assert_eq!(
            explained[0]["plan"].payload["access_path"]["kind"],
            "full_node_scan"
        );
        assert_eq!(explained[0]["plan"].payload["total_nodes"], 200);
        assert_eq!(
            mt.id_materializations(),
            before,
            "限流与解释计划不得物化全集：{query}"
        );
    }

    // 对照组保留公开规划器的完整候选契约，证明计数能够观测到物化。
    let before = mt.id_materializations();
    let full = plan_filter_with_limit(&Filter::Eq("group".into(), json!(1)), None, &mt);
    assert_eq!(full.candidates.len(), 200);
    assert_eq!(mt.id_materializations(), before + 1);

    mt.register_bitmap_property_index("group");
    let before = mt.id_materializations();
    let indexed = plan_filter_with_limit(&Filter::Eq("group".into(), json!(1)), Some(10), &mt);
    assert!(matches!(
        indexed.access_path,
        AccessPath::BitmapPropertyIndex { .. }
    ));
    assert_eq!(
        mt.id_materializations(),
        before,
        "bitmap 等值查询不需要全集"
    );
    let complement = plan_filter_with_limit(&Filter::Ne("group".into(), json!(1)), Some(10), &mt);
    let expected: Vec<_> = (0..200u64)
        .filter(|sequence| sequence % 10 != 1)
        .map(|sequence| sequence + 1)
        .collect();
    assert_eq!(complement.candidates, expected);
    assert_eq!(mt.id_materializations(), before, "位图补集直接遍历活动节点");
}

#[test]
fn planner_limit_保留复合_bitmap_和_ngram_索引() {
    let mut mt = MemTable::<f32>::new(DIM);
    for sequence in 0..20usize {
        mt.insert(
            &[1.0, 0.0, 0.0, 0.0],
            json!({"sequence": sequence, "group": sequence % 2, "text": "向量数据库测试"}),
        )
        .unwrap();
    }
    mt.register_composite_property_index(&["group".into(), "sequence".into()]);
    let composite = plan_filter_with_limit(
        &Filter::And(vec![
            Filter::Eq("group".into(), json!(1)),
            Filter::Eq("sequence".into(), json!(19)),
        ]),
        Some(1),
        &mt,
    );
    assert!(matches!(
        composite.access_path,
        AccessPath::CompositePropertyIndex { .. }
    ));
    assert_eq!(composite.candidates.len(), 1);

    mt.register_bitmap_property_index("group");
    let bitmap = plan_filter_with_limit(&Filter::In("group".into(), vec![json!(1)]), Some(1), &mt);
    assert!(matches!(
        bitmap.access_path,
        AccessPath::BitmapPropertyIndex { .. }
    ));
    assert_eq!(bitmap.candidates.len(), 10);

    mt.register_ngram_property_index("text").unwrap();
    let ngram = plan_filter_with_limit(
        &Filter::Contains("text".into(), "数据库".into()),
        Some(1),
        &mt,
    );
    assert!(matches!(
        ngram.access_path,
        AccessPath::NgramPropertyIndex { .. }
    ));
    assert_eq!(ngram.candidates.len(), 20);
}

#[test]
fn explain_limit_只对允许提前停止的查询标注优化() {
    let (path, mut db) = build("explain_limit");
    for (op, path) in [("$in", "empty_result"), ("$nin", "full_node_scan")] {
        let query = format!("EXPLAIN FIND {{missing: {{{op}: []}}}} RETURN * LIMIT 1");
        assert_eq!(plan(&db, &query)["access_path"]["kind"], path);
    }
    let scan = plan(&db, "EXPLAIN FIND {sequence: {$gte: 0}} RETURN * LIMIT 10");
    assert_eq!(scan["access_path"]["kind"], "full_node_scan");
    assert!(
        scan["optimizations"]
            .as_array()
            .unwrap()
            .contains(&json!("LIMIT early termination"))
    );
    let sorted = plan(
        &db,
        "EXPLAIN FIND {sequence: {$gte: 0}} RETURN * ORDER BY _.sequence DESC LIMIT 10",
    );
    assert!(
        !sorted["optimizations"]
            .as_array()
            .unwrap()
            .contains(&json!("LIMIT early termination"))
    );
    db.create_ordered_index("sequence").unwrap();
    let ordered = plan(&db, "EXPLAIN FIND {sequence: {$gte: 0}} RETURN * LIMIT 10");
    assert_eq!(ordered["access_path"]["kind"], "ordered_property_index");
    assert_eq!(ordered["estimated_rows"], 10);
    let rows = db
        .tql_nodes("FIND {sequence: {$gte: 0}} RETURN * LIMIT 10")
        .unwrap();
    assert_eq!(
        rows.iter().map(|row| row["_"].id).collect::<Vec<_>>(),
        (1..=10).collect::<Vec<_>>()
    );
    drop(db);
    cleanup(&path);
}

fn canonical(
    rows: &[std::collections::HashMap<String, triviumdb::node::Node<f32>>],
) -> Vec<Vec<u64>> {
    let mut result: Vec<Vec<u64>> = rows
        .iter()
        .map(|row| {
            let mut bindings: Vec<_> = row.iter().map(|(name, node)| (name, node.id)).collect();
            bindings.sort_by_key(|(name, _)| *name);
            bindings.into_iter().map(|(_, id)| id).collect()
        })
        .collect();
    result.sort();
    result
}

#[test]
fn 分页按模式起点取行且重叠赋值按文本次序持久化() {
    for indexed in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        let file = dir.path().join("rows.tdb");
        let file = file.to_str().unwrap();
        let mut db = Database::<f32>::open(file, 1).unwrap();
        for id in 1..=6 {
            db.insert_with_id(id, &[1.], json!({"kind":if id <= 4 { "t" } else { "x" }}))
                .unwrap();
        }
        for (a, b) in [(1, 4), (2, 3), (4, 1), (3, 2)] {
            db.link(a, b, "r", 1.).unwrap();
        }
        if indexed {
            db.create_index("kind").unwrap();
        }
        for edge in [":r", "e:r"] {
            for (offset, ids) in [(0, (1, 4)), (1, (2, 3))] {
                let query = format!(
                    "MATCH (a)-[{edge}]->(b {{kind:'t'}}) RETURN a, b LIMIT 1 OFFSET {offset}"
                );
                let rows = db.tql_values(&query).unwrap();
                assert_eq!(rows.len(), 1);
                assert_eq!(
                    (
                        rows[0]["a"].as_node().unwrap().id,
                        rows[0]["b"].as_node().unwrap().id
                    ),
                    ids
                );
            }
        }
        db.tql_mut("MATCH (a)-[:r]->(b {kind:'t'}) SET a.side == 'src', b.side == 'dst'")
            .unwrap();
        db.close().unwrap();
        let db = Database::<f32>::open_read_only(file, 1).unwrap();
        for id in 1..=4 {
            assert_eq!(db.get(id).unwrap().unwrap().payload["side"], "dst");
        }
        assert!(
            db.tql_values("FIND {kind:'missing'} RETURN typo.x")
                .is_err()
        );
    }
}

#[test]
fn 等价标量谓词与反向边模式独立解析() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("predicate.tdb");
    let mut db = Database::<f32>::open(path.to_str().unwrap(), 1).unwrap();
    db.insert_with_id(1, &[1.], json!({"x":-2})).unwrap();
    db.insert_with_id(2, &[1.], json!({"x":2,"z":1})).unwrap();
    db.link(1, 2, "r", 1.).unwrap();
    for predicate in [
        "n.x<-1",
        "(n.x + 1) < 0",
        "0 > n.x + 1",
        "n.z IS NULL",
        "((n.x < -1) AND (n.z IS NULL))",
        "((n.x) + 1) * 2 < 0",
    ] {
        let rows = db
            .tql(&format!("MATCH (n) WHERE {predicate} RETURN n"))
            .unwrap();
        assert_eq!(
            rows.iter()
                .map(|r| r["n"].as_node().unwrap().id)
                .collect::<Vec<_>>(),
            [1],
            "{predicate}"
        );
    }
    let rows = db.tql("MATCH (n)<-[:r]-(a) WHERE a.x<-1 RETURN n").unwrap();
    assert_eq!(
        rows.iter()
            .map(|r| r["n"].as_node().unwrap().id)
            .collect::<Vec<_>>(),
        [2]
    );
}

#[cfg(feature = "test-hooks")]
#[test]
fn 单跳分页按需扫描且失败谓词释放端点额度() {
    use triviumdb::query::{
        tql_executor::{TqlLimits, TqlValue, execute_tql_values_with_limits},
        tql_parser::parse_tql,
    };
    let mut mt = MemTable::<f32>::new(1);
    for id in 1..=65 {
        mt.insert_with_id(id, &[1.], json!({})).unwrap();
    }
    for id in 2..=65 {
        mt.link(1, id, "r".into(), 1.).unwrap();
    }
    let before = mt.id_materializations();
    let page = parse_tql("MATCH (a)-[]->(b) RETURN b LIMIT 1").unwrap();
    let rows = execute_tql_values_with_limits(&page, &mt, Default::default()).unwrap();
    assert_eq!(rows[0]["b"].as_node().unwrap().id, 2);
    assert_eq!(mt.id_materializations(), before);
    let count =
        parse_tql("MATCH (a {id:1})-[e:r]->(b) WHERE e.weight > 2 RETURN COUNT(*) AS n").unwrap();
    let limits = TqlLimits {
        memory_limit: mt.estimated_memory_bytes() + 64 * 1024,
        ..Default::default()
    };
    let rows = execute_tql_values_with_limits(&count, &mt, limits).unwrap();
    assert_eq!(rows.len(), 1);
    assert!(matches!(rows[0]["n"], TqlValue::Int(0)));
}

fn binding_graph(dir: &tempfile::TempDir) -> Database<f32> {
    let mut db = Database::open(dir.path().join("bindings.tdb").to_str().unwrap(), 2).unwrap();
    for (id, k) in [(1, 10), (2, 20), (3, 30), (4, 10)] {
        db.insert_with_id(id, &[id as f32, 1.], json!({"x":id,"k":k,"tag":"yes"}))
            .unwrap();
    }
    for (a, b, label) in [(1, 2, "r"), (1, 3, "s"), (2, 3, "r")] {
        db.link(a, b, label, 1.).unwrap();
    }
    db
}

#[test]
fn 显式排名使用指定绑定及本阶段的向量和行数() {
    use triviumdb::query::tql_executor::TqlValue;
    let dir = tempfile::tempdir().unwrap();
    let db = binding_graph(&dir);
    for (vector, id) in [("[1,1]", 1), ("[4,1]", 4)] {
        let q = format!(
            "FIND {{tag:\"yes\"}} WITH _ AS a RANK a BY VECTOR [4,1] TOP 4 RANK a BY VECTOR {vector} TOP 1 RETURN a.id AS i"
        );
        let rows = db.tql(&q).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(matches!(rows[0]["i"],TqlValue::Int(n) if n==id));
    }
    let q = "FIND {x:1} WITH _ AS a EXPAND a [:r|s*1..1] AS b RANK a BY VECTOR [3,1] TOP 1 RETURN a.id AS source,b.id AS target,similarity(a) AS sa,similarity(b) AS sb";
    let rows = db.tql(q).unwrap();
    assert_eq!(rows.len(), 1);
    assert!(matches!(rows[0]["source"], TqlValue::Int(1)));
    assert!(matches!(rows[0]["target"], TqlValue::Int(2)));
    assert!(matches!(rows[0]["sb"], TqlValue::Null));
    assert!(matches!(rows[0]["sa"],TqlValue::Float(s) if (s-4.0/20f64.sqrt()).abs()<1e-6));
    for filter in ["", "WHERE b.id > 0"] {
        let q = format!(
            "FIND {{x:1}} WITH COALESCE(_,_) AS seed EXPAND seed [:r|s*1..1] AS b {filter} RANK b BY VECTOR [3,1] TOP 1 RETURN b.id AS i"
        );
        let rows = db.tql(&q).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(matches!(rows[0]["i"], TqlValue::Int(3)));
    }
}

fn projected_pairs(db: &Database<f32>, query: &str) -> Vec<(i64, i64)> {
    use triviumdb::query::tql_executor::TqlValue;
    db.tql(query)
        .unwrap()
        .iter()
        .map(|row| {
            let (TqlValue::Int(s), TqlValue::Int(t)) = (&row["s"], &row["t"]) else {
                panic!("应返回两个节点 ID：{query}，{row:?}");
            };
            (*s, *t)
        })
        .collect()
}

#[test]
fn 旧绑定的排名顺序持续到分页() {
    use triviumdb::query::tql_executor::TqlValue;
    let dir = tempfile::tempdir().unwrap();
    let mut db = binding_graph(&dir);
    db.link(1, 4, "dest", 1.).unwrap();
    db.link(2, 3, "dest", 1.).unwrap();
    // 起点 1 与目标向量同向，起点 2 次之。目标节点的 ID 顺序相反。
    let q = "FIND {tag:'yes'} WITH _ AS a EXPAND a [:dest*1..1] AS b RANK a BY VECTOR [1,1] TOP 2 RETURN a.id AS s,b.id AS t,similarity(a) AS score";
    for (offset, (s, t, score)) in [(1, 4, 1.), (2, 3, 3. / 10f64.sqrt())]
        .into_iter()
        .enumerate()
    {
        let rows = db.tql(&format!("{q} LIMIT 1 OFFSET {offset}")).unwrap();
        assert_eq!(rows.len(), 1);
        assert!(matches!(rows[0]["s"],TqlValue::Int(id) if id == s));
        assert!(matches!(rows[0]["t"],TqlValue::Int(id) if id == t));
        assert!(matches!(rows[0]["score"],TqlValue::Float(actual) if (actual-score).abs()<1e-6));
    }
    assert_eq!(
        projected_pairs(&db, &format!("{q} ORDER BY score ASC")),
        [(2, 3), (1, 4)]
    );
    let filtered = q.replace("RETURN", "WITH a,b WHERE b.id > 0 RETURN");
    assert_eq!(projected_pairs(&db, &filtered), [(1, 4), (2, 3)]);
    // 对目标排名后只投影起点，保留目标 3、4 的分数顺序。中间过滤会阻止融合。
    for filter in ["", "WHERE b.id > 0"] {
        let q = format!(
            "FIND {{tag:'yes'}} WITH _ AS a EXPAND a [:dest*1..1] AS b {filter} RANK b BY VECTOR [3,1] TOP 2 WITH a RETURN a.id AS s,a.x AS t"
        );
        assert_eq!(projected_pairs(&db, &q), [(2, 2), (1, 1)], "{q}");
    }
}

#[test]
fn 匿名过滤的目标不受后续节点输入影响() {
    let dir = tempfile::tempdir().unwrap();
    let db = binding_graph(&dir);
    for stage in [
        "",
        "RANK b BY VECTOR [1,0] TOP 2",
        "WITH a,b RANK b BY VECTOR [1,0] TOP 2",
    ] {
        for predicate in ["{x:1}", "a MATCHES {x:1}"] {
            let q = format!(
                "MATCH (a)-[]->(b) WITH a,b WHERE {predicate} {stage} RETURN a.id AS s,b.id AS t ORDER BY s,t"
            );
            assert_eq!(projected_pairs(&db, &q), [(1, 2), (1, 3)], "{q}");
        }
    }
}

#[test]
fn 扩展分数按绑定跨阶段和重命名传递() {
    let dir = tempfile::tempdir().unwrap();
    let mut db =
        Database::<f32>::open(dir.path().join("expanded.tdb").to_str().unwrap(), 2).unwrap();
    for (id, vector) in [(1, [1., 0.]), (2, [0., 1.]), (3, [3., 4.]), (4, [-1., 0.])] {
        db.insert_with_id(id, &vector, json!({})).unwrap();
    }
    for (s, t) in [(1, 2), (1, 3), (2, 4), (3, 4)] {
        db.link(s, t, "r", 1.).unwrap();
    }
    let start = "SEARCH VECTOR [1,0] TOP 1 AS a WITH a EXPAND a [:r*1..1] AS b";
    for projection in ["b AS mid", "b AS mid,similarity(b) AS before"] {
        let q = format!("{start} WITH a,{projection} EXPAND mid [:r*1..1] AS c WITH a,mid,c");
        assert_eq!(
            projected_pairs(
                &db,
                &format!("{q} WHERE similarity(mid)>0.3 RETURN mid.id AS s,c.id AS t")
            ),
            [(3, 4)]
        );
        assert_eq!(
            projected_pairs(
                &db,
                &format!("{q} RETURN mid.id AS s,c.id AS t ORDER BY similarity(mid) DESC")
            ),
            [(3, 4), (2, 4)]
        );
    }
    // 只读取起点分数不应触发对邻居的排序。
    assert_eq!(
        projected_pairs(
            &db,
            &format!("{start} RETURN a.id AS s,b.id AS t,similarity(a) AS score LIMIT 1")
        ),
        [(1, 2)]
    );
}

#[test]
fn 管线入口按解释的索引读取候选并复核剩余条件() {
    let (path, mut db) = build("pipeline_access");
    let check = |db: &Database<f32>, indexed: bool| {
        for (filter, kind, lookups) in [
            ("{rare:'rare_199'}", "property_index", 0),
            ("{rare:{$contains:'rare_199'}}", "ngram_property_index", 1),
            (
                "{sequence:{$gte:198},side:'target'}",
                "ordered_property_index",
                2,
            ),
            ("{side:{$in:['target']}}", "bitmap_property_index", 1),
            (
                "{group:'group_9',sequence:{$gte:195}}",
                "composite_property_index",
                1,
            ),
        ] {
            let q = format!("FIND {filter} WITH _ AS a RETURN a.sequence AS s,a.id AS t");
            assert_eq!(projected_pairs(db, &q), [(199, 200)], "{q}");
            let explain = plan(db, &format!("EXPLAIN ANALYZE {q}"));
            assert_eq!(
                plan(db, &format!("EXPLAIN {q}"))["access_path"],
                explain["access_path"]
            );
            let actual = &explain["pipeline_stage_actuals"][0];
            assert_eq!(
                explain["access_path"]["kind"],
                if indexed { kind } else { "full_node_scan" },
                "{q}"
            );
            assert_eq!(
                actual["payload_lookups"],
                if indexed { lookups } else { 200 },
                "{q}"
            );
            assert_eq!(actual["actual_rows"], 1);
        }
    };
    check(&db, false);
    db.create_index("rare").unwrap();
    db.create_ngram_index("rare").unwrap();
    db.create_ordered_index("sequence").unwrap();
    db.create_bitmap_index("side").unwrap();
    db.create_composite_index(&["group".into(), "sequence".into()])
        .unwrap();
    check(&db, true);
    db.close().unwrap();
    let mut reopened = Database::<f32>::open(&path, DIM).unwrap();
    check(&reopened, true);
    reopened.close().unwrap();
    cleanup(&path);
}

#[test]
fn 索引候选分配前受查询预算限制且失败后可重试() {
    use triviumdb::TriviumError;
    use triviumdb::query::{
        tql_executor::{TqlLimits, TqlValue, execute_tql_values_with_limits},
        tql_parser::parse_tql,
    };
    let mut mt = MemTable::<f32>::new(1);
    // 每条谓词命中全部 1024 个实体。单独保存这些 ID 就需要 8192 字节。
    for id in 1..=1024 {
        mt.insert_with_id(id, &[1.], json!({"k":"ok","x":id,"b":"ok"}))
            .unwrap();
    }
    mt.register_property_index("k");
    mt.register_ordered_property_index("x");
    mt.register_bitmap_property_index("b");
    for filter in ["{k:'ok'}", "{x:{$gte:1}}", "{b:{$in:['ok']}}"] {
        let q = format!("FIND {filter} WITH _ AS a RETURN a.id AS i LIMIT 1");
        for prefix in ["", "EXPLAIN ", "EXPLAIN ANALYZE "] {
            let query = parse_tql(&format!("{prefix}{q}")).unwrap();
            let limits = TqlLimits {
                memory_limit: 4096,
                ..Default::default()
            };
            let err = execute_tql_values_with_limits(&query, &mt, limits).unwrap_err();
            assert!(
                matches!(
                    err.underlying(),
                    TriviumError::ResourceBudgetExceeded {
                        resource: "query_memory_bytes",
                        limit: 4096,
                        ..
                    }
                ),
                "{prefix}{q}，{err:?}"
            );
        }
        let rows = execute_tql_values_with_limits(&parse_tql(&q).unwrap(), &mt, Default::default())
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert!(matches!(rows[0]["i"], TqlValue::Int(1)));
    }
}

#[test]
fn 匿名文档过滤与显式空绑定一致() {
    let dir = tempfile::tempdir().unwrap();
    let mut db = binding_graph(&dir);
    for indexed in [false, true] {
        if indexed {
            db.create_index("k").unwrap();
        }
        for predicate in ["{k:10}", "z MATCHES {k:10}"] {
            let q = format!(
                "OPTIONAL MATCH (a)-[e:r]->(b) WITH b AS z WHERE {predicate} RETURN z.id AS i"
            );
            assert!(db.tql(&q).unwrap().is_empty(), "{q}");
        }
    }
}

#[test]
fn 图算法遵守子图与标签并提供一致的计划属性() {
    use triviumdb::query::tql_executor::TqlValue;
    let dir = tempfile::tempdir().unwrap();
    let db = binding_graph(&dir);
    let rows=db.tql("FIND {x:1} WITH _ AS seed SA_PPR seed MODE INDUCED LABEL nowhere AS z RETURN z.id AS i").unwrap();
    assert_eq!(rows.len(), 1);
    assert!(matches!(rows[0]["i"], TqlValue::Int(1)));
    for (mode, expected) in [
        ("INDUCED", vec![3]),
        ("EXPAND HOPS 1 INCOMING LABELS [r]", vec![2, 3]),
        ("BOUNDARY HOPS 1 INCOMING LABELS [r]", vec![3]),
    ] {
        let q = format!(
            "FIND {{x:3}} WITH _ AS seed SA_PPR seed MODE {mode} LABEL r AS z RETURN z.id AS i ORDER BY z.id"
        );
        let rows = db.tql(&q).unwrap();
        let ids = rows
            .iter()
            .map(|r| match r["i"] {
                TqlValue::Int(id) => id,
                _ => panic!("节点类型错误"),
            })
            .collect::<Vec<_>>();
        assert_eq!(ids, expected, "{q}");
    }
    let rows=db.tql("FIND {tag:\"yes\"} WITH _ AS g LEIDEN g MODE INDUCED LABEL nowhere AS z RETURN z.id AS i,community(z) AS c ORDER BY z.id").unwrap();
    let ids = rows
        .iter()
        .map(|r| match r["i"] {
            TqlValue::Int(id) => id,
            _ => panic!("节点类型错误"),
        })
        .collect::<Vec<_>>();
    assert_eq!(ids, [1, 2, 3, 4]);
    let groups = rows
        .iter()
        .map(|r| match r["c"] {
            TqlValue::Int(id) => id,
            _ => panic!("社区类型错误"),
        })
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(groups.len(), 4);
    let rows=db.tql("FIND {tag:\"yes\"} WITH _ AS g BETWEENNESS g MODE INDUCED LABEL r AS z RETURN z.id AS i,graph_score(z) AS s ORDER BY z.id").unwrap();
    assert_eq!(rows.len(), 4);
    assert!(matches!(rows[1]["s"],TqlValue::Float(s) if s>0.));
    let plan = plan(
        &db,
        "EXPLAIN SEARCH VECTOR [1,0] TOP 4 AS seed WITH seed DIVERSIFY seed TOP 2 QUALITY_WEIGHT 1 AS z RETURN z.id AS i",
    );
    let stages = plan["pipeline_stages"].as_array().unwrap();
    assert!(stages.iter().any(|s| s["operator"] == "dpp_diversify"));
    for stage in stages {
        assert_eq!(stage["exact"], stage["properties"]["exactness"] == "exact");
        assert_eq!(
            stage["materialized"],
            stage["properties"]["materialization"] == "materialized"
        );
    }
}

#[test]
fn 复合范围分页按节点身份并在截断前复核剩余谓词() {
    let mut mt = MemTable::<f32>::new(2);
    for (id, tenant, enabled) in [
        (1, json!(1.0), true),
        (2, json!(1), false),
        (3, json!(1), true),
        (4, json!(1), true),
    ] {
        mt.insert_with_id(
            id,
            &[1., 0.],
            json!({"tenant":tenant,"v":10-id,"enabled":enabled}),
        )
        .unwrap();
    }
    mt.register_composite_property_index(&["tenant".into(), "v".into()]);
    let mut parts = vec![
        Filter::Eq("tenant".into(), json!(1)),
        Filter::Gte("v".into(), 0.),
    ];
    let plan = plan_filter_with_limit(&Filter::And(parts.clone()), Some(1), &mt);
    assert!(matches!(
        plan.access_path,
        AccessPath::CompositePropertyIndex { .. }
    ));
    assert_eq!(plan.candidates, [2]);
    parts.push(Filter::Eq("enabled".into(), json!(true)));
    assert_eq!(
        plan_filter_with_limit(&Filter::And(parts), Some(1), &mt).candidates,
        [3]
    );
}

#[test]
fn 手工构造的空图模式返回规划错误() {
    let mt = MemTable::<f32>::new(2);
    let pattern = triviumdb::query::tql_ast::TqlPattern {
        nodes: vec![],
        edges: vec![],
    };
    for optional in [true, false] {
        assert_eq!(
            triviumdb::query::planner::plan_match(&pattern, &mt, optional)
                .unwrap_err()
                .code(),
            "TDB_QUERY_EXECUTION"
        );
    }
}
