//! 按查询线程的实际分配测量快照峰值；按分配时的 epoch 区分测试前已持有的内存。
use std::alloc::{GlobalAlloc, Layout, System};
use std::cell::Cell;
use std::sync::atomic::{AtomicUsize, Ordering};
use triviumdb::database::{Config, StorageMode};
use triviumdb::{Database, TriviumError};

#[path = "../support/mod.rs"]
mod support;

thread_local! { static METER: Cell<(usize, usize, usize)> = const { Cell::new((0,0,0)) }; }
static EPOCH: AtomicUsize = AtomicUsize::new(1);
struct Metered;

#[global_allocator]
static ALLOCATOR: Metered = Metered;

fn padded(layout: Layout) -> Option<(Layout, usize)> {
    let prefix = layout.align().max(std::mem::size_of::<usize>());
    Some((
        Layout::from_size_align(layout.size().checked_add(prefix)?, layout.align()).ok()?,
        prefix,
    ))
}

// SAFETY: 每次 System 分配均额外保留对齐前缀；用户指针仍满足原 Layout。
// 释放和重分配恢复相同基址及总长度；epoch 头不属于用户可访问的内存范围。
unsafe impl GlobalAlloc for Metered {
    unsafe fn alloc(&self, layout: Layout) -> *mut u8 {
        let Some((actual, prefix)) = padded(layout) else {
            return std::ptr::null_mut();
        };
        // SAFETY: actual 来自有效 Layout，成功时可读写整个分配区。
        let base = unsafe { System.alloc(actual) };
        if base.is_null() {
            return base;
        }
        let epoch = METER
            .try_with(|meter| {
                let (epoch, used, peak) = meter.get();
                if epoch != 0 {
                    meter.set((epoch, used + layout.size(), peak.max(used + layout.size())));
                }
                epoch
            })
            .unwrap_or(0);
        // SAFETY: 前缀至少可容纳 usize，非对齐写避免假设小对齐分配的基址对齐。
        unsafe {
            (base as *mut usize).write_unaligned(epoch);
            base.add(prefix)
        }
    }

    unsafe fn dealloc(&self, pointer: *mut u8, layout: Layout) {
        let (actual, prefix) = padded(layout).expect("已分配对象必须能重建布局");
        // SAFETY: pointer 来自本分配器，前缀及头部仍在有效分配内。
        let base = unsafe { pointer.sub(prefix) };
        let owner = unsafe { (base as *const usize).read_unaligned() };
        let _ = METER.try_with(|meter| {
            let (epoch, used, peak) = meter.get();
            if owner != 0 && owner == epoch {
                meter.set((epoch, used - layout.size(), peak));
            }
        });
        // SAFETY: 基址和 actual 与对应 alloc 完全相同，且只释放一次。
        unsafe { System.dealloc(base, actual) };
    }

    unsafe fn realloc(&self, pointer: *mut u8, layout: Layout, size: usize) -> *mut u8 {
        let Ok(next) = Layout::from_size_align(size, layout.align()) else {
            return std::ptr::null_mut();
        };
        // SAFETY: 新旧布局有效；失败保留旧指针，成功复制双方有效长度后释放旧对象。
        unsafe {
            let replacement = self.alloc(next);
            if !replacement.is_null() {
                std::ptr::copy_nonoverlapping(pointer, replacement, layout.size().min(size));
                self.dealloc(pointer, layout);
            }
            replacement
        }
    }
}

fn measured<T>(action: impl FnOnce() -> T) -> (T, usize) {
    struct Reset;
    impl Drop for Reset {
        fn drop(&mut self) {
            METER.with(|meter| meter.set((0, 0, 0)));
        }
    }
    let _reset = Reset;
    METER.with(|meter| meter.set((EPOCH.fetch_add(1, Ordering::Relaxed), 0, 0)));
    let result = action();
    let peak = METER.with(|meter| meter.get().2);
    (result, peak)
}

#[test]
fn 节点相似度的小结果预算与节点数解耦() {
    use triviumdb::graph::analytics::{NodeSimilarityPair, build_workspace, node_similarity};
    use triviumdb::storage::memtable::MemTable;
    let mut mt = MemTable::<f32>::new(1);
    let ids = (1..=128).collect::<std::collections::BTreeSet<_>>();
    for &id in &ids {
        mt.insert_with_id(id, &[1.], Default::default()).unwrap();
    }
    let graph = build_workspace(&mt, &ids, None, 0, usize::MAX).unwrap();
    let bytes = size_of::<NodeSimilarityPair>();
    let (pairs, peak) = measured(|| node_similarity(&graph, 1, 0., 128 * 127 / 2, bytes).unwrap());
    assert_eq!(
        pairs.pairs(),
        &[NodeSimilarityPair {
            left: 1,
            right: 2,
            similarity: 0.
        }]
    );
    assert!(
        peak < ids.len() * size_of::<u64>(),
        "工作区不应复制整份节点编号，峰值 {peak}"
    );
    assert!(node_similarity(&graph, 1, 0., usize::MAX, bytes - 1).is_err());
}

#[test]
fn 有序小分页在游标上跳过不合格记录且查询峰值小于一份候选目录() {
    use triviumdb::query::{tql_executor::execute_tql, tql_parser::parse_tql};
    use triviumdb::storage::memtable::MemTable;
    let mut mt = MemTable::<f32>::new(1);
    mt.set_auto_build_quiver(false);
    const N: u64 = 16_384;
    for id in 1..=N {
        mt.insert_with_id(id, &[1.], serde_json::json!({"x":id,"keep":id % 3 == 1}))
            .unwrap();
    }
    mt.register_ordered_property_index("x");
    let query = parse_tql("FIND {keep:true} RETURN _ ORDER BY _.x DESC LIMIT 1 OFFSET 1").unwrap();
    let (rows, peak) = measured(|| execute_tql(&query, &mt).unwrap());
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["_"].id, 16_381);
    assert!(peak < N as usize * size_of::<u64>(), "查询分配峰值 {peak}");
}

#[test]
fn 数值索引过滤小候选集时峰值小于一份高频倒排表() {
    use serde_json::json;
    use triviumdb::query::{tql_executor::execute_tql, tql_parser::parse_tql};
    use triviumdb::storage::memtable::MemTable;

    const N: u64 = 32_768;
    const CANDIDATES: u64 = 32;
    let mut mt = MemTable::<f32>::new(1);
    mt.set_auto_build_quiver(false);
    for id in 1..=N {
        let rank = match (id <= CANDIDATES, id % 4) {
            (true, 0) => json!(2),
            (true, 1) => json!(1.0),
            _ => json!(1),
        };
        mt.insert_with_id(id, &[1.], json!({"seed":id <= CANDIDATES, "rank":rank}))
            .unwrap();
    }
    mt.register_property_index("seed");
    mt.register_property_index("rank");
    let source = "FIND {seed:true} AS n WITH n WHERE n.rank == 1 RETURN n ORDER BY n.id";
    let query = parse_tql(source).unwrap();
    let profile = parse_tql(&format!("EXPLAIN ANALYZE {source}")).unwrap();
    let expected: Vec<_> = (1..=CANDIDATES).filter(|id| id % 4 != 0).collect();
    let check = |mt: &MemTable<f32>| {
        let (rows, peak) = measured(|| execute_tql(&query, mt).unwrap());
        assert_eq!(
            rows.iter().map(|row| row["n"].id).collect::<Vec<_>>(),
            expected
        );
        // 候选集外的每个节点都在整数 1 的倒排表内。
        assert!(
            peak < (N - CANDIDATES) as usize * size_of::<u64>(),
            "查询分配峰值 {peak}"
        );
        let plan = execute_tql(&profile, mt).unwrap();
        let stages = plan[0]["plan"].payload["pipeline_stage_actuals"]
            .as_array()
            .unwrap();
        let filter = stages
            .iter()
            .find(|stage| stage["operator"] == "tql_numeric_index_filter")
            .expect("查询应执行数值索引过滤");
        assert_eq!(filter["input_rows"], CANDIDATES);
        assert_eq!(filter["actual_rows"], expected.len());
    };
    check(&mt);
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("numeric.tdb");
    let path = path.to_str().unwrap();
    use triviumdb::storage::file_format::{load, save};
    save(&mut mt, path, StorageMode::Mmap).unwrap();
    drop(mt);
    let mapped = load(
        path,
        StorageMode::Mmap,
        false,
        false,
        triviumdb::database::MissingIndexPolicy::Fallback,
        true,
    )
    .unwrap();
    assert_eq!(
        mapped.property_indexes().mapped_posting_entries(),
        2 * N as usize
    );
    check(&mapped);
}

#[test]
fn 三元字符索引按字符上限准入且拒绝长值时分配有界() {
    use triviumdb::index::property::PropertyIndexRegistry;
    let mut registry = PropertyIndexRegistry::default();
    // 4,098 个字符恰好有 4,096 个三元组，UTF-8 字节数不参与计数。
    let accepted = serde_json::json!({"s":"甲".repeat(4098)});
    registry.register_ngram("s", [(1, &accepted)]).unwrap();
    assert_eq!(registry.ngram_lookup("s", "甲甲甲").unwrap(), Some(vec![1]));
    let rejected = "乙".repeat(100_000);
    let (error, peak) = measured(|| registry.ngram_lookup("s", &rejected).unwrap_err());
    assert_eq!(error.code(), "TDB_INVALID_INPUT");
    assert!(peak < rejected.len(), "拒绝输入时的分配峰值 {peak}");
}

fn sample(path: &str, mode: StorageMode) -> Database<f32> {
    let mut db = Database::open_with_config(
        path,
        Config {
            dim: 2,
            storage_mode: mode,
            auto_build_quiver: false,
            payload_cache_bytes: 0,
            ..Default::default()
        },
    )
    .unwrap();
    for id in 1..=20 {
        db.insert_with_id(
            id,
            &[1., 0.],
            serde_json::json!({"id":id,"blob":"x".repeat(2048)}),
        )
        .unwrap();
    }
    for source in 1..=20 {
        for target in 1..=20 {
            db.link(source, target, "rel", 1.).unwrap();
        }
    }
    db
}

fn rejected<T: std::fmt::Debug>(result: triviumdb::Result<T>, limit: usize) {
    match result.unwrap_err().underlying() {
        TriviumError::CapacityReservationRejected {
            estimated_bytes,
            current_bytes,
            memory_limit,
            ..
        } => {
            assert_eq!(*memory_limit, limit);
            assert!(current_bytes.saturating_add(*estimated_bytes) > limit);
        }
        error => panic!("实例工作区应在分配前拒绝，实际为 {error:?}"),
    }
}

#[test]
fn 多变量快照和写匹配在复制前拒绝并限制实际分配峰值() {
    // 512 KiB 是实例查询上限；20×20 条匹配会重复快照 Payload 与整份邻接表。
    const LIMIT: usize = 512 * 1024;
    for mode in [StorageMode::Rom, StorageMode::Mmap] {
        let root = support::TestDir::new("tql_heap_admission");
        let mut db = sample(&root.file("data.tdb"), mode);
        db.set_memory_limit(LIMIT).unwrap();
        for query in [
            "MATCH (a)-[:rel]->(b) RETURN a,b",
            "MATCH (a)-[e:rel]->(b) RETURN a,b,e",
            "OPTIONAL MATCH (a)-[:rel]->(b) RETURN a,b",
        ] {
            let (result, peak) = measured(|| db.tql_values(query));
            rejected(result, LIMIT);
            assert!(
                peak <= LIMIT,
                "{mode:?}/{query}: 实际查询线程峰值 {peak} 超过 {LIMIT}"
            );
        }
        let (result, peak) = measured(|| db.tql_mut("MATCH (a)-[:rel]->(b) SET a.touched == true"));
        rejected(result, LIMIT);
        assert!(peak <= LIMIT, "写查询实际峰值 {peak} 超过 {LIMIT}");
        for id in 1..=20 {
            assert!(
                db.get_payload(id)
                    .unwrap()
                    .unwrap()
                    .get("touched")
                    .is_none()
            );
        }
        db.set_memory_limit(0).unwrap();
        let rows = db
            .tql_values("MATCH (a)-[:rel]->(b) RETURN COUNT(*) AS total")
            .unwrap();
        assert!(matches!(
            rows[0]["total"],
            triviumdb::query::tql_executor::TqlValue::Int(400)
        ));
        assert_eq!(
            db.tql_mut("MATCH (a)-[:rel]->(b) SET a.touched == true")
                .unwrap()
                .affected,
            20
        );
        db.close().unwrap();
        let mut reopened = Database::<f32>::open(&root.file("data.tdb"), 2).unwrap();
        for id in 1..=20 {
            assert_eq!(reopened.get_payload(id).unwrap().unwrap()["touched"], true);
        }
        reopened.close().unwrap();
    }
}

#[test]
fn 长字面量按投影行数计入内存准入() {
    let root = support::TestDir::new("return_literal_budget");
    let mut db = Database::<f32>::open(&root.file("query.tdb"), 1).unwrap();
    for id in 1..=20 {
        db.insert_with_id(id, &[1.], serde_json::json!({"k":1}))
            .unwrap();
    }
    let literal = "v".repeat(65536);
    let query = format!("FIND {{k:1}} RETURN \"{literal}\" AS value");
    db.set_memory_limit(1 << 20).unwrap();
    rejected(db.tql(&query), 1 << 20);
    db.set_memory_limit(0).unwrap();
    let rows = db.tql(&query).unwrap();
    assert_eq!(rows.len(), 20);
    for row in rows {
        assert!(
            matches!(&row["value"], triviumdb::query::tql_executor::TqlValue::String(value) if value == &literal)
        );
    }
    db.close().unwrap();
}

#[test]
fn 半精度精确评分对任意维度使用固定工作区() {
    use half::f16;
    use triviumdb::VectorType;
    for dim in [3, 65536] {
        let mut a = vec![f16::ZERO; dim];
        let mut b = a.clone();
        a[dim - 1] = f16::MAX;
        b[dim - 1] = f16::MIN;
        let (score, peak) = measured(|| f16::similarity(&a, &b));
        assert_eq!(score, -1.);
        assert_eq!(peak, 0);
        let mut mt = triviumdb::storage::memtable::MemTable::<f16>::new(dim);
        mt.set_auto_build_quiver(false);
        mt.insert_with_id(1, &a, serde_json::json!({})).unwrap();
        mt.insert_with_id(2, &b, serde_json::json!({})).unwrap();
        let hits = triviumdb::index::exact::search(&mt, &a, 2).unwrap();
        assert_eq!(
            hits.iter().map(|h| (h.id, h.score)).collect::<Vec<_>>(),
            [(1, 1.), (2, -1.)]
        );
        b[dim - 1] = f16::ZERO;
        assert_eq!(f16::similarity(&a, &b), 0.);
    }
}

#[test]
fn 位图组合的峰值按唯一候选而非重复倒排项增长() {
    use triviumdb::query::planner::plan_filter;
    use triviumdb::{Filter, storage::memtable::MemTable};
    let mut mt = MemTable::<f32>::new(1);
    mt.set_auto_build_quiver(false);
    const N: u64 = 1024;
    for id in 1..=N {
        mt.insert_with_id(id, &[1.], serde_json::json!({"flag":id % 2 == 0}))
            .unwrap();
    }
    mt.register_bitmap_property_index("flag");
    let repeated = vec![serde_json::json!(true); 64];
    for (filter, parity) in [
        (Filter::In("flag".into(), repeated.clone()), 0),
        (Filter::Nin("flag".into(), repeated), 1),
        (
            Filter::Or(vec![Filter::Eq("flag".into(), true.into()); 64]),
            0,
        ),
    ] {
        let (plan, peak) = measured(|| plan_filter(&filter, &mt));
        assert_eq!(
            plan.candidates,
            (1..=N).filter(|id| id % 2 == parity).collect::<Vec<_>>()
        );
        assert!(
            peak < (N as usize) * size_of::<u64>() * 4,
            "位图规划峰值 {peak}"
        );
    }
    let values = vec!["true"; 64].join(",");
    let query = triviumdb::query::tql_parser::parse_tql(&format!(
        "FIND {{flag:{{$in:[{values}]}}}} RETURN _.id AS id LIMIT 1"
    ))
    .unwrap();
    let (rows, peak) =
        measured(|| triviumdb::query::tql_executor::execute_tql_values(&query, &mt).unwrap());
    assert_eq!(rows.len(), 1);
    assert!(matches!(
        rows[0]["id"],
        triviumdb::query::tql_executor::TqlValue::Int(2)
    ));
    assert!(
        peak < N as usize * size_of::<u64>() * 4,
        "位图分页峰值 {peak}"
    );
}

#[test]
fn 有序范围解释与执行共享候选页预算() {
    use triviumdb::query::tql_executor::TqlValue;
    let dir = support::TestDir::new("ordered_page");
    let mut db = Database::<f32>::open(&dir.file("data.tdb"), 1).unwrap();
    let mut tx = triviumdb::database::TxBuilder::new();
    for id in 1..=2048 {
        tx.insert_with_id(id, &[1.], serde_json::json!({"x":2048-id}));
    }
    db.commit_tx(tx).unwrap();
    db.create_ordered_index("x").unwrap();
    db.set_memory_limit(db.estimated_memory() + 6000).unwrap();
    // 只解释访问计划，排除投影结果本身的内存开销。1024 个 ID 至少需要 8192 字节。
    let range = "FIND {x:{$gte:0}} RETURN _.id AS id LIMIT";
    assert_eq!(
        db.tql_values(&format!("EXPLAIN {range} 1024"))
            .unwrap_err()
            .code(),
        "TDB_CAPACITY_RESERVATION_REJECTED"
    );
    // 最小 ID 位于索引末尾。拒绝大页后仍可读取完整的小页。
    let small = db.tql_values(&format!("{range} 1")).unwrap();
    assert_eq!(small.len(), 1);
    assert!(matches!(small[0]["id"], TqlValue::Int(1)));
    db.set_memory_limit(0).unwrap();
    db.close().unwrap();
}

#[test]
fn 位图交集小分页和子串全集分别按实际结果准入() {
    use triviumdb::query::tql_executor::TqlValue;
    let dir = support::TestDir::new("bitmap_and_substring");
    let mut db = Database::<f32>::open_with_config(
        &dir.file("data.tdb"),
        Config {
            dim: 1,
            payload_cache_bytes: 0,
            ..Default::default()
        },
    )
    .unwrap();
    const N: u64 = 2048;
    let mut tx = triviumdb::database::TxBuilder::new();
    for id in 1..=N {
        tx.insert_with_id(id, &[1.], serde_json::json!({"a":1,"b":2,"s":"alphabet"}));
    }
    db.commit_tx(tx).unwrap();
    db.create_bitmap_index("a").unwrap();
    db.create_bitmap_index("b").unwrap();
    db.create_ngram_index("s").unwrap();
    db.set_memory_limit(db.estimated_memory() + 6000).unwrap();
    let (page, peak) = measured(|| {
        db.tql_values("FIND {$and:[{a:1},{b:2}]} RETURN _.id AS id LIMIT 1")
            .unwrap()
    });
    assert_eq!(page.len(), 1);
    assert!(matches!(page[0]["id"], TqlValue::Int(1)));
    assert!(
        peak < N as usize * size_of::<u64>(),
        "查询峰值 {peak} 字节超过整份候选数组"
    );
    assert_eq!(
        db.substring_lookup("s", "alpha", N as usize)
            .unwrap_err()
            .code(),
        "TDB_CAPACITY_RESERVATION_REJECTED"
    );
    db.set_memory_limit(0).unwrap();
    assert_eq!(
        db.substring_lookup("s", "alpha", N as usize).unwrap(),
        (1..=N).collect::<Vec<_>>()
    );
}

#[test]
fn 映射哈希索引按字段枚举定义() {
    use triviumdb::index::property::{PropertyIndexKind, load_sidecar, save_sidecar};
    use triviumdb::storage::memtable::MemTable;
    let dir = support::TestDir::new("mapped_catalog");
    let mut mt = MemTable::<f32>::new(1);
    const N: usize = 2048;
    for id in 1..=N as u64 {
        mt.insert_with_id(id, &[1.], serde_json::json!({"kind":id}))
            .unwrap();
    }
    mt.register_property_index("kind");
    let path = dir.file("data.tdb");
    std::fs::write(&path, b"data").unwrap();
    save_sidecar(mt.property_indexes(), &path, N, (0, 0)).unwrap();
    let mapped = load_sidecar(&path, N, true, (0, 0)).unwrap().unwrap();
    let (defs, peak) = measured(|| mapped.index_definitions());
    assert_eq!(
        defs,
        vec![(PropertyIndexKind::Hash, vec!["kind".to_owned()])]
    );
    assert!(peak < N * size_of::<usize>(), "目录枚举峰值 {peak} 字节");
}

#[test]
fn 分层图的全路径聚合按遍历深度持有工作区() {
    use triviumdb::query::{
        tql_executor::{TqlValue, execute_tql_values},
        tql_parser::parse_tql,
    };
    use triviumdb::storage::memtable::MemTable;
    let mut mt = MemTable::<f32>::new(1);
    mt.set_auto_build_quiver(false);
    // 十二层二选一产生 4096 条等权路径，单条路径只访问十四个节点。
    for id in 1..=26 {
        mt.insert_with_id(id, &[1.], serde_json::Value::Null)
            .unwrap();
    }
    let mut previous = vec![1];
    for layer in 0..=12 {
        let next = if layer == 12 {
            vec![26]
        } else {
            vec![2 * layer + 2, 2 * layer + 3]
        };
        for &a in &previous {
            for &b in &next {
                mt.link(a, b, "跳".into(), 1.).unwrap();
            }
        }
        previous = next;
    }
    let query = parse_tql("MATCH (s {id:1}) WITH s ALL_PATHS s TO [26] DEPTH 13 PATHS 4096 AGGREGATE sum_product AS r WITH r RETURN path_count(r) AS n,path_strength(r) AS score,path(r) AS p").unwrap();
    let (rows, peak) = measured(|| execute_tql_values(&query, &mt).unwrap());
    assert_eq!(rows.len(), 1);
    assert!(matches!(rows[0]["n"], TqlValue::Int(4096)));
    assert!(matches!(rows[0]["score"], TqlValue::Float(4096.0)));
    assert!(
        matches!(&rows[0]["p"], TqlValue::Path(p) if p == &[1,2,4,6,8,10,12,14,16,18,20,22,24,26])
    );
    assert!(peak < 4096 * size_of::<Vec<u64>>(), "流式聚合峰值 {peak}");
}

#[test]
fn 稠密图匿名和具名匹配计数的分配与行数无关() {
    use triviumdb::query::{
        tql_executor::{TqlValue, execute_tql_values},
        tql_parser::parse_tql,
    };
    use triviumdb::storage::memtable::MemTable;
    // 64×64 条单跳物理边在匿名与具名两种匹配入口都只产出一个计数。
    let mut dense = MemTable::<f32>::new(1);
    dense.set_auto_build_quiver(false);
    for id in 1..=64 {
        dense
            .insert_with_id(id, &[1.], serde_json::Value::Null)
            .unwrap();
    }
    for a in 1..=64 {
        for b in 1..=64 {
            dense.link(a, b, "k".into(), 1.).unwrap();
        }
    }
    for edge in [":k", "e:k"] {
        let query = parse_tql(&format!("MATCH (a)-[{edge}]->(b) RETURN COUNT(*) AS n")).unwrap();
        let (rows, peak) = measured(|| execute_tql_values(&query, &dense).unwrap());
        assert_eq!(rows.len(), 1);
        assert!(matches!(rows[0]["n"], TqlValue::Int(4096)));
        assert!(peak < 4096 * size_of::<usize>(), "计数峰值 {edge} {peak}");
    }
}

#[test]
fn 批量建边在复制每行标签前检查写计划预算() {
    use triviumdb::query::{
        tql_ast::TqlStatement,
        tql_executor::{MutationOp, TqlLimits, execute_tql_mutation_with_limits},
        tql_parser::parse_tql_statement,
    };
    use triviumdb::storage::memtable::MemTable;
    let mut mt = MemTable::<f32>::new(1);
    for id in 1..=24 {
        mt.insert_with_id(id, &[1.], serde_json::json!({})).unwrap();
    }
    let plan = |label: &str, memory_limit| {
        let stmt = parse_tql_statement(&format!("MATCH (a) CREATE (a)-[:{label}]->(a)")).unwrap();
        let TqlStatement::Mutation(mutation) = stmt else {
            panic!("需要写语句")
        };
        execute_tql_mutation_with_limits(
            &mutation,
            &mt,
            TqlLimits {
                memory_limit,
                ..Default::default()
            },
        )
    };
    let long = "k".repeat(8192);
    for (label, budget) in [("k", 128 * 1024), (&*long, 512 * 1024)] {
        let ops = plan(label, budget).unwrap();
        let mut ids = ops
            .iter()
            .map(|op| match op {
                MutationOp::LinkEdge {
                    src_id: src,
                    dst_id: dst,
                    label: actual,
                    ..
                } => {
                    assert_eq!(src, dst);
                    assert_eq!(actual, label);
                    *src
                }
                _ => panic!("只应生成指向自身的边"),
            })
            .collect::<Vec<_>>();
        ids.sort_unstable();
        assert_eq!(ids, (1..=24).collect::<Vec<_>>());
    }
    let error = plan(&long, 128 * 1024).unwrap_err();
    assert!(
        matches!(error.underlying(), TriviumError::ResourceBudgetExceeded {
        resource: "query_memory_bytes", requested, used, limit
    } if *requested >= long.len() && *used + *requested > *limit),
        "{error:?}"
    );
}

#[test]
fn 关键词目录覆盖存活分配并在清空时归还桶数组() {
    let mut index = triviumdb::index::text::TextIndex::new();
    measured(|| {
        for word in 0..64 {
            index.add_keyword(1, &format!("term{word}")).unwrap();
        }
        let live = METER.with(|meter| meter.get().1);
        assert!(live > 0);
        assert!(index.estimated_memory_bytes() >= live);
        index.clear();
        assert_eq!(METER.with(|meter| meter.get().1), 0);
        assert_eq!(index.estimated_memory_bytes(), 0);
    });
}

#[test]
fn 复合范围单页的分配峰值小于一份完整候选目录() {
    use triviumdb::filter::Filter;
    use triviumdb::query::planner::plan_filter_with_limit;
    use triviumdb::storage::memtable::MemTable;
    let mut mt = MemTable::<f32>::new(1);
    mt.set_auto_build_quiver(false);
    const N: u64 = 4096;
    for id in 1..=N {
        mt.insert_with_id(id, &[1.], serde_json::json!({"tenant":"t","v":N-id}))
            .unwrap();
    }
    mt.register_composite_property_index(&["tenant".into(), "v".into()]);
    let filter = Filter::And(vec![
        Filter::Eq("tenant".into(), "t".into()),
        Filter::Gte("v".into(), 0.),
    ]);
    let (plan, peak) = measured(|| plan_filter_with_limit(&filter, Some(1), &mt));
    assert_eq!(plan.candidates, [1]);
    assert!(peak < N as usize * size_of::<u64>(), "候选分配峰值 {peak}");
}
