//! 宿主提交有效版本的片段 ID，内核在候选边界内精确评分。
use super::support::TestDir;
use serde::Deserialize;
use serde_json::json;
use triviumdb::database::{AccessMode, Config, DatabaseReader, DatabaseWriter, StorageMode};
use triviumdb::{
    CandidateGroup, CandidateHit, CandidateSearchConfig, Database, GroupedCandidateHit,
    ResourceRuntime, TriviumError,
};

#[derive(Deserialize)]
struct Example {
    nodes: Vec<ExampleNode>,
    query: Vec<f32>,
    ids: Vec<u64>,
    groups: Vec<CandidateGroup>,
    expected: Vec<CandidateHit>,
    expected_groups: Vec<GroupedCandidateHit>,
}

#[derive(Deserialize)]
struct ExampleNode {
    id: u64,
    vector: Vec<f32>,
}

#[test]
fn 候选边界分组胜者与只读重开遵守三端共享契约() {
    let case: Example = serde_json::from_str(include_str!("../contracts/candidates.json")).unwrap();
    let defaults = CandidateSearchConfig::default();
    for mode in [StorageMode::Rom, StorageMode::Mmap] {
        let root = TestDir::new("candidate-reopen");
        let path = root.file("memory.tdb");
        let config = Config {
            dim: 2,
            storage_mode: mode,
            auto_build_quiver: false,
            payload_cache_bytes: 0,
            payload_cache_entry_bytes: 0,
            ..Default::default()
        };
        let mut writer = DatabaseWriter::<f32>::open_with_config(&path, config).unwrap();
        for node in &case.nodes {
            writer
                .insert_with_id(node.id, &node.vector, json!({"片段":node.id}))
                .unwrap();
        }
        writer
            .insert_with_id(999, &case.query, json!({"历史版本":true}))
            .unwrap();
        writer.delete(999).unwrap();
        assert_eq!(
            writer
                .search_candidates(&case.query, &case.ids, &defaults)
                .unwrap(),
            case.expected
        );
        assert_eq!(
            writer
                .search_grouped_candidates(&case.query, &case.groups, &defaults)
                .unwrap(),
            case.expected_groups
        );
        writer.close().unwrap();
        let mut reader = DatabaseReader::<f32>::open_with_config(
            &path,
            Config {
                access_mode: AccessMode::ReadOnly,
                ..config
            },
        )
        .unwrap();
        let before = reader.payload_memory_stats().payload_lookups;
        let mut ids = case.ids.clone();
        let mut groups = case.groups.clone();
        for _ in 0..2 {
            for k in [1, 2, 3, usize::MAX] {
                let options = CandidateSearchConfig {
                    top_k: k,
                    ..defaults
                };
                assert_eq!(
                    reader
                        .search_candidates(&case.query, &ids, &options)
                        .unwrap(),
                    case.expected[..k.min(case.expected.len())]
                );
                assert_eq!(
                    reader
                        .search_grouped_candidates(&case.query, &groups, &options)
                        .unwrap(),
                    case.expected_groups[..k.min(case.expected_groups.len())]
                );
            }
            ids.reverse();
            groups.reverse();
            for group in &mut groups {
                group.ids.reverse();
            }
        }
        let options = CandidateSearchConfig {
            min_score: Some(0.6),
            ..defaults
        };
        assert_eq!(
            reader
                .search_candidates(&case.query, &ids, &options)
                .unwrap(),
            case.expected[..1]
        );
        assert_eq!(
            reader
                .search_grouped_candidates(&case.query, &groups, &options)
                .unwrap(),
            case.expected_groups[..3]
        );
        assert_eq!(reader.payload_memory_stats().payload_lookups, before);
        reader.close().unwrap();
        assert!(matches!(
            reader.search_candidates(&case.query, &[], &defaults),
            Err(TriviumError::DatabaseClosed)
        ));
        assert!(matches!(
            reader.search_grouped_candidates(&case.query, &[], &defaults),
            Err(TriviumError::DatabaseClosed)
        ));
    }
}

#[test]
fn 分组精排保留完整指纹位及高位分组键() {
    let root = TestDir::new("candidate-hamming");
    let mut db = Database::<u64>::open(&root.file("bits.tdb"), 2).unwrap();
    let query = [u64::MAX, 0];
    db.insert_with_id(1, &[u64::MAX - 1, 0], json!(null))
        .unwrap();
    db.insert_with_id(2, &query, json!(null)).unwrap();
    let cfg = CandidateSearchConfig {
        min_score: Some(127.),
        ..Default::default()
    };
    let groups = [
        CandidateGroup {
            group_id: u64::MAX,
            ids: vec![1, 2],
        },
        CandidateGroup {
            group_id: 0,
            ids: vec![1],
        },
    ];
    assert_eq!(
        db.search_grouped_candidates(&query, &groups, &cfg).unwrap(),
        [
            GroupedCandidateHit {
                group_id: u64::MAX,
                node_id: 2,
                score: 128.
            },
            GroupedCandidateHit {
                group_id: 0,
                node_id: 1,
                score: 127.
            },
        ]
    );
}

#[test]
fn 原始引用与组数分别准入且工作区失败可重试() {
    let root = TestDir::new("candidate-budget");
    let runtime = ResourceRuntime::new(Default::default()).unwrap();
    let mut db = Database::<f32>::open_with_runtime(
        &root.file("budget.tdb"),
        Config {
            dim: 2,
            auto_build_quiver: false,
            ..Default::default()
        },
        runtime.clone(),
    )
    .unwrap();
    let query = [1., 0.];
    db.insert_with_id(1, &query, json!({})).unwrap();
    let cfg = CandidateSearchConfig {
        max_candidates: 2,
        ..Default::default()
    };
    let group = |ids: &[u64]| CandidateGroup {
        group_id: 1,
        ids: ids.to_vec(),
    };
    let groups = [group(&[1, 1]), group(&[1])];
    for (error, key) in [
        (
            db.search_candidates(&query, &[1, 1, 1], &cfg).unwrap_err(),
            "candidate_references",
        ),
        (
            db.search_grouped_candidates(&query, &groups, &cfg)
                .unwrap_err(),
            "candidate_references",
        ),
        (
            db.search_grouped_candidates(&query, &[group(&[]), group(&[]), group(&[])], &cfg)
                .unwrap_err(),
            "candidate_groups",
        ),
    ] {
        assert!(matches!(error, TriviumError::ResourceBudgetExceeded {
            resource, requested:3, used:0, limit:2
        } if resource == key));
    }
    for bad in [
        CandidateSearchConfig { top_k: 0, ..cfg },
        CandidateSearchConfig {
            min_score: Some(f32::INFINITY),
            ..cfg
        },
        CandidateSearchConfig {
            max_candidates: 0,
            ..cfg
        },
    ] {
        assert_eq!(
            db.search_candidates(&query, &[], &bad).unwrap_err().code(),
            "TDB_INVALID_INPUT"
        );
        assert_eq!(
            db.search_grouped_candidates(&query, &[], &bad)
                .unwrap_err()
                .code(),
            "TDB_INVALID_INPUT"
        );
    }
    assert_eq!(
        db.search_candidates(&query, &[0], &cfg).unwrap_err().code(),
        "TDB_INVALID_INPUT"
    );
    assert_eq!(
        db.search_grouped_candidates(&query, &[group(&[0])], &cfg)
            .unwrap_err()
            .code(),
        "TDB_INVALID_INPUT"
    );
    assert_eq!(
        db.search_candidates(&query[..1], &[], &cfg)
            .unwrap_err()
            .code(),
        "TDB_DIMENSION_MISMATCH"
    );
    assert!(
        db.search_grouped_candidates(&query, &[group(&[])], &cfg)
            .unwrap()
            .is_empty()
    );
    let cfg = CandidateSearchConfig::default();
    db.set_memory_limit(db.estimated_memory()).unwrap();
    for error in [
        db.search_candidates(&query, &[1, 1, 1], &cfg).unwrap_err(),
        db.search_grouped_candidates(&query, &groups, &cfg)
            .unwrap_err(),
    ] {
        assert_eq!(error.code(), "TDB_CAPACITY_RESERVATION_REJECTED");
    }
    assert_eq!(runtime.stats().reserved_workspace_bytes, 0);
    db.set_memory_limit(0).unwrap();
    assert_eq!(
        db.search_grouped_candidates(&query, &groups, &cfg).unwrap(),
        [GroupedCandidateHit {
            group_id: 1,
            node_id: 1,
            score: 1.
        }]
    );
    assert_eq!(runtime.stats().reserved_workspace_bytes, 0);
}
