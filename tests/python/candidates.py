"""安装 wheel 的指定候选检索、分组及转换边界。"""

from array import array
import json
import math
from pathlib import Path

import triviumdb
from retrieval_fields import invalid


def check_hits(actual, expected):
    assert type(actual) is list and len(actual) == len(expected), (actual, expected)
    for hit, row in zip(actual, expected):
        assert type(hit) is dict and hit.keys() == row.keys(), (hit, row)
        for field, value in row.items():
            if field == "score":
                assert type(hit[field]) is float and math.isclose(hit[field], value, abs_tol=1e-6), (hit, row)
            else:
                assert type(hit[field]) is int and hit[field] == value, (hit, row)


def check_budget(action, resource, requested, limit):
    try:
        action()
    except triviumdb.ResourceBudgetError as error:
        assert error.code == "QueueFull" and error.write is None
        assert error.details == {"resource": resource, "requested": requested, "used": 0, "limit": limit}
    else:
        raise AssertionError(f"候选预算超限必须拒绝 {resource}")


def check_conversion(db, query):
    for method in (db.search_candidates, db.search_grouped_candidates):
        for name, value in (("top_k", 0), ("top_k", True), ("max_candidates", 0), ("max_candidates", 1.5),
                            ("min_score", False), ("min_score", "1"), ("min_score", math.nan),
                            ("min_score", math.inf), ("min_score", -math.inf), ("min_score", 1e100)):
            invalid(lambda: method(query, [], **{name: value}), name)
        invalid(lambda: method([1, "x"], []), "/query_vector/1")
    for value in (0, True, -1, 2**64, "1", 1.5):
        invalid(lambda: db.search_candidates(query, [1, value]), "/ids/1")
    invalid(lambda: db.search_candidates(query, "1"), "ids")
    for group, path in (
        (1, "/groups/0"),
        ({"ids": [1]}, "/groups/0/group_id"),
        ({"group_id": 1}, "/groups/0/ids"),
        ({"group_id": False, "ids": []}, "/groups/0/group_id"),
        ({"group_id": 2**64, "ids": []}, "/groups/0/group_id"),
        ({"group_id": 0, "ids": {1}}, "/groups/0/ids"),
        ({"group_id": 0, "ids": [0]}, "/groups/0/ids/0"),
        ({"group_id": 0, "ids": [], "a/b~": 1}, "/groups/0/a~1b~0"),
    ):
        invalid(lambda: db.search_grouped_candidates(query, [group]), path)

    class Unreadable:
        def __index__(self):
            raise AssertionError("超额候选不得继续转换")

    # 内建序列可在转换首项前拒绝，重复引用、重复组和空组都计入原始预算。
    check_budget(lambda: db.search_candidates(query, [Unreadable(), 1, 1], max_candidates=1),
                 "candidate_references", 3, 1)
    groups = [{"group_id": 0, "ids": [1, 1]}, {"group_id": 0, "ids": [1]}]
    check_budget(lambda: db.search_grouped_candidates(query, groups, max_candidates=2),
                 "candidate_references", 3, 2)
    check_budget(lambda: db.search_grouped_candidates(query, [{"group_id": 0, "ids": []}] * 2, max_candidates=1),
                 "candidate_groups", 2, 1)

    class Sequence:
        def __len__(self):
            return 1 << 61

        def __getitem__(self, index):
            return (1, Unreadable())[index]

    check_budget(lambda: db.search_candidates(query, Sequence(), max_candidates=1),
                 "candidate_references", 2, 1)

    class Append:
        def __index__(self):
            growing.append(Unreadable())
            return 1

    growing = [Append()]
    check_budget(lambda: db.search_candidates(query, growing, max_candidates=1),
                 "candidate_references", 2, 1)

    context = triviumdb.RequestContext("候选检索取消")

    class Cancel:
        def __index__(self):
            context.cancel()
            return 1

    try:
        with context:
            db.search_candidates(query, [Cancel(), Unreadable()])
    except triviumdb.TriviumDBError as error:
        assert error.code == "TDB_QUERY_CANCELLED" and error.write is None
    else:
        raise AssertionError("候选转换中取消请求后必须停止")


def run_candidates(root):
    fixture = Path(__file__).parents[1] / "contracts" / "candidates.json"
    case = json.loads(fixture.read_text(encoding="utf-8"))
    ids, groups = case["ids"], case["groups"]
    references = sum(len(group["ids"]) for group in groups)
    for dtype in ("f32", "f16"):
        query = memoryview(array("f", case["query"])) if dtype == "f32" else tuple(case["query"])
        path = str(Path(root) / f"candidates-{dtype}.tdb")
        with triviumdb.TriviumDB(path, dim=2, dtype=dtype, auto_build_quiver=False) as db:
            for node in case["nodes"]:
                db.insert_with_id(node["id"], node["vector"], {"name": "不应返回的正文"})
            check_hits(db.search_candidates(query, tuple(ids)), case["expected"])
            check_hits(db.search_grouped_candidates(query, groups), case["expected_groups"])
            source = f"CANDIDATES {{vector:{case['query']},ids:{ids}}} RETURN *"
            check_hits([row.row for row in db.tql(source)], case["expected"])
            check_hits(db.search_candidates(query, ids, min_score=0, max_candidates=len(ids)), case["expected"][:2])
            check_hits(db.search_grouped_candidates(query, groups, 1, 1.0, references), case["expected_groups"][:1])
            assert db.search_candidates(query, []) == []
            assert db.search_grouped_candidates(query, []) == []
            check_conversion(db, query)

    node_id, group_id = 2**63 + 1, 2**64 - 1
    query = memoryview(array("Q", [2**63 + 1, 0]))
    with triviumdb.TriviumDB(str(Path(root) / "candidates-bits.tdb"), dim=2, dtype="u64") as db:
        db.insert_with_id(node_id, [2**63 + 1, 0], {})
        db.insert_with_id(2, [2**63, 0], {})
        check_hits(db.search_candidates(query, [2, node_id], min_score=128),
                   [{"node_id": node_id, "score": 128}])
        check_hits(db.search_grouped_candidates(query, [{"group_id": group_id, "ids": (2, node_id)}]),
                   [{"group_id": group_id, "node_id": node_id, "score": 128}])
        prepared = db.prepare_tql(
            "CANDIDATES {vector:[$bits,0],groups:[{group_id:$group,ids:[2,$node]}]} RETURN *"
        )
        rows = db.execute_prepared_tql(prepared, {"bits": 2**63 + 1, "group": group_id, "node": node_id})
        check_hits([row.row for row in rows], [{"group_id": group_id, "node_id": node_id, "score": 128}])
