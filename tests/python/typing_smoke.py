from typing import TYPE_CHECKING, Any
from triviumdb import ResourceRuntime, restore_snapshot, verify_snapshot, SearchHit, Transaction, TriviumDB

if TYPE_CHECKING:
    from triviumdb import EdgeDirection

direction: "EdgeDirection" = "both"
runtime = ResourceRuntime(memory_limit_mb=64, max_threads=2, max_active_tasks=4)
stats: dict[str, Any] = runtime.stats()
db = TriviumDB("typing.tdb", dim=2, dtype="f32", access_mode="read_write",
               memory_limit_mb=8, runtime=runtime)
hits: list[SearchHit] = db.search_advanced(
    [1.0, 0.0],
    max_edges_per_node=10,
    min_edge_weight=0.25,
    edge_direction=direction,
    exact=True,
)
exact_hits: list[SearchHit] = db.search([1.0, 0.0], exact=True)
exact_batch: list[list[SearchHit]] = db.search_batch([[1.0, 0.0]], exact=True)
packed_hits: list[list[SearchHit]] = db.search_batch(memoryview(bytes(8)).cast("f", (1, 2)))
candidate_scores: list[float] = [
    hit["score"] for hit in db.search_candidates(memoryview(bytes(8)).cast("f"), [1, 2])
]
group_nodes: dict[int, int] = {
    hit["group_id"]: hit["node_id"]
    for hit in db.search_grouped_candidates([1.0, 0.0], [{"group_id": 0, "ids": (1, 2)}])
}
transaction: Transaction = db.transaction()
transaction.rollback()
state: dict[str, Any] = db.shutdown_status()
instance: dict[str, Any] = db.instance_stats()
manifest: dict[str, Any] = db.create_snapshot("typing-snapshot", "typing-generation")
verified: dict[str, Any] = verify_snapshot("typing-snapshot", runtime)
restored: dict[str, Any] = restore_snapshot("typing-snapshot", "typing-restored", runtime)
closed: bool = db.close_timeout(1000)
db.close()
