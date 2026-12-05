# 未发布变更

**中文** | [**English**](#english)

---

## 中文说明

本页记录 0.9.4 之后的开发变更。当前正式版的功能、兼容性与升级步骤见 [0.9.4 双语发布说明](0.9.4.md)。

- 带 N-gram 索引的写入在追加 WAL 前检查索引增长，批量事务计入中间值。子串查询为倒排游标和结果分配预留内存。TQL 位图交集按页读取候选，mmap 哈希索引按字段枚举定义。
- Rust 紧凑可达性遍历通过 `truncated` 标记预算内的部分结果，小前沿按实际执行的分块预留位图。图分析在构建工作区时校验成员是否存在，调和中心性保留极长路径仍可表示的倒数。
- Rust 搜索 Hook 提供非有限分数时返回 `TDB_HOOK_EXECUTION`。直接调用 `TextIndex::search_bm25` 现在返回 `Result`，可用 `?` 传播无效评分参数。

- Server 启动遇到旧磁盘格式时，在首条错误诊断中给出 `TDB_MIGRATION_REQUIRED`、来源与目标格式、迁移入口及切换数据库路径的步骤。JSON 日志保留机器可读的格式字段。使用 0.8.9 数据卷的部署可按[迁移指南](../migration.md#构建与执行)完成一次性升级。
- CLI 的默认图 JSONL 导入会整批拒绝带命名图身份的边并报告行号。文档 JSON 请求按业务 Payload 检查持久化深度。文档检索升级热索引时保留旧缓存，直到新索引完成构建和候选选择。
- 文本索引估算计入哈希表桶与共享字符串的分配，清空时归还容量，重载时核对每篇文档的 BM25 词频总和。Rust 的 `TextIndex::add_text`、`add_keyword` 和 `planner::plan_match` 返回 `Result`，直接调用者可用 `?` 传播无效节点身份或图模式错误。
- 复合范围查询按 NodeId 选页并限制候选缓冲，深层前缀索引采用迭代遍历。最终搜索回调返回后仍执行分数阈值与 `top_k` 上限。

- TQL 的每个 `RANK` 独立应用查询向量、节点变量和 `TOP`。节点型 `COALESCE` 保留图遍历能力，匿名过滤使用当前投影。SA-PPR 按图子集和标签扩散，Leiden 按标签划分社区；`BETWEENNESS` 可直接计算子图中介中心性。`EXPLAIN` 统一报告精度与物化属性。
- 检索预处理 Hook 可在索引准备前终止请求、切换精确搜索或开启文本召回。召回后编辑的 Payload 在本次检索中保留，`min_score` 同时约束扩散与最终返回分数。扩散偏置和 FISTA 点积使用补偿求和。Rust 的 `dpp_greedy` 和 `nmf_analyze_query` 以 `Result` 报告形状错误，直接调用者可用 `?` 传播。
- 分批文档上传以 UUID 值识别重试。命名图 JSON 请求、检查点与 WAL 恢复统一支持 127 层元数据。Node Hook 保留方法接收者并允许观察型回调返回 `void`。HTTP 二进制向量请求接受媒体类型的大小写变体。
- Mmap 向量另存按映射文件身份决定完整写出或追加。底层 `VecPool::open` 校验精确的槽位数与字节长度，检查点发布前再次核对向量长度。Windows 使用写穿透重命名发布 WAL 替换和检查点标记，使用可写目录句柄确认目录项同步；析构时 WAL 写出或同步失败会记录阶段与原因。
- 固定混合检索的 `text_boost=0` 跳过文本召回并保留向量分数。全图和子图的中介中心性均按独立边计算平行最短路径。图扩展按每节点边数上限保留候选，标签传播按端点累计无向邻接权重。
- 删除带属性索引的节点前为 Payload 解码预留内存，基础内存统计计入预分配的槽位、标签和 ID 容器。等值索引查询迭代验证候选，规划器限制跨模态统计的取样与缓存。请求触发的 QuIVer 建图在快照、并行构建及发布前检查取消。
- Server 事务和批量导入按独立 Payload 接受最多 127 层 JSON 容器。单节点、邻居、边分页和路径响应在编码时执行 16 MiB 上限。
- Rust 底层 `cognitive::{dot, vec_add, vec_sub, mat_vec_mul}` 现在返回 `Result`。直接调用这些函数时用 `?` 传递错误；向量长度和矩阵形状不符会返回结构化错误。

---

## English

This page tracks development after 0.9.4. See the [0.9.4 release notes](0.9.4.md) for features, compatibility and upgrade instructions.

- Writes check N-gram index growth before appending to the WAL, including intermediate payloads in a transaction. Substring lookup reserves memory for posting cursors and result IDs. TQL streams bitmap intersections for pagination, and mmap hash indexes enumerate definitions by field.
- Compact Rust reachability returns budget-limited results with `truncated` set. Small frontiers reserve bitmaps for the chunks actually processed. Graph analysis validates workspace members and harmonic centrality retains representable reciprocal distances for very long paths.
- Rust search hooks that supply non-finite scores return `TDB_HOOK_EXECUTION`. Direct calls to `TextIndex::search_bm25` now return a `Result`. Use `?` to propagate invalid scoring parameters.

- When Server starts against an older disk format, its first error diagnostic gives `TDB_MIGRATION_REQUIRED`, the source and target formats, the migration tool, and instructions for switching the database path. JSON logs include machine-readable format details. Deployments with a 0.8.9 volume can follow the [one-time migration procedure](../migration.md#构建与执行).
- A named graph ID on an edge causes the CLI to reject the entire default-graph JSONL import and report the line number. JSON document commands apply the storage depth limit to the payload itself. A document search keeps the existing hot index available until its replacement has been built and candidate selection succeeds.
- Text index memory estimates include hash table buckets and shared string allocations. Clearing the index releases its capacity. Reload checks each document length against its BM25 posting frequencies. Rust callers of `TextIndex::add_text`, `add_keyword`, and `planner::plan_match` can propagate invalid node IDs or malformed graph patterns with `?`.
- Composite range queries select pages by node ID with bounded candidate storage. Deep prefix indexes use iterative traversal. Final search hook output respects both the score threshold and `top_k`.

- Each TQL `RANK` applies its own vector, node binding and `TOP`. Node-valued `COALESCE` supports traversal, and implicit filters use the current projection. SA-PPR honors the graph subset and labels, Leiden uses the selected edge label, and `BETWEENNESS` computes subset betweenness. `EXPLAIN` reports consistent accuracy and materialization properties.
- Pre-search hooks may abort, request exact search or enable text recall before index preparation. Post-recall payload edits persist within the request. The inclusive `min_score` threshold applies to expanded and final hits. Diffusion bias and FISTA use compensated dot products. The low-level Rust helpers `dpp_greedy` and `nmf_analyze_query` return `Result` for shape errors. Direct callers can propagate errors with `?`.
- Batched document uploads identify retries by UUID value. Named-graph JSON requests, checkpoints and WAL recovery support 127 levels of metadata. Node hook methods receive their registered object as `this` and observers may return `void`. HTTP binary vector requests accept mixed-case media types.
- Mmap vector saves distinguish the mapped file from a new destination before appending. Low-level `VecPool::open` checks the exact slot count and byte length, and checkpoint publication verifies the vector length again. On Windows, WAL replacement and checkpoint markers use write-through renames. Directory entries are synchronized through writable directory handles. WAL flush or sync failures during drop log their stage and cause.
- In fixed hybrid search, `text_boost=0` skips text recall and preserves vector scores. Whole-graph and subset betweenness count parallel shortest paths by edge. Graph expansion bounds candidate storage per node when an edge cap is set. Label propagation accumulates undirected adjacency weights by endpoint.
- Deleting an indexed node reserves memory for payload decoding. Base memory estimates account for preallocated slots, tags and ID containers. Indexed equality lookups verify candidates incrementally. Cross-modal planner statistics bound their samples and cache. Query-triggered QuIVer builds check cancellation during snapshotting, parallel construction and before publication.
- Server transactions and bulk imports accept up to 127 levels of JSON containers per payload. Single-node, neighbor, edge-page and path responses enforce the 16 MiB limit during encoding.
- The low-level Rust helpers `cognitive::{dot, vec_add, vec_sub, mat_vec_mul}` now return `Result`. Direct callers can propagate errors with `?`. Incompatible vector lengths and matrix shapes produce structured errors.
