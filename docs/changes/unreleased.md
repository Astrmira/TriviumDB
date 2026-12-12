# 未发布变更

**中文** | [**English**](#english)

---

## 中文说明

本页记录 0.9.5 之后的开发变更。当前正式版的功能、兼容性与升级步骤见 [0.9.5 双语发布说明](0.9.5.md)。

### 文档写入与恢复

- 在 128 个待发布上传与已发布归档共存时，重开数据库和读取迁移源只对待发布上传计数。已有检查点可直接读取，磁盘格式保持不变。
- 文档 JSON 写入在计算重试指纹前校验 Payload 整数字面量。支持范围为 `-2^63` 至 `2^64-1`，更大的整数可用字符串保存。曾被舍入后写入的数值需从原始数据核对。
- 直接写入、显式分批与自动分批使用相同的片段 Payload 深度限制。短语、字段和成员检索可复用同一份文档索引中的各项能力，查询失败时保留原缓存。

### 查询与扩展

- 新增[指定候选精确检索](../api-reference.md#指定候选精确检索)。Rust 与 Python 使用 `search_candidates`、`search_grouped_candidates`，Node.js 使用 `searchCandidates`、`searchGroupedCandidates`。传入有效片段 ID 后，内核返回节点 ID 和分数。分组检索按组挑选最佳片段，再取前 K 组。共享片段只评分一次，结果保留组 ID。分组无需落盘或迁移。
- TQL [`CANDIDATES`](../tql-reference.md#candidates--指定候选精确检索) 支持命名图成员过滤、参数绑定及执行计划。默认取 5 项，保留负分，组记录数和原始 ID 引用数分别限制为 100,000。仅取 ID 和分数时跳过 Payload 解码。浮点精确扫描按查询复用范数，保留补偿点积与同分决胜规则。
- TQL 按当前作用域解析匿名 `WHERE`。连续 `EXPAND` 保留后续表达式引用的中间节点分数。按先前绑定执行 `RANK` 时，分页沿用该排名，显式 `ORDER BY` 可调整顺序。
- `FIND` 接续 `WITH` 时使用规划器选定的索引候选。单列与复合范围查询在解释计划和执行时，都按候选页实际容量申请内存。纯向量检索启用诊断后复用召回阶段的过滤结果。
- Rust 代码若穷举匹配查询枚举，请补充 `QueryEntry::Candidates`、`AccessPath::Candidates` 和 `PhysicalOperator` 的 `ExactCandidateSearch`、`PropertyNgramLookup`、`EmptyResult` 分支。三个物理算子在 `EXPLAIN` 中分别显示为 `exact_candidate_search`、`property_ngram_lookup` 和 `empty_result`。
- FFI 回调按命中 ID 保留 Payload。独立 `trivium_rerank` 可交换记录或调整分数。请检查插件返回状态、数量、ID 和分数。无效返回会使整次查询报 `TDB_HOOK_EXECUTION`。详见 [Hook 指南](../hook-guide.md)。

### 语言绑定与验证

- Python 类型声明反映原生只读属性及对象创建方式。通过 `db.transaction()` 取得事务，通过查询取得节点和命中。
- Node 公共契约在请求尚未完成时以失败退出。存储回归用例分别验证 BQ 计数越界和向量位翻转，避免其他损坏掩盖目标断言。

---

## English

This page tracks development after 0.9.5. See the [0.9.5 release notes](0.9.5.md) for features, compatibility and upgrade instructions.

### Document writes and recovery

- When 128 pending uploads coexist with published archives, database reopen and the migration reader count only pending uploads toward the limit. Existing checkpoints remain readable with the same disk format.
- Document JSON writes validate Payload integer literals before computing the retry fingerprint. The supported range is `-2^63` through `2^64-1`. Store larger integers as strings. Check previously rounded values against the original data.
- Direct writes, explicit batches and automatic batches enforce the same depth limit for fragment Payloads. Phrase, field and member searches can reuse their respective components in one document index. Failed queries preserve the previous cache.

### Queries and extensions

- [Exact candidate search](../api-reference.md#指定候选精确检索) accepts eligible segment IDs and returns node IDs and scores. Rust and Python expose `search_candidates` and `search_grouped_candidates`. Node.js exposes `searchCandidates` and `searchGroupedCandidates`. Grouped search selects the best segment per group before taking the top K groups. Shared segments are scored once and each winning group retains its ID. Groups are request-local and require no migration.
- TQL [`CANDIDATES`](../tql-reference.md#candidates--指定候选精确检索) supports named graph membership, prepared parameters and plan inspection. Both search modes default to five hits, retain negative scores and independently limit input groups and ID references to 100,000 each. ID and score projections skip Payload decoding. Exact floating-point scans reuse the query norm while retaining compensated dot products and stable tie-breaking.
- TQL resolves anonymous `WHERE` predicates in the current scope. Consecutive `EXPAND` stages preserve intermediate node scores referenced later. Pages follow the order established by `RANK` on an earlier binding unless an explicit `ORDER BY` changes it.
- `FIND` followed by `WITH` reads candidates from the selected index. Single-column and composite range queries reserve memory for candidate page capacity during both plan explanation and execution. Pure vector searches with diagnostics reuse the filter results from recall.
- Rust consumers using exhaustive matches should handle `QueryEntry::Candidates`, `AccessPath::Candidates` and the new `PhysicalOperator` variants `ExactCandidateSearch`, `PropertyNgramLookup` and `EmptyResult`. These operators appear in `EXPLAIN` as `exact_candidate_search`, `property_ngram_lookup` and `empty_result`, respectively.
- FFI callbacks preserve Payloads by hit ID. Standalone `trivium_rerank` can reorder records or change scores. Check plugin status codes, counts, IDs and scores. Invalid output fails the whole query with `TDB_HOOK_EXECUTION`. See the [Hook guide](../hook-guide.md).

### Language bindings and verification

- Python type declarations reflect read-only native properties and object construction rules. Use `db.transaction()` to obtain transactions and queries to retrieve nodes and hits.
- The Node public contract runner fails if requests are still pending at exit. Storage regressions isolate out-of-range BQ counts and vector bit flips so unrelated damage cannot mask the intended assertions.
