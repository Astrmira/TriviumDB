# 未发布变更

**中文** | [**English**](#english)

---

## 中文说明

本页记录下一批变更。最近的预发布版本见 [0.9.4-beta.2 双语说明](0.9.4-beta.2.md)，最近的正式版本见 [0.9.3 双语说明](0.9.3.md)。

- AC 对每次出现的登记别名计分，包括重叠别名。更新正文和删除关键词按节点定位相关词项。独立文本和 QuIVer 索引导出使用专用暂存文件。
- Windows 新代际拒绝以点或空格结尾的主文件名，旧代际在回收中断后可继续清理。快照发布前核对主文件的类型、维度和存活节点数。事实导出及 CLI 压实要求源库已存在，事实恢复支持单文件名相对路径。CLI 导入先打开输入文件，回执分别列出处理的边记录数和不同边数。
- Rust `tql_nodes()` 按显式别名返回实体，多变量表达式保留各来源节点。模式与创建语句支持上下文关键字作为变量名，批量创建按变量名查找已有定义。控制台按实际写指令限制操作数，Server 根据执行所用扫描路径和索引种类提供建议。

- TQL 按 `WITH` 后的节点身份选择属性索引。`EXPAND` 保留每条结果的来源绑定，跳过可选匹配产生的空起点。GraphFirst 在匹配时检查唯一锚点数，仅返回 ID 的结构查询跳过 Payload 读取。批量建边的写计划按行预留边标签和端点变量名的空间。
- DPP 用双精度计算余弦核，相同方向的重复候选在向量旋转后保持选择数量。Rust 的 `cognitive::dot` 保留大乘积抵消后的有限结果。HTML 定义列表和页面区域在正文及全文索引中保留分词边界。CLI 与内核对 CR、LF 和 CRLF 使用相同的查询错误行列。

- 重复 `link` 更新边权并保留元数据，显式 `upsert_edge` 可同时替换两者。Payload 补丁先为旧值解码和复制预留内存。TQL 在匹配前拒绝给节点结构属性 `id` 赋值。
- HTTP 批量导入要求 UTF-8 的 `application/x-ndjson` 和逐行 JSON 对象，支持 127 层节点 Payload。零跳、无自定义 Hook 的纯向量 ID 查询可在 DPP 重排时跳过候选 Payload。
- 双向最短路按相关入边计费，Yen 使用节点对之间的最低成本计算公共前缀。路径强度和调和中心性超出返回类型时报告查询错误。Rust 低层 `TextIndex::search_ac` 现返回 `Result`，调用方可用 `?` 传播自动机构建和取消错误。混合查询在 BM25 posting 累加期间响应取消。
- TQL 在匹配前校验 `CREATE` 的节点绑定和边权。`EXPLAIN MATCH` 保留边变量与方向。精确扫描逐槽检查取消并报告缺失的活跃向量，FISTA 残差召回复用精确余弦评分。节点相似度直接遍历有序邻接表。
- CLI JSONL 导入和离线迁移按单份事实解码，节点 Payload 和边元数据各支持 127 层嵌套。Windows 代际回收按文件系统解析的实际制品名称校验旧代。
- `BuildInMemory` 在 Pelorus 专用 API、TQL 和文档 ANN 入口共享惰性重建。Node 详细遍历返回原始边方向、峰值前沿和到达深度。Server 关闭幂等缓存时，在执行前拒绝带幂等键的写请求。
- 位图过滤按节点顺序合并唯一候选。`MATCH … COUNT(*)` 直接计数，`ALL_PATHS` 在枚举时聚合，同分的正负零路径按节点序列决胜。Rust 集合的交、并、差统一比较完整行身份；TQL 的 `IDS` 仍按节点筛选。
- 混合检索在扩散后检查分数范围，越界返回 `TDB_QUERY_EXECUTION`。Leiden 在零轮时保留单节点社区，并按最小社区大小筛选。`u64` 质心在求均值后舍入；JSON 整数及 Python 整数转换为 `f32` 时直接舍入。
- 准备代际时校验 256 字节的 UTF-8 名称上限。数据库名以 `.manifest.json` 结尾时，旧代际可在读租约释放后正常回收。TQL 的默认图边对象省略 `graph_id`，显式属性投影返回 `null`。
- 精确余弦与 GraphFirst 评分保留多层抵消后的可表示分数。图精排按完整具名边身份打破节点绑定平局，并在去重、评分和输出时检查取消。具名边查询按 ID 统计时跳过端点 Payload。Markdown 紧凑嵌套列表保留父子块之间的换行。
- ANN 参考答案在原始向量上复核接近 Top-K 的候选。数据工具检查每行向量形状、有限性、近邻 ID 范围与行内唯一性；预制文件固定到同一 Hub 提交。HDF5 的归一化标志涵盖训练与查询全集，MSMARCO 精确读取所需行数。旧准备清单需重新生成。

- 精确余弦检索用双精度计算全分数范围，在排序和阈值过滤前统一舍入为 `f32`。精确检索按活动向量数限制候选工作区，物理扫描仍覆盖带删除空洞的全部槽位。
- TQL 保留字段原始大小写，以及节点别名的指标来源。RFC 3339 过滤器按时间顺序区分闰秒、闰秒的小数和次日零点。Markdown 引用与列表内的多行 HTML 保留字面文本和来源位置。
- 可达性查询按耗尽策略处理结果条数上限。Python 和 Node 的简化入口超限时返回结构化错误，详细入口可返回带截断标志的部分结果。Rust 穷举匹配 `BudgetDimension` 和 `Filter` 的代码需覆盖新增的 `Results` 和 `LeapSecondRange`。
- Python 单向量检索在复制缓冲前校验形状，对普通序列最多读取维度加一项。基准数据准备工具使用分块双精度余弦参考计算，校验缓存文件和输入配置，DiskANN 转换器在写入前校验矩阵尺寸。
- 代际管理操作按物理根目录协调。即使 Reader 和回收者使用不同的 runtime 目录，活跃的清单租约也会阻止写入回收标记。快照发布和维度迁移分别报告锁竞争与底层 I/O 错误。
- 哈希等值索引覆盖筛选条件时，FIND 的 ID 和计数投影可跳过 Payload 解码。TQL 按所选边字段的实际内容估算复制预算。三角计数按有序邻接表的正向边和交集比较计费。
- AC 关键词登记和查询共用逐字符 Unicode 大小写折叠。加载已有关键词索引时合并折叠后相同的词条和节点。CLI 的 JSON 整节点投影保留出边的 `metadata`。

---

## English

This page tracks upcoming changes. See the [0.9.4-beta.2 prerelease notes](0.9.4-beta.2.md) and the [0.9.3 stable release notes](0.9.3.md).

- AC scores every occurrence of a registered alias, including overlapping matches. Text replacement and keyword deletion visit the affected node's postings. Standalone text and QuIVer index exports use private temporary files.
- Windows rejects trailing dots and spaces in new generation database filenames and can resume reclaiming older generations. Snapshot publication checks the file's type, dimension and live node count. Fact export and CLI compaction require an existing database. Fact restore accepts bare relative filenames. CLI import opens the source first and reports both input edge records and distinct edges.
- Rust `tql_nodes()` uses explicit entity aliases and retains the source nodes of multi-variable expressions. Pattern and CREATE variables accept contextual keywords. Batch CREATE resolves repeated names through a lookup table. Console mutation limits count planned writes. Server index advice reflects the entry scan and the index kind required by its filter.

- TQL selects property indexes using the node identity in scope after `WITH`. Each `EXPAND` result keeps its input bindings and skips null starting nodes from optional matches. GraphFirst enforces the distinct-anchor limit during matching, and structural ID projections skip payload reads. Batch edge creation reserves space for each copy of the label and endpoint variable names.
- DPP computes its cosine kernel in double precision so rotating identical candidate vectors preserves the number selected. Rust's `cognitive::dot` preserves finite results after large products cancel. HTML definition lists and page sections preserve word boundaries in extracted text and full-text search. CLI and core query diagnostics agree on line and column positions for CR, LF and CRLF.

- Repeated `link` calls update the edge weight and preserve metadata. Use `upsert_edge` to replace both. Payload patches reserve space to decode and copy the previous value. TQL rejects assignments to the structural node ID before matching.
- HTTP bulk import requires UTF-8 `application/x-ndjson` with one JSON object per line and supports node payloads nested up to 127 levels. ID-only vector searches with zero graph depth and no custom hooks skip candidate payloads during DPP reranking.
- Bidirectional shortest paths charge only relevant incoming edges during reverse expansion. Yen uses the cheapest parallel edge for each shared prefix step. Unrepresentable path products and harmonic centrality scores return query errors. The low-level Rust method `TextIndex::search_ac` now returns a `Result`; use `?` to propagate build and cancellation errors. Hybrid search checks cancellation while accumulating BM25 postings.
- TQL validates `CREATE` node bindings and edge weights before matching. `EXPLAIN MATCH` preserves edge variables and direction. Exact scans check cancellation per slot and report missing live vectors. FISTA residual recall uses exact cosine scoring. Node similarity iterates the ordered adjacency map directly.
- CLI JSONL import and offline migration decode each fact independently, preserving node payloads and edge metadata nested up to 127 levels. Windows generation reclamation checks the actual artifact names resolved by the filesystem.
- Pelorus searches through the dedicated API, TQL and document ANN share lazy rebuilding under `BuildInMemory`. Detailed Node.js traversal returns stored edge direction, peak frontier size and depth reached. When the Server idempotency cache is disabled, keyed writes are rejected before execution.
- Bitmap filters merge distinct candidates in node order. `MATCH … COUNT(*)` counts directly. `ALL_PATHS` aggregates during enumeration and breaks signed-zero ties by node sequence. Rust set operations compare full row identity. TQL `IDS` filters by node ID.
- Hybrid search returns `TDB_QUERY_EXECUTION` when a diffusion score exceeds the output range. Zero Leiden iterations leave singleton communities subject to the minimum size. Integer centroids round after averaging. JSON and Python integers round directly to `f32`.
- Generation preparation enforces the 256-byte UTF-8 name limit. Retired databases whose filenames end in `.manifest.json` can be reclaimed after readers release their leases. TQL omits `graph_id` on whole default-graph edges and returns `null` for an explicit property projection.
- Exact cosine search and GraphFirst retain representable scores after repeated cancellation. GraphFirst resolves tied node bindings by full edge identity and checks cancellation during deduplication, scoring and output. Counting named edges by endpoint ID skips endpoint payload reads. Tight Markdown lists preserve line breaks between parent and child blocks.
- ANN ground truth refines possible top-K candidates against the original vectors. Preparation validates vector shapes and finite values, neighbor ID ranges and per-row uniqueness. All prebuilt files come from one Hub commit. HDF5 normalization covers every training and query row, and MSMARCO consumes exactly the requested sample. Regenerate caches created by earlier preparation tools.

- Exact cosine search computes scores in double precision over the full range and rounds once to `f32` before ranking and threshold filtering. Candidate workspace is bounded by the number of live vectors, while the scan still covers all physical slots.
- TQL preserves field spelling and metric provenance for computed node aliases. RFC 3339 filters order leap seconds and their fractions before the next UTC minute. Multiline HTML in Markdown quotes and lists retains literal text and source positions.
- Reachability applies the exhaustion policy to the result limit. The Python and Node list APIs raise a structured error on exhaustion. Detailed APIs can return partial results with a truncation flag. Exhaustive Rust matches on `BudgetDimension` and `Filter` should cover the new `Results` and `LeapSecondRange` variants.
- Python single-vector searches validate buffer shape before copying and consume at most one excess item from other sequences. Benchmark preparation uses batched double-precision cosine reference scores and verifies cached files and input settings. DiskANN conversion checks matrix sizes before writing.
- Generation management operations coordinate on the physical store root. A reader's manifest lease blocks reclamation before a marker is written, even across different runtime directories. Snapshot publication and dimension migration distinguish lock contention from underlying I/O errors.
- FIND can project IDs and counts without decoding payloads when an equality hash index covers the filter. TQL accounts for the actual edge field being copied. Triangle counting charges for forward edges and comparisons when intersecting sorted adjacency lists.
- AC registration and matching use the same per-character Unicode case folding. Loading an existing keyword index merges equivalent terms and deduplicates their postings. CLI JSON node projections include outgoing edge metadata.
