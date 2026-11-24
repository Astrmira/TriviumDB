# 未发布变更

**中文** | [**English**](#english)

---

## 中文说明

本页记录下一批变更。最近的预发布版本见 [0.9.4-beta.2 双语说明](0.9.4-beta.2.md)，最近的正式版本见 [0.9.3 双语说明](0.9.3.md)。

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

- Exact cosine search and GraphFirst retain representable scores after repeated cancellation. GraphFirst resolves tied node bindings by full edge identity and checks cancellation during deduplication, scoring and output. Counting named edges by endpoint ID skips endpoint payload reads. Tight Markdown lists preserve line breaks between parent and child blocks.
- ANN ground truth refines possible top-K candidates against the original vectors. Preparation validates vector shapes and finite values, neighbor ID ranges and per-row uniqueness. All prebuilt files come from one Hub commit. HDF5 normalization covers every training and query row, and MSMARCO consumes exactly the requested sample. Regenerate caches created by earlier preparation tools.

- Exact cosine search computes scores in double precision over the full range and rounds once to `f32` before ranking and threshold filtering. Candidate workspace is bounded by the number of live vectors, while the scan still covers all physical slots.
- TQL preserves field spelling and metric provenance for computed node aliases. RFC 3339 filters order leap seconds and their fractions before the next UTC minute. Multiline HTML in Markdown quotes and lists retains literal text and source positions.
- Reachability applies the exhaustion policy to the result limit. The Python and Node list APIs raise a structured error on exhaustion. Detailed APIs can return partial results with a truncation flag. Exhaustive Rust matches on `BudgetDimension` and `Filter` should cover the new `Results` and `LeapSecondRange` variants.
- Python single-vector searches validate buffer shape before copying and consume at most one excess item from other sequences. Benchmark preparation uses batched double-precision cosine reference scores and verifies cached files and input settings. DiskANN conversion checks matrix sizes before writing.
- Generation management operations coordinate on the physical store root. A reader's manifest lease blocks reclamation before a marker is written, even across different runtime directories. Snapshot publication and dimension migration distinguish lock contention from underlying I/O errors.
- FIND can project IDs and counts without decoding payloads when an equality hash index covers the filter. TQL accounts for the actual edge field being copied. Triangle counting charges for forward edges and comparisons when intersecting sorted adjacency lists.
- AC registration and matching use the same per-character Unicode case folding. Loading an existing keyword index merges equivalent terms and deduplicates their postings. CLI JSON node projections include outgoing edge metadata.
