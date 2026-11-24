# 未发布变更

**中文** | [**English**](#english)

---

## 中文说明

本页记录下一批变更。最近的预发布版本见 [0.9.4-beta.2 双语说明](0.9.4-beta.2.md)，最近的正式版本见 [0.9.3 双语说明](0.9.3.md)。

- 精确余弦检索在分数接近 ±1 时以双精度复核，再执行排序和阈值过滤。精确检索按活动向量数限制候选工作区，物理扫描仍覆盖带删除空洞的全部槽位。
- 代际管理操作按物理根目录协调。即使 Reader 和回收者使用不同的 runtime 目录，活跃的清单租约也会阻止写入回收标记。快照发布和维度迁移分别报告锁竞争与底层 I/O 错误。
- 哈希等值索引覆盖筛选条件时，FIND 的 ID 和计数投影可跳过 Payload 解码。TQL 按所选边字段的实际内容估算复制预算。三角计数按有序邻接表的正向边和交集比较计费。
- AC 关键词登记和查询共用逐字符 Unicode 大小写折叠。加载已有关键词索引时合并折叠后相同的词条和节点。CLI 的 JSON 整节点投影保留出边的 `metadata`。

---

## English

This page tracks upcoming changes. See the [0.9.4-beta.2 prerelease notes](0.9.4-beta.2.md) and the [0.9.3 stable release notes](0.9.3.md).

- Exact cosine search rechecks scores near ±1 in double precision before ranking and threshold filtering. Candidate workspace is bounded by the number of live vectors, while the scan still covers all physical slots.
- Generation management operations coordinate on the physical store root. A reader's manifest lease blocks reclamation before a marker is written, even across different runtime directories. Snapshot publication and dimension migration distinguish lock contention from underlying I/O errors.
- FIND can project IDs and counts without decoding payloads when an equality hash index covers the filter. TQL accounts for the actual edge field being copied. Triangle counting charges for forward edges and comparisons when intersecting sorted adjacency lists.
- AC registration and matching use the same per-character Unicode case folding. Loading an existing keyword index merges equivalent terms and deduplicates their postings. CLI JSON node projections include outgoing edge metadata.
