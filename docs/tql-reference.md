# TQL (Trivium Query Language) 完整参考

> 本文介绍当前源码的 TQL 语法与执行语义，涵盖文档来源、命名图、属性过滤、向量检索和统一查询管线。本次预发布内容见 [0.9.6-beta.1 变更说明](changes/0.9.6-beta.1.md)，后续变更见[未发布记录](changes/unreleased.md)。

---

## 目录

- [结构化查询诊断](#结构化查询诊断)
- [概述](#概述)
- [快速入门](#快速入门)
- [CANDIDATES — 指定候选精确检索](#candidates--指定候选精确检索)
- [DOCUMENTS — 文档来源](#documents--文档来源)
- [GRAPH — 命名图作用域](#graph--命名图作用域)
- [FIND — 文档过滤查询](#find--文档过滤查询)
- [MATCH — 图模式匹配](#match--图模式匹配)
- [SEARCH — 向量检索](#search--向量检索)
- [MATCH + RANK — GraphFirst 约束检索](#match--rank--graphfirst-约束检索)
- [WHERE — 统一谓词系统](#where--统一谓词系统)
- [RETURN / ORDER BY / LIMIT / OFFSET](#return--order-by--limit--offset)
- [WITH 可组合管线](#with-可组合管线)
- [表达式、聚合与空值](#表达式聚合与空值)
- [向量更新](#向量更新)
- [Prepared TQL](#prepared-tql)
- [路径与集合代数](#路径与集合代数)
- [历史 API 迁移](#历史-api-迁移)
- [形式语法与内部架构](#形式语法与内部架构)
- [当前边界](#当前边界)

---

## 结构化查询诊断

数据库查询、Prepared TQL 准备和写语句解析共享结构化错误契约，提供 `code`、`schema_version`、`message` 与 `details`，并由实际检查点提供 `stage`。

| `stage` | 检查点 |
| --- | --- |
| `lex` | 词法扫描 |
| `parse` | 语法与局部语法约束 |
| `bind` | 参数值转换、必需参数与参数槽位绑定 |
| `plan` | 作用域、列名、向量常量、算子装配与写计划 |
| `execute` | 数据读取、实际算子、投影、事务执行及相应预算与取消 |

未定义变量与重复列名提供 `stage=plan`，错误码沿用 `TDB_QUERY_PARSE`。写入目标在匹配前核对节点绑定，空库与空匹配集使用同一拒绝契约。各阶段保留原始错误类别、详情、cause 和写入结果。

能够确定位置时，`target.query_span` 提供以下字段：

| 字段 | 含义 |
| --- | --- |
| `start_byte`、`end_byte` | 原始查询 UTF-8 字节的零起点、左闭右开范围；输入结束及 token 预算边界使用零长度锚点 |
| `line` | 从 1 开始的行号；CRLF 计一个换行，单独 CR 或 LF 也换行 |
| `column` | 从 1 开始的列号；按 Unicode 标量值计数，Tab 计一列，组合字符分别计数 |

例如 `MATCH (123) RETURN n` 的诊断包含：

```json
{
  "schema_version": 1,
  "code": "TDB_QUERY_PARSE",
  "stage": "parse",
  "target": {
    "query_span": { "start_byte": 7, "end_byte": 10, "line": 1, "column": 8 }
  }
}
```

词法范围覆盖扫描器已消费的失败片段，未消费的非法字符使用该字符的完整范围。未闭合字符串从引号覆盖到输入末尾。语法范围覆盖明确的 token 预期、括号校验及尾部输入，范围终点取自词法扫描，空白与注释独立于相邻 token。符号检查按 AST 路径定位具体的引用，重复列名指向产生冲突的返回项。JSON 和 Node 省略缺失的定位字段，Python 使用 `None`。超过输入字节上限时省略源码位置。

Prepared 参数绑定使用 `stage=bind` 和 `target.parameter`。缺参、多参、命名 JSON 参数转换，以及向量槽位中的非数值和 Rust 非有限参数均携带参数原名。缺参和多参保留原有专用错误码，容器值沿用 `TDB_INVALID_INPUT`，向量槽位类型错误沿用 `TDB_QUERY_EXECUTION`。参数名按映射键传递，点、斜杠、方括号与 Unicode 字符保持原样。字段与各入口的覆盖边界见[公共错误契约](error-contracts.md)。

数据库 `prepare_tql` 保存原始查询及解析器确认的参数引用。缺参和已引用参数的转换／绑定拒绝同时提供 `target.parameter` 与 `target.query_span`，范围包含 `$` 前缀。同名参数选择查询中首个真实引用，字符串、注释与文档过滤操作符独立处理。额外参数仅提供名称。Rust 从手工 AST 调用 `PreparedTql::from_query` 时提供 AST 已知的参数名。Prepared 克隆共享源码元数据，源码及错误对象的生命周期独立于数据库文件资源。

带源码范围的 Rust 参数错误通过 `TriviumError::QueryParameterSource` 包装原错误。调用者使用 `info()` 读取位置，使用 `underlying()` 匹配原始缺参、类型等变体，标准错误链继续提供原始 cause。

Rust 的 `parse_tql_located` 与 `parse_tql_statement_located` 返回 `LocatedTql`。`ast()` 和 `source()` 提供配对的只读视图，`into_ast()` 提供可单独编辑的 AST，`PreparedTql::from_located` 保留来源。原有 AST 结构及解析入口继续提供对应构造和返回形式。

`TqlSource` 保存原始输入和构造来源树，`TqlSourceNode` 提供 `kind`、可选 UTF-8 `range` 与 `children`，`child(kind, index)` 按同类节点的源码顺序取值。来源覆盖查询入口、图模式、过滤、全部 PipelineStage、WITH 项、二元与嵌套表达式、谓词、聚合、返回和排序项、分页，以及写入源、动作、创建节点／边、赋值、向量和 JSON。来源树同时保留语法分组与合成来源，隐式变量和默认结构的 `range` 为 `None`。`source.span(node)` 按统一行列规则生成公共诊断范围。来源收集受输入字节、token、操作数和嵌套上限约束，Prepared 克隆共享来源元数据。

执行器在实际装配与计算节点附加来源。融合算子使用参与逻辑节点的最小包围范围，单独节点范围保留在来源树中。内核生成的入口查询沿原入口追溯，生成的投影共享该来源。初始取消等请求级检查使用查询根节点范围。手工 AST 执行提供已知阶段，来源范围按调用入口持有的信息提供。

`stage` 描述查询处理位置，`write` 描述写入阶段与结果。唯一约束在事务校验时拒绝，可以同时提供 `stage=execute` 与 `write.phase=validation`。普通字段或参数包装保留已有查询范围，`target.field` 或 `target.parameter` 可与 `target.query_span` 同时出现。Rust 的 `QuerySource` 包装通过 `underlying()` 提供原始变体。

Rust 的数据库解析入口返回 `TriviumError::QuerySyntax { reason, stage, span }`；原 `QueryParse(String)` 继续保留，稳定错误码一致。独立解析可使用 `parse_tql_diagnostic` 和 `parse_tql_statement_diagnostic`。旧字符串及 `ParseErrorAt` 入口继续提供原返回类型；需要区分准确位置与缺失位置的调用者使用结构化入口。

Python／Node 异常、CLI JSON、嵌入 Console HTTP 与独立 Server 直接传递内核诊断。独立 Server 依据原始错误类别保留 HTTP 状态与 `legacyCode`，词法、语法和作用域错误为 HTTP 400／`QUERY_PARSE_ERROR`。查询范围使用原始 UTF-8 字节，JavaScript 按 UTF-16 索引处理字符串时需先换算。

> **接入提醒**　程序判断使用稳定错误码、阶段、目标字段与写入结果。来源范围对应原始 UTF-8 输入，JavaScript 的 UTF-16 索引需先换算。Rust 错误变体匹配使用 `underlying()`。

---

## 概述

TQL 是 TriviumDB 的统一查询语言，提供面向三模数据的 **自由 DIY 混合查询管线**。开发者可以将向量召回、BM25/AC 文本召回、属性过滤、图模式、图扩展、图算法、FISTA、DPP、NMF、路径、集合运算、迭代、聚合和重排作为算子，按业务语义自由编排。

每个阶段具有明确的输入/输出类型、作用域、确定性规则和预算切片，完整查询由 Parser、Cascades 与 Pipeline 统一验证和优化。`0.9.0-beta.1` 中的 TQL 工作区和计算池接入数据库所属的 `ResourceRuntime`，配置与诊断见[共享资源运行时](resource-runtime.md)。

| 入口 | 对应能力 |
| ------ | --------- |
| `FIND` | MongoDB 风格文档过滤与属性索引规划 |
| `CANDIDATES` | 对给定的节点集合或分组精确评分，按节点或组返回前 K 名 |
| `DOCUMENTS` | 文档文本、向量及混合召回，携带来源、修订和证据 |
| `GRAPH` 前缀 | 所选命名图及默认图的成员、独立边与图计算作用域 |
| `MATCH` / `OPTIONAL MATCH` | 图模式、可变长路径与 GraphFirst |
| `SEARCH` | 向量源、确定性扩展与跨模管线 |
| `TEXT` | BM25、Aho-Corasick 或两者混合的稀疏文本召回 |
| `WITH` | 命名 NodeSet、认知算子、图算法、集合、路径、迭代与聚合组合 |

**设计哲学**：

- **文档-图-向量 三位一体**：一条 TQL 语句可以同时表达文档过滤、图遍历和向量检索
- **渐进式复杂度**：简单查询极简，高级功能按需叠加
- **与存储引擎深度集成**：内联节点过滤支持完整的 MongoDB `$op` 语法，WHERE 子句同时支持 Cypher 比较和 `MATCHES` 文档断言
- **零成本抽象**：解析器和执行器完全内联，无运行时反射开销
- **索引交集**：`AND` 中多个已建索引的等值条件会先按候选集大小排序并求交，再执行完整谓词校验
- **有界扩展**：`SEARCH ... EXPAND` 与底层确定性遍历共享访问节点、结果和边扫描预算语义

### 调用方式

**Rust：**
```rust
let results = db.tql(r#"FIND {type: "event", heat: {$gte: 0.7}} RETURN * LIMIT 10"#)?;
for row in &results {
    let node = &row["_"];
    println!("[{}] {:?}", node.id, node.payload);
}
```

**Python：**
```python
results = db.tql('FIND {type: "event", heat: {$gte: 0.7}} RETURN * LIMIT 10')
for result in results:
    print(result.row["_"]["payload"])
```

---

## 快速入门

### 30 秒上手

```sql
-- 文档过滤：查找所有 type=person 的节点
FIND {type: "person"} RETURN *

-- 图遍历：沿 knows 边找到 Alice 的朋友
MATCH (a {name: "Alice"})-[:knows]->(b) RETURN b

-- 向量检索：找最相似的 5 个节点
SEARCH VECTOR [0.1, 0.2, 0.3] TOP 5 RETURN *
```

### 完整能力示例

```sql
-- 复杂图遍历 + 文档过滤 + 排序分页
MATCH (a {region: "cn"})-[:knows|works_with*1..3]->(b)
WHERE b.age > 25 AND b MATCHES {role: {$in: ["engineer", "manager"]}}
RETURN a, b
ORDER BY b.age DESC
LIMIT 20 OFFSET 10

-- 向量检索 + 图扩散 + 过滤
SEARCH VECTOR [0.1, -0.2, 0.8, ...] TOP 10
EXPAND BOTH [:related*1..2]
WHERE {type: "event"}
RETURN *

-- GraphFirst：先匹配合法图结构，再在 doc 集合内精确向量排名
MATCH (doc)-[:cites]->(ref)
RANK doc BY VECTOR [0.1, -0.2, 0.8, ...] TOP 10
RETURN doc, ref
```

> **提醒**：TQL 支持行注释：以 `--` 开头的内容到行尾会被忽略。

---

## CANDIDATES — 指定候选精确检索

当应用已经选好要比较的节点时，用 `CANDIDATES` 限定评分范围。下例只比较节点 1、2、4，先按分数取前 5 名，再返回其中的第 2 名。

```sql
CANDIDATES {vector:[1,0], ids:[4,2,1,2], top_k:5}
RETURN node_id, score LIMIT 1 OFFSET 1
```

需要为每个组选择一个代表节点时，用 `groups` 代替 `ids`。下例中的节点 2 可以同时成为 101 和 102 两组的代表。

```sql
CANDIDATES {
  vector:[1,0],
  groups:[{group_id:101, ids:[1,2]}, {group_id:102, ids:[2,3]}],
  top_k:5, min_score:0.3, max_candidates:100000
}
RETURN group_id, node_id, score
```

- `vector` 的维度和数值类型遵循普通向量检索规则。`ids` 和 `groups` 必须恰好提供一个。节点 ID 为非零无符号 64 位整数，组 ID 可为 0。缺失、已删除或无向量的节点跳过。使用 `GRAPH` 前缀时，在指定图的成员中选取结果。
- 普通候选按节点去重，分数降序，同分按节点 ID 升序。分组候选合并相同组号的列表，每组取最高分，同分取最小节点 ID。再按分数降序、组 ID 升序、节点 ID 升序取前 K 组。没有合格节点的组不返回。跨组共享的节点只评分一次。
- `top_k` 默认为 5，须大于 0。`min_score` 默认不限制，提供有限数值时保留大于或等于该值的分数。`max_candidates` 默认为 100000，须大于 0。原始组数和原始 ID 引用总数分别不得超过该值，重复引用及空组在合并前计入。
- `RETURN *` 返回 `node_id`、`score`，分组时另有 `group_id`。只投影这些列不读取 Payload。显式引用 `_` 可以取得节点，`similarity(_)` 可以取得相似度。后续 `WITH`、显式排序和分页均作用于检索所得的前 K 项。
- Prepared 参数可替换配置中的标量，例如 `CANDIDATES {vector:[$x,0],ids:[$id],top_k:$k} RETURN node_id,score`。`EXPLAIN` 报告 `candidates` 访问路径及 `exact_candidate_search` 物理算子。`EXPLAIN ANALYZE` 在 `pipeline_stage_actuals` 中给出各阶段的向量读取字节数及 Payload 读取次数。

---

## DOCUMENTS — 文档来源

`DOCUMENTS` 将文档读取请求作为 TQL 数据源。配置使用对象、数组、JSON 标量及 Prepared 参数叶节点，字段复用[文档检索契约](documents.md#文档向量与混合召回)。操作可选 `search`、`search_vector` 或 `search_hybrid`，文档查询配置位于 `query`，向量及重排配置使用 `vector` 和 `options`。

```sql
DOCUMENTS {
  operation: "search",
  query: {text: "memory checkpoint", max_documents: 10, hits_per_document: 2}
}
RETURN _.id AS node_id, document.document_id AS document_id,
       document.evidence AS evidence, document.score AS score
```

每个入选文档命中产生一行。`_` 绑定命中节点，`document` 绑定来源信息对象。来源过滤、块类型、字段权重、集合成员、位置条件、组内截断和原文证据由 Core 文档管线执行，后续 `WITH`、过滤、图扩展、重排、聚合及分页使用统一 TQL 管线。

| `document` 字段 | 含义 |
| --- | --- |
| `document_id`、`revision` | 来源根 ID 的十进制字符串与数据库修订 |
| `source_id`、`source_revision` | 宿主来源身份与输入版本 |
| `score`、`group_score` | 当前命中分数与来源组最高分数 |
| `group_rank`、`hit_rank` | 文档检索结果中的一基来源组和组内排名 |
| `block_key`、`kind` | 入选结构身份与粒度 |
| `evidence`、`matches` | 完整修订引用、原文及词项窗口 |
| `scores`、`retrieval` | 两路分数／排名及实际路由、压缩配置、停止原因和工作计数 |

来源行按文档得分降序及节点 ID 升序排列。需要来源分组顺序时可按 `document.group_rank`、`document.hit_rank` 排序。`similarity(_)` 提供向量路的实际相似度，`text_score(_)` 提供文本路的 BM25 分数，混合融合分数通过 `document.score` 读取。

```sql
DOCUMENTS {
  operation: "search_hybrid",
  query: {text: "checkpoint", max_documents: 10, hits_per_document: 2},
  vector: [1, 0],
  options: {vector: {strategy: "ann", rerank: "compressed"}, text_weight: 1}
}
WITH _ AS hit, document AS evidence
WHERE evidence.score > 1
RETURN hit, evidence.evidence AS source, evidence.retrieval AS retrieval
ORDER BY evidence.group_rank, evidence.hit_rank
```

向量入口遵守数据库 dtype 和维度。`rerank="compressed"` 使用已配置的 QuIVer 编码、查询精度、Hot／SSD 与缓存策略。文档导航和评分配额由文档查询限制执行，向量评分次数同时计入 TQL 管线的原生向量宽度折算预算。

> **调用提醒**　示例向量为二维，调用时使用实际维度。`document.matches` 提供词项窗口，投影别名可以使用 `windows`。来源信息在 `WITH` 中按普通对象显式传递。

---

## GRAPH — 命名图作用域

只读查询可在入口之前使用 `GRAPH {graph_ids: [...], include_default: ..., expected_revisions: {...}}`。字段和错误复用[命名图作用域](named-graphs.md#作用域与遍历)。`graph_ids` 选择命名图，`include_default=true` 纳入默认图，`expected_revisions` 固定所选图的结构修订。

```sql
GRAPH {graph_ids: ["words", "events"]}
MATCH (source)-[relation:related]->(target)
RETURN source.id AS source, target.id AS target,
       relation.graph_id AS graph, relation.weight AS weight,
       relation.metadata AS metadata
ORDER BY graph, source, target
```

`MATCH` 的节点域为所选图的成员并集，包含孤立成员。边按完整图身份参与匹配，跨图同键边分别产生结果。`relation.graph_id` 提供所属命名图，投影默认边的该属性得到 `null`。返回整个边对象时，默认边省略 `graph_id` 字段。节点、属性和向量按全库 `NodeId` 读取。省略 `GRAPH` 的图查询采用默认图。

`RETURN node` 返回事实节点快照，其中 `edges` 使用节点的默认图边表示。所选命名图的边通过 `MATCH` 中的边变量读取，结果携带图身份。

图作用域贯穿 `MATCH`、`OPTIONAL MATCH`、正反向及变长路径、`EXPAND`、路径算法和图算法。文档、属性、文本及向量来源按各自查询条件产生候选，图阶段选择其中属于作用域的输入节点。

简写 `SEARCH … EXPAND` 与分段 `EXPAND` 使用相同的图作用域。模式中的 `{id: ...}` 匹配结构 NodeId。允许零跳的边模式可将合格节点绑定为自身，边标签只约束实际经过的边。

```sql
GRAPH {graph_ids: ["events"]}
DOCUMENTS {operation: "search", query: {text: $text, max_documents: 10}}
WITH _ AS seed, document AS source
EXPAND seed [:related*1..2] AS related
RETURN related, source.document_id AS document_id, source.evidence AS evidence
```

请求在同一事实读视图中取得成员、边、节点和文档证据。请求内拓扑视图及其统计覆盖所选图，工作区在物化前准入，随执行结束归还。外部继续持有返回值时，结果使用独立所有权。

`EXPLAIN` 提供 `graph_scope`、`graph_revisions`、`selected_graph_stats`、`named_graph_members` 访问路径和 Cascades 物理阶段。文档物理来源区分 `document_text_search`、`document_exact_search`、`document_ann_search`，通过 `document_source` 提供请求配置。`EXPLAIN ANALYZE` 执行相同管线并返回实际行数及算子观测。

`EXPLAIN SEARCH` 通过 `vector_access_path` 表示向量访问选择，取值为 `ann_post_filter` 或 `exact_fallback`。结构化 `access_path` 保留节点／属性访问路径，两者分别描述各自阶段。字段名称调整见[版本说明](changes/0.9.2.md)。

Prepared 支持图身份、预期修订、文档文字、过滤条件及向量分量等配置叶节点。同名参数共用必需参数目录和首个真实引用范围，缺参、额外参数及转换错误使用既有结构化错误。来源配置、图作用域和执行算子的错误携带对应 UTF-8 范围。

Rust 直接构造 `TqlQuery` 时需提供 `graph_scope`，直接构造 `EdgeView` 时需提供 `graph_id`。默认图或省略作用域的结构字面量将对应字段设为 `None`。

> **资源提醒**　拓扑视图物化所选图的成员、边和 Metadata，峰值随图规模增长。图身份的可访问范围由宿主鉴权确定。

---

## FIND — 文档过滤查询

`FIND` 入口对全库节点的 JSON Payload 进行条件过滤，功能完全覆盖旧的 `db.filter()` 和 `db.filter_where()` API。高频字段可建立 Hash、Ordered ART、Composite ART、Bitmap 或 N-gram 索引，先缩小 NodeId 候选再核对剩余条件。无可用属性索引时，执行器按存活节点扫描，读取和解析 Payload 受工作预算约束。

接续 `WITH` 时，管线入口也按 `EXPLAIN` 的 `access_path` 读取候选，并在投影和分页前核对剩余条件。扫描全部存活节点显示为 `full_node_scan`。N-gram 索引和可直接判定为空的条件分别对应 `property_ngram_lookup` 和 `empty_result` 物理算子。

浮点认知阶段 `RESIDUAL`、`DIVERSIFY`、`TOPICS` 支持 f16 和 f32。u64 指纹使用汉明检索，请求浮点认知阶段返回 `TDB_INVALID_INPUT`。DPP 使用归一化向量的 Gram 核和对角正则项，零向量的质量核对角贡献为零。

管线的 Payload lookup 和实际解析字节按本次查询执行计量，工作线程继承所属查询的账本。每次读取已有 Payload 均按原始 JSON 长度扣除解析字节预算，冷读与缓存命中使用相同额度。PROFILE 仅在实际解码时记录解析字节。PROFILE 中的 Payload 用量记录当前查询的累计值，实例统计维护独立的累计口径。复用执行上下文时重新建立本次账本和阶段统计。最终投影与排序沿用本次查询的 Payload 额度。`EXPLAIN ANALYZE` 在 `pipeline_stage_actuals` 的 `return` 阶段显示对应的读取次数和解析字节。

### 基础语法

```
FIND {文档过滤条件} RETURN ...
```

### 等值匹配

```sql
-- 精确匹配单字段
FIND {type: "person"} RETURN *

-- 多字段隐式 AND
FIND {type: "person", region: "cn"} RETURN *
```

### 操作符过滤

```sql
-- 数值比较
FIND {age: {$gt: 18}} RETURN *
FIND {score: {$gte: 0.8, $lt: 1.0}} RETURN *

-- 集合匹配
FIND {role: {$in: ["admin", "mod"]}} RETURN *
FIND {status: {$nin: ["deleted", "banned"]}} RETURN *

-- 字段存在性
FIND {avatar: {$exists: true}} RETURN *

-- 数组操作
FIND {tags: {$all: ["rust", "database"]}} RETURN *
FIND {tags: {$size: 3}} RETURN *

-- 类型匹配
FIND {metadata: {$type: "object"}} RETURN *
```

### 逻辑组合

```sql
-- 显式 $or
FIND {$or: [{age: {$lt: 18}}, {role: "admin"}]} RETURN *

-- 显式 $and（等价于隐式多字段）
FIND {$and: [{age: {$gte: 18}}, {region: "cn"}]} RETURN *
```

### 排序与分页

```sql
-- ORDER BY + LIMIT + OFFSET
FIND {type: "event"} RETURN *
ORDER BY _.heat DESC
LIMIT 10 OFFSET 20
```

省略 `ORDER BY` 时，`FIND` 按节点 ID 升序应用 `OFFSET` 和 `LIMIT`。显式按单字段排序时，若索引能精确表示该顺序，执行器按索引逐条检查过滤条件，收集足够的合格行后结束。

> **提醒**：`FIND` 场景下节点绑定到隐式变量 `_`，在 `ORDER BY` 中通过 `_.field` 引用字段。

### 支持的全部操作符

| 操作符 | 含义 | 值类型 | TQL 示例 |
| -------- | ------ | -------- | ---------- |
| `$eq` | 等于 | 任意 | `{name: {$eq: "Alice"}}` 或 `{name: "Alice"}` |
| `$ne` | 不等于 | 任意 | `{status: {$ne: "deleted"}}` |
| `$gt` | 大于 | 数字 | `{age: {$gt: 18}}` |
| `$gte` | 大于等于 | 数字 | `{score: {$gte: 0.8}}` |
| `$lt` | 小于 | 数字 | `{age: {$lt: 30}}` |
| `$lte` | 小于等于 | 数字 | `{price: {$lte: 99.9}}` |
| `$in` | 包含于列表 | 数组 | `{role: {$in: ["admin", "mod"]}}` |
| `$nin` | 不包含于列表 | 数组 | `{status: {$nin: ["deleted"]}}` |
| `$exists` | 字段存在性 | 布尔 | `{avatar: {$exists: true}}` |
| `$size` | 数组长度 | 整数 | `{tags: {$size: 3}}` |
| `$all` | 数组全包含 | 数组 | `{tags: {$all: ["a", "b"]}}` |
| `$type` | 字段类型 | 字符串 | `{data: {$type: "object"}}` |
| `$and` | 逻辑与 | 条件数组 | `{$and: [{...}, {...}]}` |
| `$or` | 逻辑或 | 条件数组 | `{$or: [{...}, {...}]}` |

---

## MATCH — 图模式匹配

`MATCH` 入口沿图谱边进行模式匹配遍历，完全覆盖旧的 `db.query()` API，并新增可变长路径、多标签边等高级能力。

匹配行按物理边计数：同一对端点的不同标签边各产生一行，双向单跳的同一自环产生一行。索引访问与 Planner 反向计划保留完整行重数，COUNT 与多段匹配采用相同规则。

无变量限定的 `WHERE {…}` 使用模式中首个已绑定的节点。边变量和节点命名顺序只决定引用方式。字段级运算符对象需要至少一个运算符，使用 `{obj: {$eq: {x: 2}}}` 匹配对象值。CREATE 的每次匿名节点声明分配独立身份，边属性对象支持 `weight`。

### 基础语法

```
MATCH (节点模式)(-[边模式]->(节点模式))* (WHERE 谓词)? RETURN ...
```

### 节点模式

```sql
-- 裸节点（无条件，匹配所有节点）
MATCH (a) RETURN a

-- 内联等值属性过滤
MATCH (a {name: "Alice"}) RETURN a

-- 内联 MongoDB 操作符（Q1-B 决策）
MATCH (a {age: {$gte: 30}}) RETURN a

-- 空属性大括号（等价于无条件）
MATCH (a {}) RETURN a

-- 按 ID 精确查找（O(1) 短路优化）
MATCH (a {id: 42}) RETURN a
```

> **提醒**：当内联属性包含 `{id: N}` 时，执行器会启用 **O(1) 主键哈希短路**，跳过全表扫描直接定位节点。

MATCH 内联 `id` 条件和节点的 `.id` 属性引用结构 ID，支持完整 `u64` 整数及 `$in`、范围等条件；负数按实际数值比较。`FIND` 与 `MATCHES` 的文档条件读取 Payload 字段。Payload 自身的 `id` 属性索引服务于文档过滤，结构 ID 排序使用节点 ID。

### 边模式

```sql
-- 按标签过滤
MATCH (a)-[:knows]->(b) RETURN b

-- 单跳边变量是一等投影值
MATCH (a)-[r:knows]->(b) RETURN a, r, b

-- 通配边（匹配任意标签）
MATCH (a)-[]->(b) RETURN b

-- 多标签 OR（管道符分隔，Q2-A 决策）
MATCH (a)-[:knows|works_with]->(b) RETURN b
```

### 多跳路径

```sql
-- 两跳路径
MATCH (a {name: "Alice"})-[:knows]->(b)-[:likes]->(c) RETURN c

-- 三跳路径
MATCH (a)-[:next]->(b)-[:next]->(c)-[:next]->(d) RETURN d
```

### 可变长路径

```sql
-- 1 到 3 跳的 knows 关系
MATCH (a {name: "Alice"})-[:knows*1..3]->(b) RETURN b

-- 任意边 2 到 5 跳
MATCH (a)-[*2..5]->(b) RETURN b

-- 多标签 + 可变长组合
MATCH (a)-[:knows|works_with*1..2]->(b) RETURN b
```

**可变长路径执行机制**：

```
显式栈 DFS + 每段路径环检测（HashSet visited）
├── depth < min_depth: 继续展开，不收敛
├── min_depth <= depth <= max_depth: 收敛到下一层 + 继续展开
└── depth == max_depth: 仅收敛，停止展开
```

每段可变长路径按简单路径展开，visited 随回溯恢复；零跳范围返回当前节点。有边 MATCH 的节点、边扫描、展开与回溯共享 100,000 步预算，包含达到最小跳数前的探索，每步检查 QueryControl 的取消和期限。显式栈与 visited 集合在展开前预留工作区。

`DELETE` 和 `DETACH DELETE` 都在同一事务中删除去重后的匹配节点集合，并由事务删除清理关联边。集合内部的相互连边、平行边、自环与集合外入边均按这一流程处理。

### WHERE 条件

```sql
-- Cypher 风格比较
MATCH (a)-[:knows]->(b) WHERE b.age > 25 RETURN b

-- AND / OR 组合
MATCH (a)-[:knows]->(b)
WHERE b.age > 18 AND (b.role == "admin" OR b.role == "mod")
RETURN b

-- MATCHES 文档断言（将 MongoDB Filter 绑定到变量）
MATCH (a)-[:authored]->(e)
WHERE e MATCHES {heat: {$gte: 0.5}, type: "event"}
RETURN a, e

-- NOT 取反
MATCH (a)-[:knows]->(b)
WHERE NOT b.role == "banned"
RETURN b
```

### 变量绑定规则

| 规则 | 说明 |
| ------ | ------ |
| 单跳具名边支持匿名端点 | `MATCH ()-[e:rel]->() RETURN e` |
| 其他含边路径的节点使用具名变量 | `MATCH (a)-[]->(b) RETURN a, b` |
| 纯单节点查询允许匿名 | `MATCH (n) RETURN n` ✅ |
| 变量在 RETURN 中引用 | `RETURN a, b` |
| `RETURN *` 返回所有绑定变量 | `RETURN *` |

重复节点变量约束为同一节点，例如 `(a)-[:rel]->(a)` 匹配自环。节点和边使用各自的变量名；WHERE、RETURN 与 ORDER BY 在已声明的作用域中求值。单跳边变量支持 `e.weight`、`e.label`、`e.source`、`e.target`、`e.metadata` 以及 Metadata 自定义字段，并可用于 WHERE、COALESCE、IS NULL 和聚合。

OPTIONAL MATCH 首先筛选符合起点条件的节点；每个起点沿满足模式和 WHERE 的边产生行，无合格边时保留起点并将后续节点与边列补为 Null。具名边的 `RETURN *` 同样包含这些 Null 列。

`WITH` 可以把空节点绑定传给标量表达式和计数。`EXPAND` 只从实际绑定的节点出发，每条结果保留其输入行的变量。投影对象的字段按该对象求值，例如 `WITH n.obj AS n WHERE n.x == 1` 读取原节点的 `obj.x`。

### 执行器安全机制

| 机制 | 配置 | 说明 |
| ------ | ------ | ------ |
| 预算熔断 | 100,000 步 | 单次查询最多评估 10 万步，防止内存爆炸 |
| 行数上限 | LIMIT 或默认 5,000 | 结果行数达标后立即停止所有 DFS 分支 |
| 环路检测 | 可变长路径 | `HashSet<u64>` 跟踪已访问节点 |

---

## SEARCH — 向量检索

普通向量 ANN 使用 QuIVer。对已构建 Pelorus 索引的固定曲率 Poincaré 球向量，使用 `SEARCH PELORUS`。命名图成员约束在截取前 K 个候选之前生效，`similarity(_)` 为负测地距离。文档的 `search_vector` 和 `search_hybrid` 请求可设置 `pelorus: true` 使用相同度量。构建和查询示例见 [Pelorus 检索入口](pelorus.md#检索入口)。

`SEARCH` 入口执行向量相似度检索，并可选通过 `EXPAND` 子句沿图谱扩散，将语义锚点与结构关系融合。

### 基础语法

```
SEARCH VECTOR [v1, v2, ...] TOP k (EXPAND [...])? (WHERE 谓词)? RETURN ...
```

### 基础向量检索

```sql
-- 找最相似的 5 个节点
SEARCH VECTOR [0.1, 0.2, 0.3] TOP 5 RETURN *

-- 支持负数和科学计数法分量
SEARCH VECTOR [1e-5, -4.8E-1, 8e-1] TOP 10 RETURN *
```

SEARCH、RANK 与 RESIDUAL 向量按数据库 dtype 转换。u64 分量保留 `0..=18446744073709551615` 的整数位模式；负数、小数和超范围分量返回错误。f32/f16 在转换后检查有限范围。字面量和 SEARCH Prepared 数值参数使用同一转换规则，空库同样执行输入校验。

### 带图扩散 (EXPAND)

```sql
-- 向量锚点 + 1 跳 related 扩散
SEARCH VECTOR [0.1, 0.2, 0.3] TOP 5
EXPAND [:related*1..2]
RETURN *

-- 多标签扩散
SEARCH VECTOR [0.1, 0.2] TOP 3
EXPAND [:knows|works_with*1..3]
RETURN *

-- 反向遍历入边
SEARCH VECTOR [0.1, 0.2] TOP 3
EXPAND INCOMING [:cites*1..2]
RETURN *

-- 同时遍历出边和入边
SEARCH VECTOR [0.1, 0.2] TOP 3
EXPAND BOTH [*1..2]
RETURN *
```

方向可为 `OUTGOING`、`INCOMING` 或 `BOTH`；省略时默认 `OUTGOING`。标签列表支持 `|` 分隔，省略标签表示全部边。EXPAND 使用确定性最短路径 Reachability 收集候选；候选或访问预算超限时明确报错，不静默截断。

**SEARCH + EXPAND 逻辑流程**：

```text
查询向量 → Cascades 选择向量访问路径 → 稳定 Top-K 锚点
                                      │
                                      ▼
                             确定性 Reachability
                                      │
                                      ▼
                             候选去重 → WHERE → 投影
```

实际物理路径可使用可用的向量索引或 exact fallback，并受统计信息、访问模式和预算约束。

### 带 WHERE 过滤

```sql
-- 向量检索 + 文档过滤
SEARCH VECTOR [0.5, 0.5] TOP 10
WHERE {type: "event"}
RETURN *

-- 向量检索 + Cypher 比较
SEARCH VECTOR [0.5, 0.5] TOP 10
WHERE _.score > 0.8
RETURN *
```

省略 `EXPAND` 时，`WHERE {…}` 文档过滤先确定合格节点，再在其中精确排名并取 Top-K。有可用属性索引时先查候选，随后核对实际 Payload；其余情况扫描同一读视图。带 `EXPAND` 或通用表达式的查询继续对召回候选执行最终谓词，返回数量可能少于 K。

`EXPLAIN SEARCH` 用 `filter_before_top_k` 标明过滤顺序。先过滤的简写查询中，`access_path` 描述属性候选的来源，`vector_access_path` 为 `exact_fallback`。

简写 `SEARCH` 在 `WHERE` 和 `RETURN` 中通过 `similarity(_)` 访问当前节点的检索分数。组合管线保留各节点变量绑定时的相似度与路径值。使用 `WITH` 重命名节点时同步传递这些值。以 `SEARCH VECTOR` 为入口时，只有后续表达式需要扩展节点的相似度才会用检索向量为该绑定精确评分。再次扩展不会覆盖此前绑定的分数。

> `SEARCH`、`TEXT` 和认知阶段都进入统一 NodeSet/Cascades 管线；物理访问路径由统计、索引可用性和预算共同决定。需要组件可开关但顺序固定的官方认知模板、Hook 或有状态疲劳不应期时使用 `search_advanced()`；需要改变无状态算子顺序时使用 TQL。

---

## MATCH + RANK — GraphFirst 约束检索

`RANK` 将 `MATCH` 产生的某个绑定变量视为 anchor，在去重后的 anchor 集合内执行精确向量评分：

```sql
MATCH (doc)-[:cites|mentions]->(ref)
WHERE ref.type == "paper"
RANK doc BY VECTOR [0.1, 0.2, 0.3] TOP 20
RETURN doc, ref
LIMIT 10 OFFSET 5
```

执行语义固定为：

1. `MATCH` 与 `WHERE` 先生成合法绑定行；
2. 按 `RANK` 变量的 NodeId 去重。同一 anchor 优先保留按变量名排列后 NodeId 元组最小的行。若节点绑定也相同，依次按具名边的图 ID、源节点 ID、目标节点 ID 和标签取最小值，默认图排在命名图之前；
3. 在 anchor 集合内精确评分，按 score 降序、NodeId 升序稳定取 Top-K；
4. 执行聚合或 DISTINCT、显式 `ORDER BY`、`OFFSET`、`LIMIT` 和投影裁剪。

显式 `ORDER BY` 会覆盖向量排名顺序。不写 `ORDER BY` 时保留 RANK 顺序。这里不含 `WITH` 的 GraphFirst 查询仅用 RANK 分数排序，不提供分数投影。需要返回分数时可使用下文的 `WITH` 组合管线。anchor 超过 100,000 个、变量未绑定或向量维度不匹配时明确报错。

匹配过程中每遇到一个新的 anchor 就检查数量上限。只投影节点 ID 时可直接返回结构身份。返回节点属性时，精排完成后再读取入选行的属性。匹配谓词引用的属性仍在筛选时读取。

`EXPLAIN MATCH ... RANK ...` 会在 `optimizations` 中报告 `GraphFirst exact anchor ranking`。

---

## WHERE — 统一谓词系统

TQL 的 WHERE 子句统一了两种过滤范式，可在同一条件中自由组合：

### Cypher 比较表达式

```sql
WHERE a.age > 25
WHERE b.name == "Alice"
WHERE a.score >= 0.8 AND a.score < 1.0
```

**支持的比较运算符**：

| 运算符 | 含义 |
| -------- | ------ |
| `==` | 等于 |
| `!=` | 不等于 |
| `>` | 大于 |
| `>=` | 大于等于 |
| `<` | 小于 |
| `<=` | 小于等于 |

**属性访问**: `变量名.字段名`，特殊字段 `id` 引用节点的结构主键。

### MATCHES 文档断言

```sql
-- 将完整的 MongoDB 过滤器绑定到变量
WHERE b MATCHES {age: {$gte: 18}, role: {$in: ["admin", "mod"]}}

-- 无变量绑定（FIND/SEARCH 场景）
WHERE {type: "event"}
```

### 逻辑组合

```sql
-- AND
WHERE a.age > 18 AND b.name == "Bob"

-- OR
WHERE a.role == "admin" OR a.role == "mod"

-- NOT
WHERE NOT a.status == "banned"

-- 括号优先级
WHERE (a.age > 18 OR a.role == "admin") AND b.active == true

-- 混合 Cypher + MATCHES
WHERE a.age > 25 AND b MATCHES {tags: {$all: ["rust"]}}
```

### 类型安全

| 场景 | 行为 |
| ------ | ------ |
| 字段不存在 | 比较结果为 `false`，不报错 |
| 类型不匹配（如 `age > "text"`）| 比较结果为 `false`，不报错 |
| `Int` vs `Float` 跨类型比较 | 自动提升为 `f64` 比较 |
| `Null` 值 | 与任何值比较均为 `false` |

---

## RETURN / ORDER BY / LIMIT / OFFSET

### RETURN

```sql
RETURN *
RETURN a, b
RETURN a.score * 1.2 + 3 AS adjusted
RETURN COALESCE(a.nickname, a.name, "unknown") AS display
RETURN COUNT(*) AS total, AVG(a.score) AS avg_score
```

- `FIND` / `SEARCH` 场景下，`RETURN *` 将节点绑定到隐式变量 `_`
- 普通 `FIND` 的裸字段名读取 Payload，缺失字段返回 Null。例如 `RETURN name, age, _.id` 分别返回两个业务字段和结构 ID。交换列的位置保留各列的值。与聚合列混用时，Payload 分组键需要显式写成字段路径，例如 `RETURN _.g, COUNT(*) AS n`。
- `MATCH` 场景下，`RETURN *` 返回模式中具名节点与单跳具名边变量

普通查询、WITH 管线与单跳具名边共用返回处理。计算表达式按实际值参与去重与分组；返回列与输入绑定分别保存，聚合别名可与输入节点变量同名。省略 `AS` 时，列名采用表达式文本，例如 `Count(*)`、`n.x`。

字面量采用其规范文本作为默认列名，例如 `RETURN 1, 2` 返回 `{"1":1,"2":2}`。重复列名返回查询错误，可用独立的 `AS` 别名命名。Prepared 参数的默认列名在绑定前确定，`RETURN $a, $b` 的列名始终为 `$a` 和 `$b`。`id`、`coalesce` 等函数同名别名可直接用于 ORDER BY；函数调用使用括号。

### ORDER BY

```sql
ORDER BY b.age ASC          -- 升序（默认）
ORDER BY b.age DESC         -- 降序
ORDER BY a.name, b.age DESC -- 多字段排序
ORDER BY _.heat DESC        -- FIND/SEARCH 场景
ORDER BY adjusted DESC      -- RETURN 中定义的别名
```

混合类型采用固定的升序类型次序：数字、字符串、布尔、数组、对象、节点、边、路径、Null；DESC 反转该次序。同类数组和对象按内容递归比较，数字采用精确整数与浮点比较。

### LIMIT / OFFSET

```sql
LIMIT 10              -- 最多返回 10 条
LIMIT 10 OFFSET 20    -- 跳过前 20 条，返回 10 条
```

**执行顺序**：`WHERE 过滤 → RANK（如有）→ 聚合/DISTINCT → ORDER BY → OFFSET → LIMIT`

RETURN 别名在 ORDER BY 中可用，也可参与排序算术；WHERE 与 RETURN 表达式使用各自的输入作用域。WITH 承接实例的 `max_query_rows`、`row_overflow`、内存预算与取消控制。显式 LIMIT 可覆盖默认行数上限，OFFSET + LIMIT 继续接受内存准入；聚合、去重与完整排序要求完整输入。管线工作区在执行前按候选规模保守预留。

`ORDER BY picked.rank` 在 `RETURN _.nested AS picked` 下读取投影对象的 `rank`。字段名区分大小写，`_.Rank` 和 `_.RANK` 分别读取各自的 JSON 键。`RETURN COALESCE(_, _) AS v ORDER BY similarity(v)` 按实际选中绑定的相似度排序。规划器按作用域核对索引等价性，投影排序完成后执行分页。排序键相等时，节点行按模式中节点出现的顺序比较 NodeId、具名边行先按图身份、源 ID、目标 ID 和标签、管线行按节点与绑定及路径身份稳定比较；聚合行按分组键比较。该最终比较保持升序，`DESC` 作用于显式排序键。

普通 MATCH 分组按上述实体顺序向聚合函数提供输入。`COLLECT` 的列表顺序和数值相等时 `MIN`、`MAX` 返回的原始类型在切换索引后保持一致。

TQL 字符串支持 JSON 转义，包括 `\r`、`\uXXXX` 和表示补充平面字符的 UTF-16 代理对。单引号字符串还支持 `\'`。无效转义在解析时返回错误。

有序索引键无法保留完整的数值顺序时，范围索引仍可筛选候选，执行器按原始值精确排序后再执行 `OFFSET` 和 `LIMIT`。

---

## WITH 可组合管线

`WITH` 把每个阶段的 NodeSet 绑定到显式 alias，作用域在解析期校验；未定义变量和错误阶段输入会在执行前拒绝，不产生部分结果。

```sql
SEARCH VECTOR [0.1, 0.2] TOP 100 AS seed
WITH seed
EXPAND seed [:cites*1..2] AS related
WITH related
WHERE similarity(related) > 0.5
RETURN related, similarity(related) AS sim
ORDER BY sim DESC LIMIT 10
```

可组合阶段包括 `EXPAND`、`FILTER/WHERE`、`RANK`、PageRank、WCC、SCC、K-Core、Articulation Points、Triangle Count、Local Clustering Coefficient、HITS、Harmonic Centrality、Node Similarity、Degree/Betweenness、Leiden、Label Propagation、SA-PPR、`TEXT BM25/AC/HYBRID`、`RESIDUAL`、`DIVERSIFY`、`TOPICS`、`SA_PPR_CONFIG`、`WEIGHTED_PATHS`、`YEN_PATHS`、`ALL_PATHS`、`SHORTEST_PATHS`、`UNION/INTERSECT/EXCEPT` 与 `ITERATE`。每阶段接受预算切片，并在 EXPLAIN 中暴露成本、预计行数、临时字节和物理实现。

每个 `RANK a BY VECTOR ... TOP k` 对变量 `a` 独立计分并取前 `k` 行。扩展后仍可按起点排名，通过 `similarity(a)` 取回起点分数。未显式指定 `ORDER BY` 时，后续投影、过滤和分页保留排名顺序。没有检索向量时，显式排名不会给其他绑定赋分。`SA_PPR` 按指定的子图模式与标签扩散；`LEIDEN ... LABEL` 只用该标签的边计算社区。`BETWEENNESS ... AS z` 的分数通过 `graph_score(z)` 读取。

WITH 在执行位置对每行求值并保存带类型的投影快照。同一 WITH 的所有右值读取进入该阶段时的作用域，再同时安装别名；后续 WITH 仅保留显式投影的列。表达式递归检查全部变量，标量重命名保留标量类型。

匿名 `WHERE {…}` 过滤当前作用域的默认节点。若 `WITH` 直接保留或重命名了默认节点，继续使用该绑定，否则使用投影中的第一个节点。扩展后默认节点为扩展结果。后续 `RANK` 等阶段指定的输入不会改变前面过滤的目标。

普通投影和过滤保留匹配行的重数。例如两个节点之间有两条不同标签的边，`MATCH (a)-[]->(b) WITH a,b RETURN COUNT(*)` 计为两行。非聚合的 `RETURN DISTINCT a.id, b.id` 按完整的有序数对去重，同一来源指向不同目标时各保留一行。集合运算按节点与绑定身份合并。

EXPAND 将起点快照传给扩展结果；多个起点汇合到同一节点时，不同的投影环境保持独立逻辑行。节点别名保留原节点身份和属性，数组、对象及标量保留投影值，分组与过滤读取相同快照。保存的投影内容计入实例查询工作区及共享运行时配额。

```sql
FIND {kind: "seed"} AS seed
WITH seed, seed.x AS before, seed AS origin
EXPAND seed [:related*1..1] AS child
RETURN origin.id AS origin, before, child.x AS after
```

`before` 保存扩展前的 `seed.x`，`origin` 仍引用起点。ORDER BY 的返回别名保留数字、节点、边、路径和 JSON 容器类型；`ORDER BY chosen` 与 `ORDER BY COALESCE(n.v,n)` 使用相同的类型次序，实体与对象别名也可按其字段排序。

### 结构图算法

```sql
K_CORE seed MODE INDUCED LABEL related AS scored
WITH scored
RETURN scored, core_number(scored) AS core
ORDER BY core DESC
```

`SCC`、`K_CORE`、`ARTICULATION_POINTS`、`TRIANGLE_COUNT` 与 `HITS` 均消费命名 NodeSet。`MODE` 支持 `INDUCED`、`EXPAND HOPS n` 和 `BOUNDARY HOPS n`；扩张模式可指定 `OUTGOING`、`INCOMING` 或 `BOTH` 以及 `LABELS [...]`，算法读取边还可通过单值 `LABEL` 过滤。SCC 输出 `community()`；其余结果通过 `core_number()`、`triangle_count()`、`clustering_coefficient()`、`authority_score()` 和 `hub_score()` 投影。算法按 NodeId 稳定顺序串行执行，工作区分配、构图边访问、三角交集和 HITS 迭代均受硬预算约束，超限直接报错而不截断。

三角计数按每条正向边和有序邻接表的每次交集比较扣减工作预算。

### 文本召回入口

文本召回默认按分数降序排列，同分按 NodeId 升序。可用 `ORDER BY` 指定结果顺序。

```sql
TEXT BM25 "rust memory safety" TOP 100 K1 1.2 B 0.75 AS hits
WITH hits
RETURN hits, text_score(hits) AS score
ORDER BY score DESC
```

`TEXT` 支持：

| 类型 | 语义 |
| --- | --- |
| `BM25` | 使用 TextIndex 的 BM25 相关度召回 |
| `AC` | 召回所有命中的登记别名，包括重叠匹配。每个别名每出现一次，为登记该别名的各节点加一分 |
| `HYBRID` | 将 BM25 与 AC 分数相加，`AC_WEIGHT` 控制 AC 权重 |

可选参数为 `K1`、`B` 和 `AC_WEIGHT`。结果按 `score DESC, NodeId ASC` 确定性排序。查询文本最多 4096 字节、按空白拆分最多 256 个 token；`TOP`、所选正文或关键词索引的节点数，以及混合召回的去重候选数受管线节点预算约束。扫描 posting 期间响应取消和截止期限。

### DPP 多样化

```sql
SEARCH VECTOR [1, 0] TOP 100 AS seed
WITH seed
DIVERSIFY seed TOP 10 QUALITY_WEIGHT 1 AS diverse
WITH diverse
RETURN diverse, diversity_score(diverse) AS diversity
```

DPP 从输入的 `similarity`、`text_score` 或 `graph_score` 中选择质量分数。候选池最多 512 个节点，`TOP` 不得超过输入候选数；向量读取和临时矩阵均计入预算。`diversity_score()` 表示确定性选择次序的边际排名分数，原质量分数保留在对应字段中。

质量核与正则项在对数域统一缩放，Cholesky 中间量采用 `f64`。同分候选按稳定节点顺序选择，每个候选最多选取一次。

### 参数化 SA-PPR

```sql
SEARCH VECTOR [1, 0] TOP 10 AS seed
WITH seed
SA_PPR_CONFIG seed DEPTH 4 ALPHA 0.15 MAX_EDGES 64 MIN_WEIGHT 0 LABELS [related, cites] AS expanded
WITH expanded
RETURN expanded, graph_score(expanded) AS score
```

`DEPTH`、`ALPHA`、`MAX_EDGES`、`MIN_WEIGHT` 和可选的 `LABELS` 显式控制有限深度扩散。扩散按层累加，最终分数舍入到 `f32`。无法得到有限分数时，查询返回 `TDB_QUERY_EXECUTION`。需要迭代收敛结果时使用 PageRank。

种子节点、实际扫描边、前沿峰值和深度分别受遍历预算限制，`MAX_EDGES` 在检查扫描预算后选择各节点的传播边。管线按完整结果契约使用 Error 耗尽策略，超限返回 `TDB_TRAVERSAL_BUDGET_EXCEEDED`；临时内存和请求取消沿统一查询上下文执行。归一化分母使用 `f64` 累加，扩散内核生成 `f32` 分数后写入管线的 `f64` 分数字段。种子适配前校验有限 `f32` 范围，超出范围返回结构化查询错误。

### FISTA 残差召回

```sql
SEARCH VECTOR [1, 0] TOP 100 AS seed
WITH seed
RESIDUAL seed BY VECTOR [0, 1] TOP 50 LAMBDA 0.1 THRESHOLD 0.3 ITERATIONS 80 AS shadow
WITH shadow
RETURN shadow, residual_score(shadow) AS score
```

`RESIDUAL` 先校验参数。上游为空时返回空集。存在候选时，算子先计入候选向量的读取量，再用双精度中间值拟合查询向量。残差范数大于 `THRESHOLD` 时才计入全库向量的读取量并执行第二次精确召回，否则返回空集。候选最多 512 个，迭代最多 256 次。Gram 矩阵在分配前检查字节数和临时内存预算。

### NMF 主题分配

```sql
SEARCH VECTOR [1, 0] TOP 100 AS seed
WITH seed
TOPICS seed K 8 ITERATIONS 50 AS clustered
WITH clustered
RETURN clustered, topic(clustered) AS topic_id, topic_score(clustered) AS confidence
```

`TOPICS` 对候选向量执行确定性 NMF，并把 W 矩阵的主导主题映射回节点。候选最多 512、`K` 最大 32 且不得超过候选数、迭代最多 256。初始化、矩阵更新和残差计算采用 `f64`，分配前按 V/W/H、输入输出和中间矩阵检查内存预算，查询输出前验证分解因子的有限性。结果提供逐节点主题编号与权重。

开发内核的 `ScoreValue.value` 使用 `f64`，图算法的宽类型结果沿 `graph_score()`、图指标函数、排序和聚合保留。例如边权 `1e-40` 的倒数中心性约为 `1e40`，TQL 与 HTTP 返回有限浮点数。

> **Rust 调用提醒**　直接构造 `ScoreValue` 时，将已有 `f32` 数值显式转换为 `f64`。向量与搜索命中的表示遵循各自 dtype 和 API 契约。

---

## 表达式、聚合与空值

`WHERE` 比较的两侧均可使用标量表达式。例如 `WHERE n.x<-1` 与 `WHERE 0 > (n.x + 1)` 对整数属性给出相同结果。`WHERE n.z IS NULL` 和 `WHERE n.z IS NOT NULL` 可直接作为谓词，也可与其他条件用 `AND` 或 `OR` 组合。

表达式支持 `+ - * /`、括号优先级、参数、属性、一等分数、`COALESCE`、`IS NULL/IS NOT NULL`、`path()` 与 `path_length()`。认知管线新增 `text_score()`、`diversity_score()`、`residual_score()`、`topic()` 与 `topic_score()`；未携带对应分数的行返回 Null。除零、非数值算术和非有限结果返回 Null。

整数的字面量、属性、节点 ID 与 Prepared 参数覆盖 `i64::MIN..=u64::MAX`；Rust 一等值使用 `Int(i64)`、`UInt(u64)`、`Float(f64)`。`WHERE`、排序与 `MIN/MAX` 共用精确数值比较，整数和浮点混合比较保持整数精度。浮点相等比较使用实际数值相等；`+0.0` 与 `-0.0` 相等。

整数之间的 `+ - *` 和整数 `SUM` 保留整数结果，超出整数域时返回 Null。含浮点操作数的算术、除法与 `AVG` 使用 binary64；除法仅将实际的正负零视为零分母，有限的小分母正常计算。`MIN/MAX` 保留选中数值的类型和值。

含浮点值的 `SUM` 与所有数值 `AVG` 精确累加整数及 binary64 输入，在生成结果时统一舍入为 binary64，保留抵消后的可表示尾项。`AVG` 在舍入前除以计入的数值个数。超出有限浮点范围的总和返回 Null。

Python 返回精确 `int`。Node 的整数标量在安全整数范围内返回 `number`，超范围时返回十进制字符串，`COLLECT` 等列表中的整数采用相同转换；整节点结果中的 ID 继续使用字符串。例如，`RETURN 18446744073709551613 AS value` 在 Python 中返回整数，在 Node 中返回字符串 `"18446744073709551613"`。

数组和对象保留 JSON 形态，空数组与空对象同样是有效值。`COALESCE` 返回首个非 Null 值，`IS NULL` 根据实际空值判断；数组、对象按内容参与分组与 DISTINCT。Rust 对象结果使用 `TqlValue::Object`，Python 返回 dict，Node 返回 object 并递归保留大整数的十进制表示。节点和边作为实体值参与表达式，COUNT 可统计实体，SUM/AVG/MIN/MAX 处理数值输入。

TQL 数值等值谓词采用相同的索引候选和精确复核语义：整数 `1` 与浮点 `1.0` 数值相等，2^53 以上的相邻整数保持可区分。文档 Filter 与 Hash/Bitmap 的 JSON 类型键继续按其文档值契约工作。

聚合支持 `COUNT/SUM/AVG/MIN/MAX/COLLECT` 与 aggregate `DISTINCT`。RETURN 中非聚合表达式构成隐式分组键。`FIND` 按 Payload 字段分组时使用显式路径，例如 `RETURN _.g, COUNT(*) AS n`。`DISTINCT b.id`、`DISTINCT id(b)` 和 `DISTINCT b.field` 按实际投影值去重。无值聚合中，`COUNT` 返回 `0`，`COLLECT` 返回 `[]`，数值聚合返回 Null。Rust 的 `tql()` 与 Python/Node 动态语言入口均返回统一一等值，`tql_nodes()` 保留给只需要节点绑定的 Rust 调用方，`tql_values()` 是兼容别名。节点结果中，`RETURN a AS person, COUNT(*) AS a` 分别以 `person` 和 `a` 保存实体和聚合结果。多变量表达式保留所有引用的来源节点。

`COUNT(*)` 统计匹配行，`COUNT(expr)` 统计求值后非 Null 的值。`0`、`false`、空字符串与空容器均为有效值。使用 `RETURN DISTINCT COUNT(n.g) AS total` 可先对 `n.g` 的非 Null 值去重再计数。`DISTINCT COUNT(*)` 在解析阶段返回错误。单跳具名边按实际边产生行，多标签平行边分别参与计数。`FIND` 的隐式节点变量 `_` 可用于 `COUNT(_)`，同名 Payload 字段通过 `_._` 访问。

写入操作沿匹配行生成事务。`MATCH … CREATE` 的零匹配产生零次创建，每条匹配拥有独立的新节点变量作用域；同一行内的边引用对应的新节点。多字段 SET 按文本顺序累计到同一节点，重复字段采用最后一次赋值，合并后提交一次 Payload 替换。整条 mutation 通过内核事务完成预检、预算准入与原子提交。节点的结构属性 `n.id` 只读，给它赋值会在匹配前拒绝整条语句。业务 Payload 中名为 `id` 的字段可通过 SDK 的 Payload 接口更新。

---

## 向量更新

TQL mutation 可在 `MATCH` 目标集合上原子更新向量：

```sql
MATCH (n {id: 42})
SET VECTOR(n) == [1e-5, 0.2, -0.3]
```

`SET VECTOR` 按匹配到的唯一节点更新和统计 `affected`。同一节点经多条边匹配时只替换一次。向量维度须与数据库一致，所有分量都须为有限值。超出匹配预算、目标无效或向量校验失败会拒绝整个事务。该语法使用数字字面量，参数化或批量向量写入可使用事务 API。

`MATCH … CREATE` 中已绑定的节点变量可直接作为新边的端点。在该节点上指定非空属性会在写入前报错，修改已有属性使用 `SET`。对象成员与数组元素之间使用逗号分隔。

SET VECTOR 从字面量保留数值类型，并按目标 dtype 转换。`u64` 保留 `0..=18446744073709551615` 的整数位模式，负数、小数与超范围值在写 WAL 前拒绝；f32/f16 在转换后检查有限范围。Rust mutation AST 的 `SetVector.vector` 使用 `Vec<serde_json::Number>`，自定义 `VectorType` 可覆盖 `from_json_number()` 定义数值转换。

---

## Prepared TQL

```python
prepared = db.prepare_tql(
    "SEARCH VECTOR [$x, $y] TOP 10 AS seed WITH seed RETURN seed, $bonus + 1 AS score"
)
print(prepared.parameter_names())
rows = db.execute_prepared_tql(prepared, {"x": 0.2, "y": 0.8, "bonus": 4})
```

`SEARCH VECTOR` 的方括号内可混合有限数字字面量与 Prepared 数值参数，例如 `[1e-5, $y, -3E-1]`。十进制字面量支持 `e`/`E` 科学计数法以及正负指数；不完整指数和溢出到非有限值的数字会在解析期 fail-closed。参数只在 bind 阶段写入连续向量，绑定完成后复用与字面量完全相同的 QuIVer/精确检索热路径，不增加候选打分开销。

Node 的整数参数可使用 `bigint` 精确传入 `-2^63` 到 `2^64 - 1`，例如 `{ id: 9007199254740993n }`。Node 使用 `prepareTql/executePreparedTql`，Rust 使用 `prepare_tql/execute_prepared_tql`。缺参、额外参数、非数值向量参数和非有限数值全部 fail-closed；同一 Prepared 对象可重复绑定执行。

直接执行包含未绑定参数的查询返回明确错误。Rust 手工构造 Prepared AST 时，向量参数槽位必须有效且唯一；绑定过程检查槽位边界并保持原始整数精度。

---

## 路径与集合代数

```sql
SEARCH VECTOR [1, 0] TOP 1 AS seed
WITH seed
SHORTEST_PATHS seed TO [42] LABEL cites AS route
WITH route
RETURN path(route) AS nodes, path_length(route) AS hops
```

Path 是一等 NodeId 序列，`path_length` 返回边数。`WEIGHTED_PATHS` 使用非负有限边权执行确定性 Dijkstra，`weighted_distance()` 返回总成本。`YEN_PATHS ... K n` 返回最多 n 条最短简单路径，`path_rank()` 从 1 开始标记顺序，输出行从该路径起点继承绑定。等成本路径按完整 NodeId 序列决胜。

加权最短路径、Yen 和调和中心性的单阶段边预算涵盖构图和所有起点的搜索。HITS 的同一预算涵盖构图和每轮入边、出边扫描。构图时被标签筛掉的边也计入扫描数。PROFILE 返回成功阶段的累计值。

`NODE_SIMILARITY input TOP n CUTOFF x [LABEL label] AS pairs` 在输入诱导无向图上计算邻居集合 Jaccard，相似节点对通过 `pair_left()`、`pair_right()` 与 `node_similarity()` 投影。PairSet 以 `(left,right)` 为行身份，两个节点共同参与去重；节点对数量、邻居交集工作量、结果数和临时字节均受硬预算约束。

集合阶段支持 `UNION/INTERSECT/EXCEPT`。在 `UNION … IDS` 中，左右共有的节点沿用左侧绑定与分数，仅在右侧出现的节点各补入一次。`INTERSECT … IDS` 和 `EXCEPT … IDS` 按节点 ID 筛选左侧逻辑行，保留各自的绑定。Rust `combine_sets` 在两个 `NodeSet` 之间按完整行身份做交、并、差，包括节点、绑定和已排名的路径身份。路径与集合算法均受节点数、字节和遍历预算约束。

`ALL_PATHS` 的 `DEPTH` 限定查询范围，重复的 `TO` 节点只处理一次。`AVOID` 排除经过指定节点的所有路径，包含起点和终点。`LABELS` 要求边标签依次匹配整个序列。执行预算阻止继续扩展时，TQL 返回 `TDB_TRAVERSAL_BUDGET_EXCEEDED`，Core `bounded_all_paths` 的 Partial 策略通过 `truncated` 标记部分结果。

`path_truncated(r)` 在 `ALL_PATHS` 的任一起终点对还有超出 `PATHS` 上限的路径时返回 true，枚举完整时返回 false。计数、最大值、总和和平均值均基于已枚举路径。批量最短路径和全路径查询的访问节点及扫描边额度由所有起终点对共享。

最短路径、加权最短路径和 Yen 路径查询也按唯一目标执行。全路径强度与计数按同一目标的全部来源计算。平均边权和跨路径聚合精确累加后舍入为 `f32`。乘积聚合返回乘积最大的代表路径，平均边权聚合返回平均边权最大的代表路径。同分按节点序列决胜。TQL 路径聚合分数超出有限表示范围时返回查询错误。

路径乘积分开累乘尾数和二进制指数，在整条路径完成后转换为 `f32`。SCC 的 `community()` 保留分量节点标识的完整无符号范围。

Rust `NodeRow.provenance.property_origin` 记录物理计划当前保留的单个等值属性入口，用于成本估算与执行审计。合并行的该字段一致时保留，来源有差异时清除。直接属性召回后精排可以保留入口；先全量评分再与属性召回求交，会按合并规则得到相应来源。比较这类等价物理计划时，分别验证各自预期的 `property_origin`，再按原始顺序精确比较其余完整字段，包括其他 provenance、分数值与分数类别。

---

## 历史 API 迁移

### db.query() → db.tql()

| 旧 `db.query()` 写法 | TQL 等价写法 | 新增能力 |
| --- | --- | --- |
| `MATCH (n {name: "alice"}) RETURN n` | 完全相同 | — |
| `MATCH (n {id: 42}) RETURN n` | 完全相同 | O(1) 短路 |
| `MATCH (a)-[:knows]->(b) RETURN b` | 完全相同 | — |
| `WHERE b.age < 27` | 完全相同 | — |
| `WHERE a AND (b OR c)` | 完全相同 | +NOT 支持 |
| — | `(a)-[:knows\|likes]->(b)` | **多标签边** |
| — | `(a)-[:knows*1..3]->(b)` | **可变长路径** |
| — | `ORDER BY b.age DESC` | **排序** |
| — | `LIMIT 10 OFFSET 5` | **分页** |
| — | `WHERE b MATCHES {$op}` | **混合谓词** |

### db.filter_where() → db.tql()

| 旧 `Filter` 枚举 | TQL FIND 写法 |
| --- | --- |
| `Filter::Eq("name", json!("Alice"))` | `FIND {name: "Alice"}` |
| `Filter::Gt("age", 18.0)` | `FIND {age: {$gt: 18}}` |
| `Filter::In("role", vec![...])` | `FIND {role: {$in: [...]}}` |
| `Filter::And(vec![...])` | `FIND {a: x, b: y}` |
| `Filter::Or(vec![...])` | `FIND {$or: [{...}, {...}]}` |
| `Filter::Exists("f", true)` | `FIND {f: {$exists: true}}` |
| `Filter::Size("arr", 3)` | `FIND {arr: {$size: 3}}` |
| `Filter::All("tags", vec![...])` | `FIND {tags: {$all: [...]}}` |
| `Filter::TypeMatch("f", "object")` | `FIND {f: {$type: "object"}}` |

---

## 形式语法与内部架构

以下 EBNF 仅展示顶层骨架；WITH 图算法阶段和 Mongo 文档过滤的完整细节以 Parser 为准。

```ebnf
Query       := (EXPLAIN ANALYZE?)? GraphScope? Entry PipelineStages?
               (WHERE Predicate)? (RankClause)? RETURN ReturnClause
               (ORDER BY OrderList)? (LIMIT Int)? (OFFSET Int)?

Entry       := MatchEntry | FindEntry | SearchEntry | TextEntry | DocumentEntry | CandidateEntry
CandidateEntry := CANDIDATES SourceConfig
GraphScope  := GRAPH SourceConfig
DocumentEntry := DOCUMENTS SourceConfig
SourceConfig := JSON 对象、数组、标量及 Prepared 参数叶节点

MatchEntry  := MATCH Pattern
FindEntry   := FIND DocFilter
SearchEntry := SEARCH VECTOR '[' NumList ']' TOP Int (ExpandClause)?
TextEntry   := TEXT (BM25 | AC | HYBRID) String TOP Int
               (K1 Number)? (B Number)? (AC_WEIGHT Number)?

Pattern     := NodePat (EdgePat NodePat)*
NodePat     := '(' Ident? ('{' DocBody '}')? ')'
EdgePat     := '-[' (':' LabelList)? ('*' Int '..' Int)? ']->'
LabelList   := Ident ('|' Ident)*

DocFilter   := '{' DocBody '}'
DocBody     := (LogicOp | FieldEntry) (',' (LogicOp | FieldEntry))*
LogicOp     := ('$and' | '$or') ':' '[' DocFilter (',' DocFilter)* ']'
FieldEntry  := FieldName ':' (Value | OpObject)
OpObject    := '{' '$op' ':' Value (',' '$op' ':' Value)* '}'

RankClause   := RANK Ident BY VECTOR '[' NumList ']' TOP Int
ExpandClause := EXPAND (OUTGOING | INCOMING | BOTH)?
                '[' (':' LabelList)? '*' Int '..' Int ']'

Predicate   := PredOr
PredOr      := PredAnd (OR PredAnd)*
PredAnd     := PredAtom (AND PredAtom)*
PredAtom    := NOT PredAtom
             | '(' Predicate ')'
             | DocFilter
             | Ident MATCHES DocFilter
             | Ident '.' Ident CompOp Expr

CompOp      := '==' | '!=' | '>' | '>=' | '<' | '<='
Expr        := Ident '.' Ident | Literal
Literal     := Int | Float | String | Bool | null

ReturnClause := '*' | Ident (',' Ident)*
OrderList    := OrderExpr (',' OrderExpr)*
OrderExpr    := Expr (ASC | DESC)?
```

---

### 内部架构

TQL 由七个协作模块组成，延续项目既有的模块化拆分：

| 模块 | 文件 | 行数 | 职责 |
| ------ | ------ | ------ | ------ |
| **AST** | `query/tql_ast.rs` | 查询、管线、表达式、聚合、Path |
| **Lexer** | `query/tql_lexer.rs` | Token、参数、位置诊断 |
| **Parser** | `query/tql_parser.rs` | 递归下降、作用域与语义验证 |
| **Cascades** | `query/cascades.rs` | Memo、物理候选、成本与预算 |
| **Pipeline** | `query/pipeline.rs` | NodeSet 与图/集合/路径算子 |
| **Executor** | `query/tql_executor.rs` | 一等值、聚合和结果投影 |
| **Return processing** | `query/tql_return.rs` | 共享表达式求值、分组、去重、排序与分页 |
| **Prepared** | `query/tql_prepared.rs` | 严格参数绑定 |

### 执行流程

```text
TQL 文本
  → TqlLexer
  → TqlParser / TqlQuery AST
  → Cascades Memo（统计、成本、预算与确定性 tie-break）
  → PipelineOperator（索引访问、NodeSet、图、路径、集合与迭代）
  → 表达式/聚合/排序/分页
  → TqlValueResult（Node、Edge、标量、Path、List、Object、Null）
```

`FIND` 可选择主键、Hash/Ordered/Composite/Bitmap、索引交集或 Fast Tags + 精确校验；`SEARCH` 可选择可用的向量访问路径与 exact fallback；`MATCH`、图算法和路径阶段复用 `.idx` 中的图目录组件或内存图目录。Cascades 在有界计划空间内依据统计信息和成本模型确定执行方案。对于双字段过滤，规划器可以从组合索引键计算联合统计。索引键数量或总字节数超过统计上限时，规划器使用其他可用统计估算成本，查询结果保持一致。

---

## 当前边界

### 解析递归预算

标量表达式递归与现有嵌套解析共用 128 层预算；括号、函数参数、一元运算与子查询组合不能绕过这一限制。超限返回解析错误，防止恶意输入耗尽线程栈；查询执行行数和图遍历深度使用独立预算。

### TQL 与认知检索 API 的关系

TQL 和 `search_advanced()` 共用底层数据、QuIVer、图与预算设施，但提供不同语义：

| 维度 | `search_advanced()` | TQL Pipeline |
| --- | --- | --- |
| 主要目标 | 固定工业 RAG 检索管线 | 任意三模算子组合 |
| 向量访问 | QuIVer / exact fallback | Cascades 选择向量源与重排 |
| 图能力 | SA-PPR 扩散，组件可开关、顺序固定 | EXPAND、路径、PageRank/WCC/Leiden、参数化 SA-PPR 等自由编排 |
| 文本/认知 | AC+BM25、FISTA、DPP、Hook 与疲劳不应期，均由 `SearchConfig` 控制 | `TEXT`、`RESIDUAL`、`DIVERSIFY`、`TOPICS`、`SA_PPR_CONFIG` 及一等分数表达式 |
| 状态性 | 成功完成的有状态检索更新进程内疲劳状态 | 普通 TQL 认知算子无状态、可重复；不开放疲劳不应期 |
| 结果 | SearchHit | Node/标量/Path/List/Null 绑定行 |

两者长期共存并共享 BM25、AC、FISTA、DPP、NMF 和图扩散底层实现：固定低开销 RAG 流程优先使用 `search_advanced()`；需要改变算子顺序、保留中间 NodeSet、聚合、路径或图算法组合时使用 TQL。

### 当前限制

| 限制 | 说明 | 计划 |
| ------ | ------ | ------ |
| MATCH 模式方向 | MATCH 边模式仍以显式有向模式为主；SEARCH EXPAND 已支持 OUTGOING/INCOMING/BOTH | 后续扩展 |
| 认知算子 Prepared 参数 | `TEXT` 参数、`RESIDUAL` 向量和认知算子参数当前使用字面量。`SEARCH VECTOR` 及 `DOCUMENTS`、`GRAPH` 配置提供各自参数入口 | 后续扩展 |
| NMF 集合 artifact | `TOPICS` 投影逐节点主题与权重，不在阶段间传递 H 矩阵 | 按真实需求评估 |
| 有状态疲劳算子 | Refractory Fatigue 会改变进程内状态，因此不进入普通确定性 TQL | 使用 `search_advanced()` |
| RANK score 投影 | GraphFirst score 仅参与排序，不作为 RETURN 字段暴露 | 后续扩展 |
| 子查询组合 | 不支持将任意 SEARCH 结果作为 MATCH 子查询输入 | 后续扩展 |
| GraphFirst 大集合 ANN | RANK 对合法 anchor 集合执行精确评分，不切换 bitmap-filtered ANN | 按真实需求评估 |

TQL 已支持聚合、OPTIONAL MATCH 与 DML；后续工作聚焦子查询组合、更多 MATCH 方向表达式和可选的排名分数投影。
