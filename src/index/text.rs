//! 稀疏文本召回索引：Aho-Corasick 精确关键词 + BM25 2-Gram。
//!
//! 关键词目录负责高精度锚点，BM25 维护词频、文档长度和全局统计，两路结果由上层
//! 混合检索管线融合。快照包含独立魔数/版本；增删节点必须同步
//! 清理所有 posting，防止 tombstone 文档在重启后重新出现。

use crate::node::NodeId;
use aho_corasick::{AhoCorasick, AhoCorasickBuilder, MatchKind};
use serde::{Deserialize, Serialize};
use std::collections::HashMap;
use std::io::BufReader;
use std::path::Path;
use std::sync::{Arc, OnceLock};

pub(crate) mod analyzer;
pub(crate) mod positions;
pub use analyzer::TEXT_ANALYZER_ID;
use analyzer::tokenize;

// 常驻词典读取实际桶分配大小；保留进程随机哈希种子及原有快照表示。
type Directory<K, V> = hashbrown::HashMap<K, V, std::hash::RandomState>;

const TEXT_INDEX_MAGIC: &[u8; 4] = b"TIDX";
pub const TEXT_INDEX_VERSION: u32 = 2;

fn fold_keyword(text: &str) -> String {
    unicase::UniCase::new(text).to_folded_case()
}

pub(crate) fn validate_bm25(k1: f32, b: f32) -> crate::Result<()> {
    if !k1.is_finite() || k1 <= 0.0 {
        return Err(crate::TriviumError::InvalidInput(
            "BM25 k1 必须为有限正数 (BM25 k1 must be finite and positive)".into(),
        )
        .at_field("bm25_k1"));
    }
    if !(0.0..=1.0).contains(&b) {
        return Err(crate::TriviumError::InvalidInput(
            "BM25 b 必须在 [0,1] 内 (BM25 b must be in [0,1])".into(),
        )
        .at_field("bm25_b"));
    }
    Ok(())
}

/// 完整重建时显式提供的节点正文与关键词。
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TextIndexDocument {
    pub id: NodeId,
    pub text: String,
    #[serde(default)]
    pub keywords: Vec<String>,
}

#[derive(Serialize)]
struct TextIndexSnapshotRef<'a> {
    keyword_to_nodes: &'a Directory<Arc<str>, Vec<NodeId>>,
    bm25_tf: &'a Directory<Arc<str>, Directory<NodeId, usize>>,
    doc_lengths: &'a Directory<NodeId, usize>,
}

#[derive(Deserialize)]
struct TextIndexSnapshot {
    keyword_to_nodes: Directory<Arc<str>, Vec<NodeId>>,
    bm25_tf: Directory<Arc<str>, Directory<NodeId, usize>>,
    doc_lengths: Directory<NodeId, usize>,
}

struct CompiledKeywords {
    matcher: AhoCorasick,
    keywords: Vec<Arc<str>>,
    bytes: usize,
}

/// 同一词项在所有 posting 与反向目录中共享一份字符存储。
fn shared_term<P>(directory: &Directory<Arc<str>, P>, word: String) -> Arc<str> {
    directory
        .get_key_value(word.as_str())
        .map(|(key, _)| key.clone())
        .unwrap_or_else(|| Arc::from(word))
}

fn term_heap_bytes(term: &str) -> usize {
    // 引用计数与 UTF-8 正文位于同一分配中。
    (2 * size_of::<usize>() + term.len()).next_multiple_of(align_of::<usize>())
}

/// 从正向 posting 派生，仅用于按节点更新；快照仍只保存一份事实。
#[derive(Default)]
struct NodeTerms {
    by_node: Directory<NodeId, Vec<Arc<str>>>,
    heap_bytes: usize,
}

impl NodeTerms {
    fn add(&mut self, id: NodeId, term: Arc<str>) {
        let words = self.by_node.entry(id).or_default();
        let before = words.capacity();
        words.push(term);
        self.heap_bytes += (words.capacity() - before) * std::mem::size_of::<Arc<str>>();
    }

    fn take(&mut self, id: NodeId) -> Vec<Arc<str>> {
        let words = self.by_node.remove(&id).unwrap_or_default();
        self.heap_bytes -= words.capacity() * std::mem::size_of::<Arc<str>>();
        words
    }

    fn bytes(&self) -> usize {
        self.heap_bytes + self.by_node.allocation_size()
    }
}

/// 综合文本搜索引擎：AC自动机 (精准关键词触发) + BM25 (大段落兜底打分)
///
/// 作为一个可选项，它与稠密向量搜索（Dense）形成完全互补，
/// 构成了 TriviumDB 的 混合检索（Hybrid Search）闭环机制。
#[derive(Default)]
pub struct TextIndex {
    // === 1. AC 自动机（特征锚点） ===
    // 用于精确捕获非常短、但置信度极高的指代特征词
    ac_matcher: OnceLock<CompiledKeywords>,
    compile_lock: std::sync::Mutex<()>,
    keyword_to_nodes: Directory<Arc<str>, Vec<NodeId>>,
    keywords_by_node: NodeTerms,
    terms_by_node: NodeTerms,

    // === 2. BM25 稀疏倒排索引 ===
    // 基于 2-Gram 滑动窗口的轻量级实现，兼容中英无分词器环境
    // Term -> NodeId -> TF (Term Frequency)
    bm25_tf: Directory<Arc<str>, Directory<NodeId, usize>>,
    // Document Lengths (节点对应的文档长度)
    doc_lengths: Directory<NodeId, usize>,
    avg_dl: f32,
    total_docs: usize,
    total_tokens: u128,
    keyword_bytes: usize,
    bm25_bytes: usize,
}

impl TextIndex {
    pub(crate) fn clone_facts(&self) -> Self {
        Self {
            keyword_to_nodes: self.keyword_to_nodes.clone(),
            bm25_tf: self.bm25_tf.clone(),
            doc_lengths: self.doc_lengths.clone(),
            ..Self::default()
        }
    }

    pub(crate) fn write_facts(&self, writer: &mut impl std::io::Write) -> crate::Result<()> {
        use crate::database::inspection::record;
        let mut keywords = self.keyword_to_nodes.iter().collect::<Vec<_>>();
        keywords.sort_unstable_by_key(|(word, _)| *word);
        record(writer, &keywords.len())?;
        for (word, ids) in keywords {
            let mut ids = ids.clone();
            ids.sort_unstable();
            record(writer, &(word, ids))?;
        }
        let mut terms = self.bm25_tf.iter().collect::<Vec<_>>();
        terms.sort_unstable_by_key(|(term, _)| *term);
        record(writer, &terms.len())?;
        for (term, posting) in terms {
            let mut posting = posting.iter().collect::<Vec<_>>();
            posting.sort_unstable_by_key(|(id, _)| **id);
            record(writer, &(term, posting))?;
        }
        let mut lengths = self.doc_lengths.iter().collect::<Vec<_>>();
        lengths.sort_unstable_by_key(|(id, _)| **id);
        record(writer, &lengths)
    }
    pub(crate) fn contains_node(&self, id: NodeId) -> bool {
        self.doc_lengths.contains_key(&id) || self.keywords_by_node.by_node.contains_key(&id)
    }

    pub fn new() -> Self {
        Self::default()
    }

    /// 清空并准备重建
    pub fn clear(&mut self) {
        *self = Self::default();
    }

    /// 注册一个高权重短元特征汇聚点（精准提取并置信度极高）
    pub fn add_keyword(&mut self, id: NodeId, keyword: &str) -> crate::Result<()> {
        crate::document::valid_id(id, "id")?;
        self.add_keyword_for_node(id, keyword);
        Ok(())
    }

    pub(crate) fn add_keyword_for_node(&mut self, id: NodeId, keyword: &str) {
        let kw = fold_keyword(keyword);
        if kw.is_empty() {
            return;
        }
        let kw = shared_term(&self.keyword_to_nodes, kw);
        let new_keyword = !self.keyword_to_nodes.contains_key(&kw);
        let before = self
            .keyword_to_nodes
            .get_key_value(&kw)
            .map_or(0, |(term, ids)| term_heap_bytes(term) + ids.capacity() * 8);
        let nodes = self.keyword_to_nodes.entry(kw.clone()).or_default();
        if let Err(position) = nodes.binary_search(&id) {
            nodes.insert(position, id);
            self.keywords_by_node.add(id, kw.clone());
        }
        let after = self
            .keyword_to_nodes
            .get_key_value(&kw)
            .map_or(0, |(term, ids)| term_heap_bytes(term) + ids.capacity() * 8);
        self.keyword_bytes = self
            .keyword_bytes
            .saturating_sub(before)
            .saturating_add(after);
        if new_keyword {
            self.ac_matcher.take();
        }
    }

    /// 注册一段长文本：ASCII字母和数字按词切分，CJK文本使用字符2-Gram。
    pub fn add_text(&mut self, id: NodeId, text: &str) -> crate::Result<()> {
        crate::document::valid_id(id, "id")?;
        self.add_text_for_node(id, text);
        Ok(())
    }

    pub(crate) fn add_text_for_node(&mut self, id: NodeId, text: &str) {
        let tokens = tokenize(text);
        let mut local_tf = HashMap::new();
        for token in &tokens {
            *local_tf.entry(token.clone()).or_insert(0) += 1;
        }
        self.add_term_frequencies(id, local_tf, tokens.len());
    }

    pub(crate) fn add_term_frequencies(
        &mut self,
        id: NodeId,
        local_tf: HashMap<String, usize>,
        dl: usize,
    ) {
        self.remove_document(id);
        if dl == 0 {
            return;
        }
        self.doc_lengths.insert(id, dl);
        self.total_tokens += dl as u128;

        for (token, tf) in local_tf {
            let token = shared_term(&self.bm25_tf, token);
            let before = self
                .bm25_tf
                .get_key_value(&token)
                .map_or(0, |(term, docs)| {
                    term_heap_bytes(term) + docs.allocation_size()
                });
            self.bm25_tf
                .entry(token.clone())
                .or_default()
                .insert(id, tf);
            let after = self
                .bm25_tf
                .get_key_value(&token)
                .map_or(0, |(term, docs)| {
                    term_heap_bytes(term) + docs.allocation_size()
                });
            self.bm25_bytes = self.bm25_bytes.saturating_sub(before).saturating_add(after);
            self.terms_by_node.add(id, token);
        }
        self.refresh_statistics();
    }

    fn refresh_statistics(&mut self) {
        self.total_docs = self.doc_lengths.len();
        self.avg_dl = if self.total_docs == 0 {
            0.0
        } else {
            self.total_tokens as f32 / self.total_docs as f32
        };
    }

    fn remove_document(&mut self, id: NodeId) {
        if let Some(length) = self.doc_lengths.remove(&id) {
            self.total_tokens -= length as u128;
            for term in self.terms_by_node.take(id) {
                if let hashbrown::hash_map::Entry::Occupied(mut entry) = self.bm25_tf.entry(term) {
                    let key_bytes = term_heap_bytes(entry.key());
                    let documents = entry.get_mut();
                    let before = key_bytes + documents.allocation_size();
                    documents.remove(&id);
                    self.bm25_bytes -= before;
                    if documents.is_empty() {
                        entry.remove();
                    } else {
                        self.bm25_bytes += key_bytes + documents.allocation_size();
                    }
                }
            }
            self.refresh_statistics();
        }
    }

    /// 清理节点的正文、关键词与统计；重复删除保持幂等。
    pub fn remove_node(&mut self, id: NodeId) {
        self.remove_document(id);
        for term in self.keywords_by_node.take(id) {
            if let hashbrown::hash_map::Entry::Occupied(mut entry) =
                self.keyword_to_nodes.entry(term)
            {
                let nodes = entry.get_mut();
                if let Ok(index) = nodes.binary_search(&id) {
                    nodes.remove(index);
                }
                if nodes.is_empty() {
                    self.keyword_bytes -= nodes.capacity() * 8 + term_heap_bytes(entry.key());
                    entry.remove();
                    self.ac_matcher.take();
                }
            }
        }
    }

    /// 加载历史快照时清理已删除节点，并规范化关键词 posting。
    pub(crate) fn retain_nodes(&mut self, keep: impl Fn(NodeId) -> bool) {
        self.doc_lengths.retain(|id, _| keep(*id));
        self.bm25_tf.retain(|_, documents| {
            documents.retain(|id, _| self.doc_lengths.contains_key(id));
            !documents.is_empty()
        });
        self.keyword_to_nodes.retain(|keyword, nodes| {
            nodes.retain(|id| keep(*id));
            nodes.sort_unstable();
            nodes.dedup();
            !keyword.is_empty() && !nodes.is_empty()
        });
        self.keywords_by_node = NodeTerms::default();
        self.terms_by_node = NodeTerms::default();
        for (word, ids) in &self.keyword_to_nodes {
            for &id in ids {
                self.keywords_by_node.add(id, word.clone());
            }
        }
        for (term, docs) in &self.bm25_tf {
            for &id in docs.keys() {
                self.terms_by_node.add(id, term.clone());
            }
        }
        self.keyword_bytes = self
            .keyword_to_nodes
            .iter()
            .map(|(term, ids)| term_heap_bytes(term) + ids.capacity() * 8)
            .sum();
        self.bm25_bytes = self
            .bm25_tf
            .iter()
            .map(|(term, docs)| term_heap_bytes(term) + docs.allocation_size())
            .sum();
        self.ac_matcher.take();
        self.total_tokens = self
            .doc_lengths
            .values()
            .map(|length| *length as u128)
            .sum();
        self.refresh_statistics();
    }

    /// 全量构建索引 (编译 AC，计算平均文档长度与频次基数)
    pub fn build(&mut self) {
        let _ = self.try_build();
    }

    pub(crate) fn try_build(&mut self) -> crate::Result<()> {
        self.prepare_keywords(|_| Ok(()))?;
        self.total_tokens = self
            .doc_lengths
            .values()
            .map(|length| *length as u128)
            .sum();
        self.refresh_statistics();
        Ok(())
    }

    pub(crate) fn prepare_keywords<W>(
        &self,
        mut reserve: impl FnMut(usize) -> crate::Result<W>,
    ) -> crate::Result<()> {
        if self.keyword_to_nodes.is_empty() || self.ac_matcher.get().is_some() {
            return Ok(());
        }
        let _compile = self.compile_lock.lock().unwrap_or_else(|p| p.into_inner());
        if self.ac_matcher.get().is_some() {
            return Ok(());
        }
        crate::request::check_current()?;
        // 稀疏前缀状态总数受关键词字节数约束。构建时两种 NFA、排序词表和输出表会同时存活。
        let peak = self.keyword_to_nodes.keys().fold(8192usize, |bytes, key| {
            bytes
                .saturating_add(key.len().saturating_mul(192))
                .saturating_add(128)
        });
        let _workspace = reserve(peak)?;
        let mut keywords: Vec<_> = self.keyword_to_nodes.keys().cloned().collect();
        keywords.sort_unstable_by(|a, b| b.len().cmp(&a.len()).then_with(|| a.cmp(b)));
        let matcher = AhoCorasickBuilder::new()
            .kind(Some(aho_corasick::AhoCorasickKind::ContiguousNFA))
            .dense_depth(0)
            .match_kind(MatchKind::Standard)
            .build(keywords.iter().map(|key| key.as_bytes()))
            .map_err(|error| {
                crate::TriviumError::InvalidInput(format!(
                    "关键词自动机构建失败 (Keyword automaton build failed): {error}"
                ))
            })?;
        let bytes = matcher.memory_usage().saturating_add(
            keywords
                .capacity()
                .saturating_mul(std::mem::size_of::<Arc<str>>()),
        );
        let _extra = if bytes > peak {
            Some(reserve(bytes - peak)?)
        } else {
            None
        };
        crate::request::check_current()?;
        let _ = self.ac_matcher.set(CompiledKeywords {
            matcher,
            keywords,
            bytes,
        });
        Ok(())
    }

    pub fn is_empty(&self) -> bool {
        self.keyword_to_nodes.is_empty() && self.bm25_tf.is_empty()
    }

    pub fn estimated_memory_bytes(&self) -> usize {
        self.keyword_bytes
            + self.bm25_bytes
            + self.ac_matcher.get().map_or(0, |compiled| compiled.bytes)
            + self.keywords_by_node.bytes()
            + self.terms_by_node.bytes()
            + self.keyword_to_nodes.allocation_size()
            + self.bm25_tf.allocation_size()
            + self.doc_lengths.allocation_size()
    }

    pub fn save_to_file(&self, path: &Path) -> std::io::Result<()> {
        if self.is_empty() {
            if path.exists() {
                std::fs::remove_file(path)?;
            }
            return Ok(());
        }
        crate::storage::fs::write_atomic_file(path, |writer| {
            use std::io::Write;
            writer.write_all(TEXT_INDEX_MAGIC)?;
            writer.write_all(&TEXT_INDEX_VERSION.to_le_bytes())?;
            bincode::serialize_into(
                writer,
                &TextIndexSnapshotRef {
                    keyword_to_nodes: &self.keyword_to_nodes,
                    bm25_tf: &self.bm25_tf,
                    doc_lengths: &self.doc_lengths,
                },
            )
            .map_err(std::io::Error::other)
        })
    }

    pub fn load_from_file(path: &Path) -> std::io::Result<Self> {
        let file = std::fs::File::open(path)?;
        let limit = file.metadata()?.len();
        Self::load_from_reader(file, limit)
    }

    pub(crate) fn load_from_reader(input: impl std::io::Read, limit: u64) -> std::io::Result<Self> {
        use bincode::Options;
        use std::io::Read;
        let mut reader = BufReader::new(input);
        let mut magic = [0u8; 4];
        reader.read_exact(&mut magic)?;
        if &magic != TEXT_INDEX_MAGIC {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "TextIndex 魔数无效",
            ));
        }
        let mut version = [0u8; 4];
        reader.read_exact(&mut version)?;
        if u32::from_le_bytes(version) != TEXT_INDEX_VERSION {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "TextIndex 版本不受支持",
            ));
        }
        let snapshot: TextIndexSnapshot = bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .with_limit(limit.saturating_sub(8))
            .deserialize_from(&mut reader)
            .map_err(std::io::Error::other)?;
        let mut trailing = [0u8; 1];
        if reader.read(&mut trailing)? != 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "文本索引存在尾部数据",
            ));
        }
        if snapshot
            .doc_lengths
            .iter()
            .any(|(id, length)| *id == 0 || *length == 0)
            || snapshot.bm25_tf.iter().any(|(term, nodes)| {
                term.is_empty() || nodes.iter().any(|(id, tf)| *id == 0 || *tf == 0)
            })
            || snapshot
                .keyword_to_nodes
                .iter()
                .any(|(keyword, nodes)| keyword.is_empty() || nodes.contains(&0))
        {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "文本索引的节点、词频或文档长度无效",
            ));
        }
        // 反向目录重建会筛去孤立 posting，因此先核对全部正向事实。
        let mut remaining = snapshot.doc_lengths.clone();
        let consistent = snapshot.bm25_tf.values().all(|posting| {
            !posting.is_empty()
                && posting.iter().all(|(id, tf)| {
                    remaining.get_mut(id).is_some_and(|count| {
                        if let Some(rest) = count.checked_sub(*tf) {
                            *count = rest;
                            true
                        } else {
                            false
                        }
                    })
                })
        });
        if !consistent || remaining.values().any(|&count| count != 0) {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "BM25 词频与文档长度不一致 (BM25 postings disagree with document lengths)",
            ));
        }
        drop(remaining);
        // 已持久化的旧词尾 ς 与 σ 折叠到同一键；合并后统一排序、去重并重建匹配器。
        let mut keywords = snapshot.keyword_to_nodes;
        let mut changed = Vec::new();
        keywords.retain(|word, ids| {
            if word.is_ascii() && !word.bytes().any(|b| b.is_ascii_uppercase()) {
                return true;
            }
            let folded = fold_keyword(word);
            if folded == word.as_ref() {
                return true;
            }
            changed.push((Arc::from(folded), std::mem::take(ids)));
            false
        });
        for (folded, ids) in changed {
            match keywords.entry(folded) {
                hashbrown::hash_map::Entry::Vacant(entry) => {
                    entry.insert(ids);
                }
                hashbrown::hash_map::Entry::Occupied(mut entry) => entry.get_mut().extend(ids),
            }
        }
        let mut index = Self {
            ac_matcher: OnceLock::new(),
            compile_lock: Default::default(),
            keyword_to_nodes: keywords,
            keywords_by_node: NodeTerms::default(),
            terms_by_node: NodeTerms::default(),
            bm25_tf: snapshot.bm25_tf,
            doc_lengths: snapshot.doc_lengths,
            avg_dl: 0.0,
            total_docs: 0,
            total_tokens: 0,
            keyword_bytes: 0,
            bm25_bytes: 0,
        };
        index.retain_nodes(|_| true);
        Ok(index)
    }

    pub(crate) fn document_count(&self) -> usize {
        self.total_docs
    }

    pub(crate) fn average_length(&self) -> f32 {
        self.avg_dl
    }

    /// 执行 BM25 检索，返回命中节点的原始相似度得分
    pub fn search_bm25(&self, query: &str, k1: f32, b: f32) -> crate::Result<HashMap<NodeId, f32>> {
        validate_bm25(k1, b)?;
        let mut results = HashMap::new();
        self.visit_bm25(query, k1, b, |id, score| {
            *results.entry(id).or_insert(0.) += score;
            Ok::<(), crate::TriviumError>(())
        })?;
        Ok(results)
    }

    /// 调用方可在每个posting累加前检查预算、取消与范围，评分顺序复用原实现。
    pub(crate) fn visit_bm25<E>(
        &self,
        query: &str,
        k1: f32,
        b: f32,
        emit: impl FnMut(NodeId, f32) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        if self.total_docs == 0 {
            return Ok(());
        }

        let tokens = tokenize(query);
        self.visit_bm25_terms(tokens.iter().map(String::as_str), k1, b, emit)
    }

    /// 已分析词项复用相同评分，调用方可以在自身预算内完成一次分词。
    pub(crate) fn visit_bm25_terms<'a, E>(
        &self,
        terms: impl Iterator<Item = &'a str>,
        k1: f32,
        b: f32,
        mut emit: impl FnMut(NodeId, f32) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        if self.total_docs == 0 {
            return Ok(());
        }
        let mut tokens = terms.collect::<Vec<_>>();
        if tokens.is_empty() {
            return Ok(());
        }

        tokens.sort_unstable();
        tokens.dedup();

        let n = self.total_docs as f64;
        let (k1, b) = (f64::from(k1), f64::from(b));
        let avg_dl = f64::from(self.avg_dl);

        for token in tokens {
            if let Some(docs) = self.bm25_tf.get(token) {
                let df = docs.len() as f64;
                // IDF 平滑 (BM25 标准)
                let idf = ((n - df + 0.5) / (df + 0.5) + 1.0).ln();

                for (&id, &tf) in docs {
                    let dl = *self.doc_lengths.get(&id).unwrap_or(&0) as f64;
                    let frequency = tf as f64;
                    // Okapi BM25 打分公式
                    let tf_norm =
                        (frequency * (k1 + 1.0)) / (frequency + k1 * (1.0 - b + b * dl / avg_dl));
                    emit(id, (idf * tf_norm) as f32)?;
                }
            }
        }
        Ok(())
    }

    /// 执行 AC 自动机精准锚点激发
    pub fn search_ac(&self, query: &str) -> crate::Result<HashMap<NodeId, f32>> {
        let control = crate::request::control().unwrap_or_default();
        control.check()?;
        let mut results = HashMap::new();
        self.prepare_keywords(|_| Ok(()))?;
        self.visit_ac(query, |id| {
            control.check()?;
            *results.entry(id).or_insert(0.0) += 1.0;
            Ok::<(), crate::TriviumError>(())
        })?;
        control.check()?;
        Ok(results)
    }

    pub(crate) fn keyword_node_count(&self) -> usize {
        self.keywords_by_node.by_node.len()
    }

    // 调用方先完成自动机准入，再按 posting 检查请求状态与候选预算。
    pub(crate) fn visit_ac<E>(
        &self,
        query: &str,
        mut emit: impl FnMut(NodeId) -> std::result::Result<(), E>,
    ) -> std::result::Result<(), E> {
        if let Some(compiled) = self.ac_matcher.get() {
            let folded = fold_keyword(query);
            for mat in compiled.matcher.find_overlapping_iter(&folded) {
                let kw = &compiled.keywords[mat.pattern()];
                if let Some(nodes) = self.keyword_to_nodes.get(kw) {
                    for &id in nodes {
                        emit(id)?;
                    }
                }
            }
        }
        Ok(())
    }
}

#[cfg(test)]
mod ledger_tests {
    use super::*;

    #[test]
    fn 非法身份及不一致的正文登记均在入口拒绝() {
        let mut index = TextIndex::new();
        for id in [0, u64::MAX] {
            assert_eq!(
                index.add_text(id, "hello").unwrap_err().code(),
                "TDB_INVALID_INPUT"
            );
            assert_eq!(
                index.add_keyword(id, "hello").unwrap_err().code(),
                "TDB_INVALID_INPUT"
            );
        }
        assert!(index.is_empty());
        for (lengths, postings) in [
            (vec![(1, 1)], vec![(2, 1)]),
            (vec![(1, 1)], vec![(1, 2)]),
            (vec![(1, 3)], vec![(1, 2)]),
        ] {
            let mut bytes = Vec::from(*TEXT_INDEX_MAGIC);
            bytes.extend(TEXT_INDEX_VERSION.to_le_bytes());
            bincode::serialize_into(
                &mut bytes,
                &TextIndexSnapshotRef {
                    keyword_to_nodes: &Directory::default(),
                    bm25_tf: &[(Arc::from("hello"), postings.into_iter().collect())]
                        .into_iter()
                        .collect(),
                    doc_lengths: &lengths.into_iter().collect(),
                },
            )
            .unwrap();
            let err = TextIndex::load_from_reader(&bytes[..], bytes.len() as u64)
                .err()
                .expect("快照不一致");
            assert_eq!(err.kind(), std::io::ErrorKind::InvalidData);
        }
    }

    #[test]
    fn 独立快照保存及重载后按重叠别名逐次召回() {
        let dir = tempfile::tempdir().unwrap();
        let first = dir.path().join("news.text.tmp");
        let second = dir.path().join("news.idx");
        let mut index = TextIndex::new();
        index.add_keyword(1, "York").unwrap();
        index.save_to_file(&first).unwrap();
        index.add_keyword(2, "New York").unwrap();
        index.add_keyword(2, "York").unwrap();
        index.add_text(1, "original").unwrap();
        index.add_text(2, "shared").unwrap();
        index.save_to_file(&second).unwrap();
        assert_eq!(
            TextIndex::load_from_file(&first)
                .unwrap()
                .search_ac("new YORK")
                .unwrap(),
            HashMap::from([(1, 1.)])
        );
        let mut restored = TextIndex::load_from_file(&second).unwrap();
        assert_eq!(
            restored.search_ac("new York York").unwrap(),
            HashMap::from([(1, 2.), (2, 3.)])
        );
        restored.add_text(1, "replacement").unwrap();
        restored.remove_node(2);
        assert_eq!(
            restored.search_ac("new York").unwrap(),
            HashMap::from([(1, 1.)])
        );
        assert!(
            restored
                .search_bm25("original shared", 1.2, 0.75)
                .unwrap()
                .is_empty()
        );
        assert_eq!(
            restored
                .search_bm25("replacement", 1.2, 0.75)
                .unwrap()
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            [1]
        );
        assert_allocations(&restored);
    }

    #[test]
    fn 取消关键词查询在冷索引和热索引上均传播错误() {
        let mut index = TextIndex::new();
        index.add_keyword(7, "abc").unwrap();
        for warm in [false, true] {
            if warm {
                assert_eq!(index.search_ac("abc").unwrap(), HashMap::from([(7, 1.)]));
            }
            let ctx = crate::sdk::RequestContext::new("ac", Default::default(), false).unwrap();
            let result = ctx.run(|| {
                ctx.cancel();
                index.search_ac("abc")
            });
            assert_eq!(result.unwrap_err().code(), "TDB_QUERY_CANCELLED");
        }
    }

    #[test]
    fn 关键词按字符折叠并合并已有索引的等价词形() {
        let tmp = tempfile::tempdir().unwrap();
        let path = tmp.path().join("terms");
        let mut index = TextIndex::new();
        index.add_keyword(1, "ΟΣ").unwrap();
        index.add_keyword(2, "Straße").unwrap();
        assert_eq!(index.search_ac("ΟΣΑ").unwrap(), HashMap::from([(1, 1.)]));
        assert_eq!(
            index.search_ac("STRASSE").unwrap(),
            HashMap::from([(2, 1.)])
        );
        // 构造旧快照中实际保存的两种键，交叠的 posting 必须合并且每次只计一分。
        index.keyword_to_nodes.insert("ος".into(), vec![1, 3]);
        index.save_to_file(&path).unwrap();
        let restored = TextIndex::load_from_file(&path).unwrap();
        for text in ["ΟΣ", "ος", "ΟΣΑ"] {
            assert_eq!(
                restored.search_ac(text).unwrap(),
                HashMap::from([(1, 1.), (3, 1.)])
            );
        }
        assert_eq!(
            restored.search_ac("Straße").unwrap(),
            HashMap::from([(2, 1.)])
        );
    }

    fn assert_allocations(index: &TextIndex) {
        // 独立遍历实际容器，核对增量账本；序列化重载允许容量不同。
        let keywords = index
            .keyword_to_nodes
            .iter()
            .map(|(key, ids)| {
                2 * std::mem::size_of::<usize>()
                    + key.len()
                    + ids.capacity() * std::mem::size_of::<NodeId>()
            })
            .sum::<usize>();
        let terms = index
            .bm25_tf
            .iter()
            .map(|(key, ids)| {
                2 * std::mem::size_of::<usize>()
                    + key.len()
                    + ids.capacity() * std::mem::size_of::<(NodeId, usize)>()
            })
            .sum::<usize>();
        // 账本等式逐项覆盖共享字符串与 posting，外部实测另核对总常驻分配。
        assert_eq!(
            index.keyword_bytes,
            index
                .keyword_to_nodes
                .iter()
                .map(|(term, ids)| term_heap_bytes(term) + ids.capacity() * size_of::<NodeId>())
                .sum::<usize>()
        );
        assert_eq!(
            index.bm25_bytes,
            index
                .bm25_tf
                .iter()
                .map(|(term, ids)| term_heap_bytes(term) + ids.allocation_size())
                .sum::<usize>()
        );
        let compiled = index.ac_matcher.get().map_or(0, |ac| {
            ac.matcher.memory_usage() + ac.keywords.capacity() * std::mem::size_of::<Arc<str>>()
        });
        assert!(
            index.estimated_memory_bytes()
                >= index.keyword_to_nodes.capacity() * size_of::<(Arc<str>, Vec<NodeId>)>()
                    + index.bm25_tf.capacity() * size_of::<(Arc<str>, Directory<NodeId, usize>)>()
                    + keywords
                    + terms
                    + compiled
                    + [&index.keywords_by_node, &index.terms_by_node]
                        .iter()
                        .map(|reverse| {
                            reverse.by_node.capacity()
                                * std::mem::size_of::<(NodeId, Vec<Arc<str>>)>()
                                + reverse
                                    .by_node
                                    .values()
                                    .map(|words| words.capacity() * std::mem::size_of::<Arc<str>>())
                                    .sum::<usize>()
                        })
                        .sum::<usize>()
                    + index.doc_lengths.capacity() * std::mem::size_of::<(NodeId, usize)>()
        );
    }

    #[test]
    fn 文本账本覆盖编译替换删除清空与重载() {
        let mut index = TextIndex::new();
        for id in 1..=32 {
            index.add_keyword(id, "共享锚点").unwrap();
            index.add_keyword(id, &format!("keyword{id}")).unwrap();
            index
                .add_text(id, &format!("alpha beta word{id} 中文索引"))
                .unwrap();
            assert_allocations(&index);
        }
        index.add_keyword(1, "共享锚点").unwrap();
        index.build();
        assert_allocations(&index);
        index.add_text(1, "alpha alpha gamma").unwrap();
        assert_allocations(&index);
        for id in [1, 1, 17, 32] {
            index.remove_node(id);
            assert_allocations(&index);
        }
        index.retain_nodes(|id| id < 20);
        assert_allocations(&index);
        let root = std::env::temp_dir().join(format!("tdb-text-ledger-{}", std::process::id()));
        std::fs::create_dir_all(&root).unwrap();
        let path = root.join("sample.text");
        index.save_to_file(&path).unwrap();
        let mut loaded = TextIndex::load_from_file(&path).unwrap();
        assert_allocations(&loaded);
        assert_eq!(
            loaded.search_ac("共享锚点").unwrap(),
            index.search_ac("共享锚点").unwrap()
        );
        assert_eq!(
            loaded.search_bm25("alpha", 1.2, 0.75).unwrap(),
            index.search_bm25("alpha", 1.2, 0.75).unwrap()
        );
        loaded.build();
        assert_allocations(&loaded);
        loaded.clear();
        assert_allocations(&loaded);
        std::fs::remove_dir_all(root).unwrap();
    }
}
