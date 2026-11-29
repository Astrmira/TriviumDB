//! 以只读倒排游标合并位图，查询内存只随不同操作数及其嵌套层数增长。
use super::{Filter, MemTable, NodeId, VectorType};
use roaring::RoaringTreemap;
use std::{cmp::Reverse, collections::BinaryHeap};

type Ids<'a> = Box<dyn Iterator<Item = NodeId> + 'a>;

pub(crate) enum Expression<'a> {
    Posting(&'a RoaringTreemap),
    Empty,
    Union(Vec<Self>),
    Intersection(Vec<Self>),
    Complement(Box<Self>),
}

fn leaf(filter: &Filter) -> Option<(&str, &[serde_json::Value], bool)> {
    match filter {
        Filter::Eq(field, v) | Filter::Ne(field, v) => Some((
            field,
            std::slice::from_ref(v),
            matches!(filter, Filter::Ne(..)),
        )),
        Filter::In(field, vs) | Filter::Nin(field, vs) if !vs.is_empty() => {
            Some((field, vs, matches!(filter, Filter::Nin(..))))
        }
        _ => None,
    }
}

impl<'a> Expression<'a> {
    pub(crate) fn compile<T: VectorType, E>(
        filter: &Filter,
        mt: &'a MemTable<T>,
        admit: &mut impl FnMut(&str) -> Result<(), E>,
    ) -> Result<Option<Self>, E> {
        if let Filter::And(filters) | Filter::Or(filters) = filter {
            let union = matches!(filter, Filter::Or(_));
            if filters.is_empty() {
                return Ok(union.then_some(Self::Empty));
            }
            let mut children = Vec::new();
            let mut seen = std::collections::HashSet::new();
            for child in filters {
                if let Some(key) = leaf(child)
                    && !seen.insert(key)
                {
                    continue;
                }
                let Some(child) = Self::compile(child, mt, admit)? else {
                    return Ok(None);
                };
                children.push(child);
            }
            if children.len() == 1 {
                return Ok(children.pop());
            }
            if !union {
                children.sort_by_key(Self::upper_bound);
            }
            return Ok(Some(if union {
                Self::Union(children)
            } else {
                Self::Intersection(children)
            }));
        }
        let Some((field, values, complement)) = leaf(filter) else {
            return Ok(None);
        };
        let mut postings = Vec::new();
        let mut seen = std::collections::HashSet::new();
        for value in values {
            let Some(posting) = mt.property_indexes().bitmap_posting(field, value) else {
                return Ok(None);
            };
            if let Some(posting) = posting {
                // 同一索引在本次读借用内地址稳定，重复项共享一个游标。
                let key = std::ptr::from_ref(posting);
                if !seen.contains(&key) {
                    admit(field)?;
                    seen.insert(key);
                    postings.push(Self::Posting(posting));
                }
            }
        }
        if postings.is_empty() {
            admit(field)?;
        }
        let positive = match postings.len() {
            0 => Self::Empty,
            1 => postings.pop().unwrap(),
            _ => Self::Union(postings),
        };
        Ok(Some(if complement {
            Self::Complement(Box::new(positive))
        } else {
            positive
        }))
    }

    fn upper_bound(&self) -> u64 {
        match self {
            Self::Posting(posting) => posting.len(),
            Self::Empty => 0,
            Self::Union(items) => items
                .iter()
                .fold(0u64, |n, item| n.saturating_add(item.upper_bound())),
            Self::Intersection(items) => items[0].upper_bound(),
            Self::Complement(_) => u64::MAX,
        }
    }

    fn contains(&self, id: NodeId) -> bool {
        match self {
            Self::Posting(posting) => posting.contains(id),
            Self::Empty => false,
            Self::Union(items) => items.iter().any(|p| p.contains(id)),
            Self::Intersection(items) => items.iter().all(|p| p.contains(id)),
            Self::Complement(inner) => !inner.contains(id),
        }
    }

    pub(crate) fn ids<'b, T: VectorType>(&'b self, mt: &'b MemTable<T>) -> Ids<'b> {
        match self {
            Self::Posting(posting) => Box::new(posting.iter()),
            Self::Empty => Box::new(std::iter::empty()),
            Self::Complement(inner) => {
                Box::new(mt.active_node_ids().filter(|id| !inner.contains(*id)))
            }
            Self::Intersection(items) => Box::new(
                items[0]
                    .ids(mt)
                    .filter(|id| items[1..].iter().all(|item| item.contains(*id))),
            ),
            Self::Union(items) => {
                let mut streams: Vec<_> = items.iter().map(|item| item.ids(mt)).collect();
                let mut heads: BinaryHeap<_> = streams
                    .iter_mut()
                    .enumerate()
                    .filter_map(|(index, stream)| stream.next().map(|id| Reverse((id, index))))
                    .collect();
                Box::new(std::iter::from_fn(move || {
                    let Reverse((id, _)) = *heads.peek()?;
                    while let Some(&Reverse((head, _))) = heads.peek() {
                        if head != id {
                            break;
                        }
                        let Reverse((_, index)) = heads.pop().unwrap();
                        if let Some(next) = streams[index].next() {
                            heads.push(Reverse((next, index)));
                        }
                    }
                    Some(id)
                }))
            }
        }
    }
}
