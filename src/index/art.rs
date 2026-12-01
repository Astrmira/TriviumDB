//! Safe Rust 实现的 Adaptive Radix Tree。
//!
//! 节点按实际扇出在 Node4/16/48/256 之间扩缩，叶端保存完整键以处理前缀终止和
//! 防止压缩路径误命中。遍历按无符号字节序稳定输出，因此既可服务单字段范围/前缀
//! 查询，也可承载复合 PropertyKey；实现不使用裸指针或 unsafe。

use std::cmp::Ordering;

#[derive(Debug, Clone)]
struct Terminal<V> {
    key: Vec<u8>,
    value: V,
}

impl<V> Terminal<V> {
    // 到达叶子前的字节已由分支和边验证，定长键经最后一条边命中时只需核对长度。
    fn matches_suffix(&self, key: &[u8], offset: usize) -> bool {
        self.key.len() == key.len() && (offset == key.len() || self.key[offset..] == key[offset..])
    }
}

#[derive(Debug, Clone)]
struct SmallNode<V, const CAPACITY: usize> {
    keys: [u8; CAPACITY],
    children: [Option<Box<ArtNode<V>>>; CAPACITY],
    len: usize,
}

impl<V, const CAPACITY: usize> Default for SmallNode<V, CAPACITY> {
    fn default() -> Self {
        Self {
            keys: [0; CAPACITY],
            children: std::array::from_fn(|_| None),
            len: 0,
        }
    }
}

impl<V, const CAPACITY: usize> SmallNode<V, CAPACITY> {
    fn position(&self, edge: u8) -> Result<usize, usize> {
        self.keys[..self.len].binary_search(&edge)
    }

    fn insert(&mut self, edge: u8, child: ArtNode<V>) {
        match self.position(edge) {
            Ok(position) => self.children[position] = Some(Box::new(child)),
            Err(position) => {
                for index in (position..self.len).rev() {
                    self.keys[index + 1] = self.keys[index];
                    self.children[index + 1] = self.children[index].take();
                }
                self.keys[position] = edge;
                self.children[position] = Some(Box::new(child));
                self.len += 1;
            }
        }
    }

    fn remove(&mut self, edge: u8) -> Option<Box<ArtNode<V>>> {
        let position = self.position(edge).ok()?;
        let removed = self.children[position].take();
        for index in position + 1..self.len {
            self.keys[index - 1] = self.keys[index];
            self.children[index - 1] = self.children[index].take();
        }
        self.len -= 1;
        self.children[self.len] = None;
        removed
    }
}

fn set_occupied(bitmap: &mut [u64; 4], edge: u8, occupied: bool) {
    let word = usize::from(edge) / 64;
    let bit = u32::from(edge % 64);
    if occupied {
        bitmap[word] |= 1u64 << bit;
    } else {
        bitmap[word] &= !(1u64 << bit);
    }
}

#[derive(Debug, Clone)]
struct Node48<V> {
    index: Box<[u8; 256]>,
    occupied: [u64; 4],
    children: [Option<Box<ArtNode<V>>>; 48],
    len: usize,
}

impl<V> Default for Node48<V> {
    fn default() -> Self {
        Self {
            index: Box::new([0; 256]),
            occupied: [0; 4],
            children: std::array::from_fn(|_| None),
            len: 0,
        }
    }
}

impl<V> Node48<V> {
    fn slot(&self, edge: u8) -> Option<usize> {
        let encoded = self.index[usize::from(edge)];
        (encoded != 0).then(|| usize::from(encoded - 1))
    }

    fn insert(&mut self, edge: u8, child: ArtNode<V>) {
        if let Some(slot) = self.slot(edge) {
            self.children[slot] = Some(Box::new(child));
            return;
        }
        let slot = self
            .children
            .iter()
            .position(Option::is_none)
            .expect("Node48 插入前必须有空槽位");
        self.children[slot] = Some(Box::new(child));
        self.index[usize::from(edge)] = u8::try_from(slot + 1).expect("Node48 槽位必须可编码");
        set_occupied(&mut self.occupied, edge, true);
        self.len += 1;
    }

    fn remove(&mut self, edge: u8) -> Option<Box<ArtNode<V>>> {
        let slot = self.slot(edge)?;
        self.index[usize::from(edge)] = 0;
        set_occupied(&mut self.occupied, edge, false);
        self.len -= 1;
        self.children[slot].take()
    }
}

#[derive(Debug, Clone)]
struct Node256<V> {
    children: Box<[Option<Box<ArtNode<V>>>; 256]>,
    occupied: [u64; 4],
    len: usize,
}

impl<V> Default for Node256<V> {
    fn default() -> Self {
        Self {
            children: Box::new(std::array::from_fn(|_| None)),
            occupied: [0; 4],
            len: 0,
        }
    }
}

#[derive(Debug, Clone)]
enum Children<V> {
    Node4(SmallNode<V, 4>),
    Node16(SmallNode<V, 16>),
    Node48(Box<Node48<V>>),
    Node256(Node256<V>),
}

impl<V> Default for Children<V> {
    fn default() -> Self {
        Self::Node4(SmallNode::default())
    }
}

impl<V> Children<V> {
    fn len(&self) -> usize {
        match self {
            Self::Node4(node) => node.len,
            Self::Node16(node) => node.len,
            Self::Node48(node) => node.len,
            Self::Node256(node) => node.len,
        }
    }

    fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn get(&self, edge: u8) -> Option<&ArtNode<V>> {
        match self {
            Self::Node4(node) => node.children[node.position(edge).ok()?].as_deref(),
            Self::Node16(node) => node.children[node.position(edge).ok()?].as_deref(),
            Self::Node48(node) => node.children[node.slot(edge)?].as_deref(),
            Self::Node256(node) => node.children[usize::from(edge)].as_deref(),
        }
    }

    fn get_mut(&mut self, edge: u8) -> Option<&mut ArtNode<V>> {
        match self {
            Self::Node4(node) => node.children[node.position(edge).ok()?].as_deref_mut(),
            Self::Node16(node) => node.children[node.position(edge).ok()?].as_deref_mut(),
            Self::Node48(node) => {
                let slot = node.slot(edge)?;
                node.children[slot].as_deref_mut()
            }
            Self::Node256(node) => node.children[usize::from(edge)].as_deref_mut(),
        }
    }

    fn insert(&mut self, edge: u8, child: ArtNode<V>) {
        let needs_upgrade = match self {
            Self::Node4(node) => node.len == 4 && node.position(edge).is_err(),
            Self::Node16(node) => node.len == 16 && node.position(edge).is_err(),
            Self::Node48(node) => node.len == 48 && node.slot(edge).is_none(),
            Self::Node256(_) => false,
        };
        if needs_upgrade {
            self.rebuild(self.len() + 1);
        }
        match self {
            Self::Node4(node) => node.insert(edge, child),
            Self::Node16(node) => node.insert(edge, child),
            Self::Node48(node) => node.insert(edge, child),
            Self::Node256(node) => {
                let slot = &mut node.children[usize::from(edge)];
                if slot.is_none() {
                    node.len += 1;
                    set_occupied(&mut node.occupied, edge, true);
                }
                *slot = Some(Box::new(child));
            }
        }
    }

    fn remove(&mut self, edge: u8) {
        let removed = match self {
            Self::Node4(node) => node.remove(edge),
            Self::Node16(node) => node.remove(edge),
            Self::Node48(node) => node.remove(edge),
            Self::Node256(node) => {
                let removed = node.children[usize::from(edge)].take();
                if removed.is_some() {
                    node.len -= 1;
                    set_occupied(&mut node.occupied, edge, false);
                }
                removed
            }
        };
        if removed.is_some() {
            self.rebuild(self.len());
        }
    }

    fn rebuild(&mut self, target_len: usize) {
        let target_kind = match target_len {
            0..=4 => 4,
            5..=16 => 16,
            17..=48 => 48,
            _ => 256,
        };
        let current_kind = self.kind();
        if current_kind == target_kind {
            return;
        }
        let entries = std::mem::take(self).into_entries();
        *self = match target_kind {
            4 => Self::Node4(SmallNode::default()),
            16 => Self::Node16(SmallNode::default()),
            48 => Self::Node48(Box::default()),
            _ => Self::Node256(Node256::default()),
        };
        for (edge, child) in entries {
            self.insert(edge, *child);
        }
    }

    fn kind(&self) -> u16 {
        match self {
            Self::Node4(_) => 4,
            Self::Node16(_) => 16,
            Self::Node48(_) => 48,
            Self::Node256(_) => 256,
        }
    }

    fn into_entries(self) -> Vec<(u8, Box<ArtNode<V>>)> {
        let mut output = Vec::with_capacity(self.len());
        match self {
            Self::Node4(mut node) => {
                for index in 0..node.len {
                    output.push((
                        node.keys[index],
                        node.children[index].take().expect("Node4 槽位必须存在"),
                    ));
                }
            }
            Self::Node16(mut node) => {
                for index in 0..node.len {
                    output.push((
                        node.keys[index],
                        node.children[index].take().expect("Node16 槽位必须存在"),
                    ));
                }
            }
            Self::Node48(mut node) => {
                for edge in 0u8..=u8::MAX {
                    if let Some(slot) = node.slot(edge) {
                        output.push((
                            edge,
                            node.children[slot].take().expect("Node48 槽位必须存在"),
                        ));
                    }
                }
            }
            Self::Node256(mut node) => {
                for edge in 0u8..=u8::MAX {
                    if let Some(child) = node.children[usize::from(edge)].take() {
                        output.push((edge, child));
                    }
                }
            }
        }
        output
    }

    fn iter(&self, descending: bool) -> ChildIter<'_, V> {
        let next = if descending { 255 } else { 0 };
        let kind = match self {
            Self::Node4(node) => ChildIterKind::Node4(node),
            Self::Node16(node) => ChildIterKind::Node16(node),
            Self::Node48(node) => ChildIterKind::Node48(node),
            Self::Node256(node) => ChildIterKind::Node256(node),
        };
        let next = match self {
            Self::Node4(node) => {
                if descending {
                    node.len as i16 - 1
                } else {
                    0
                }
            }
            Self::Node16(node) => {
                if descending {
                    node.len as i16 - 1
                } else {
                    0
                }
            }
            Self::Node48(_) | Self::Node256(_) => next,
        };
        let occupied = match self {
            Self::Node48(node) => node.occupied,
            Self::Node256(node) => node.occupied,
            Self::Node4(_) | Self::Node16(_) => [0; 4],
        };
        ChildIter {
            kind,
            next,
            descending,
            occupied,
        }
    }

    fn first(&self) -> Option<(u8, &ArtNode<V>)> {
        self.iter(false).next()
    }

    fn last(&self) -> Option<(u8, &ArtNode<V>)> {
        self.iter(true).next()
    }

    fn take_only_child(&mut self) -> Option<(u8, Box<ArtNode<V>>)> {
        if self.len() != 1 {
            return None;
        }
        std::mem::take(self).into_entries().pop()
    }
}

struct ChildIter<'a, V> {
    kind: ChildIterKind<'a, V>,
    next: i16,
    descending: bool,
    occupied: [u64; 4],
}

enum ChildIterKind<'a, V> {
    Node4(&'a SmallNode<V, 4>),
    Node16(&'a SmallNode<V, 16>),
    Node48(&'a Node48<V>),
    Node256(&'a Node256<V>),
}

impl<'a, V> ChildIter<'a, V> {
    fn next_dense_position(&mut self) -> Option<i16> {
        if self.descending {
            if self.next < 0 {
                return None;
            }
            let edge = self.next as usize;
            let word = edge / 64;
            let bit = edge % 64;
            let masked = self.occupied[word] & (u64::MAX >> (63 - bit));
            if masked != 0 {
                let found = word * 64 + (63 - masked.leading_zeros() as usize);
                self.next = found as i16 - 1;
                return Some(found as i16);
            }
            for word in (0..word).rev() {
                let bits = self.occupied[word];
                if bits != 0 {
                    let found = word * 64 + (63 - bits.leading_zeros() as usize);
                    self.next = found as i16 - 1;
                    return Some(found as i16);
                }
            }
            None
        } else {
            if self.next > 255 {
                return None;
            }
            let edge = self.next as usize;
            let word = edge / 64;
            let bit = edge % 64;
            let masked = self.occupied[word] & (u64::MAX << bit);
            if masked != 0 {
                let found = word * 64 + masked.trailing_zeros() as usize;
                self.next = found as i16 + 1;
                return Some(found as i16);
            }
            for word in word + 1..4 {
                let bits = self.occupied[word];
                if bits != 0 {
                    let found = word * 64 + bits.trailing_zeros() as usize;
                    self.next = found as i16 + 1;
                    return Some(found as i16);
                }
            }
            None
        }
    }
}

impl<'a, V> Iterator for ChildIter<'a, V> {
    type Item = (u8, &'a ArtNode<V>);

    fn next(&mut self) -> Option<Self::Item> {
        loop {
            let dense = matches!(
                self.kind,
                ChildIterKind::Node48(_) | ChildIterKind::Node256(_)
            );
            let position = if dense {
                self.next_dense_position()?
            } else {
                let position = self.next;
                self.next += if self.descending { -1 } else { 1 };
                position
            };
            match &self.kind {
                ChildIterKind::Node4(node) => {
                    let node = *node;
                    if position < 0 || position as usize >= node.len {
                        return None;
                    }
                    let position = position as usize;
                    return Some((
                        node.keys[position],
                        node.children[position]
                            .as_deref()
                            .expect("Node4 槽位必须存在"),
                    ));
                }
                ChildIterKind::Node16(node) => {
                    let node = *node;
                    if position < 0 || position as usize >= node.len {
                        return None;
                    }
                    let position = position as usize;
                    return Some((
                        node.keys[position],
                        node.children[position]
                            .as_deref()
                            .expect("Node16 槽位必须存在"),
                    ));
                }
                ChildIterKind::Node48(node) => {
                    let node = *node;
                    if !(0..=255).contains(&position) {
                        return None;
                    }
                    let edge = position as u8;
                    if let Some(slot) = node.slot(edge) {
                        return Some((
                            edge,
                            node.children[slot].as_deref().expect("Node48 槽位必须存在"),
                        ));
                    }
                }
                ChildIterKind::Node256(node) => {
                    let node = *node;
                    if !(0..=255).contains(&position) {
                        return None;
                    }
                    let edge = position as u8;
                    if let Some(child) = node.children[usize::from(edge)].as_deref() {
                        return Some((edge, child));
                    }
                }
            }
        }
    }
}

#[derive(Debug, Clone)]
enum Prefix {
    Inline { len: u8, bytes: [u8; 15] },
    Long(Box<[u8]>),
}

impl From<&[u8]> for Prefix {
    fn from(prefix: &[u8]) -> Self {
        let mut bytes = [0; 15];
        if prefix.len() > bytes.len() {
            return Self::Long(prefix.into());
        }
        bytes[..prefix.len()].copy_from_slice(prefix);
        Self::Inline {
            len: prefix.len() as u8,
            bytes,
        }
    }
}

impl Prefix {
    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Inline { len, bytes } => &bytes[..usize::from(*len)],
            Self::Long(bytes) => bytes,
        }
    }
}

#[derive(Debug, Clone)]
struct Branch<V> {
    prefix: Prefix,
    children: Children<V>,
}

#[derive(Debug, Clone)]
struct ArtNode<V> {
    terminal: Option<Terminal<V>>,
    // 只在出现分叉时分配。叶子的剩余路径可直接从终止键读取。
    branch: Option<Box<Branch<V>>>,
}

impl<V> ArtNode<V> {
    fn leaf(key: Vec<u8>, value: V) -> Self {
        Self {
            terminal: Some(Terminal { key, value }),
            branch: None,
        }
    }

    fn children(&self, descending: bool) -> impl Iterator<Item = (u8, &Self)> {
        self.branch
            .iter()
            .flat_map(move |branch| branch.children.iter(descending))
    }
}

#[derive(Debug, Clone)]
pub(crate) struct ArtMap<V> {
    root: Option<Box<ArtNode<V>>>,
    len: usize,
}

impl<V> Default for ArtMap<V> {
    fn default() -> Self {
        Self { root: None, len: 0 }
    }
}

impl<V> ArtMap<V> {
    #[cfg(test)]
    fn root_kind(&self) -> Option<u16> {
        self.root
            .as_deref()?
            .branch
            .as_ref()
            .map(|branch| branch.children.kind())
    }

    pub(crate) fn len(&self) -> usize {
        self.len
    }

    pub(crate) fn insert(&mut self, key: Vec<u8>, value: V) -> Option<V> {
        let replaced = match self.root.as_mut() {
            Some(root) => insert_node(root, key, 0, value),
            None => {
                self.root = Some(Box::new(ArtNode::leaf(key, value)));
                None
            }
        };
        if replaced.is_none() {
            self.len += 1;
        }
        replaced
    }

    pub(crate) fn get(&self, key: &[u8]) -> Option<&V> {
        get_node(self.root.as_deref()?, key, 0)
    }

    pub(crate) fn prefix_entries(&self, prefix: &[u8]) -> Vec<(&[u8], &V)> {
        let mut output = Vec::new();
        if let Some(node) = self
            .root
            .as_deref()
            .and_then(|root| prefix_root(root, prefix))
        {
            collect_all(node, false, &mut output, usize::MAX);
        }
        output
    }

    pub(crate) fn visit_prefix<E>(
        &self,
        prefix: &[u8],
        mut visit: impl FnMut(&V) -> Result<(), E>,
    ) -> Result<(), E> {
        let Some(node) = self
            .root
            .as_deref()
            .and_then(|root| prefix_root(root, prefix))
        else {
            return Ok(());
        };
        if let Some(entry) = &node.terminal {
            visit(&entry.value)?;
        }
        let Some(branch) = &node.branch else {
            return Ok(());
        };
        let mut stack = vec![branch.children.iter(false)];
        while let Some(children) = stack.last_mut() {
            if let Some((_, child)) = children.next() {
                if let Some(entry) = &child.terminal {
                    visit(&entry.value)?;
                }
                if let Some(branch) = &child.branch {
                    stack.push(branch.children.iter(false));
                }
            } else {
                stack.pop();
            }
        }
        Ok(())
    }

    pub(crate) fn get_mut(&mut self, key: &[u8]) -> Option<&mut V> {
        get_mut_node(self.root.as_deref_mut()?, key, 0)
    }

    pub(crate) fn remove(&mut self, key: &[u8]) -> Option<V> {
        let root = self.root.as_mut()?;
        let removed = remove_node(root, key, 0);
        if removed.is_some() {
            self.len -= 1;
            if self.len == 0 {
                self.root = None;
            }
        }
        removed
    }

    pub(crate) fn entries(&self, descending: bool) -> Vec<(&[u8], &V)> {
        let mut output = Vec::with_capacity(self.len);
        if let Some(root) = self.root.as_deref() {
            collect_all(root, descending, &mut output, usize::MAX);
        }
        output
    }

    /// 保持每层一个子游标，调用方在取得足够的合格行后可以直接停止。
    pub(crate) fn iter_values(
        &self,
        descending: bool,
        range: Option<(Vec<u8>, Ordering, bool)>,
    ) -> impl Iterator<Item = &V> {
        let include = |key: &[u8], range: &Option<(Vec<u8>, Ordering, bool)>| {
            range.as_ref().is_none_or(|(bound, order, inclusive)| {
                key.first() == bound.first() && key_matches(key, bound, *order, *inclusive)
            })
        };
        let mut stack = Vec::new();
        if let Some(root) = self.root.as_deref() {
            stack.push((root.terminal.as_ref(), root.children(descending)));
        }
        std::iter::from_fn(move || {
            loop {
                let (terminal, children) = stack.last_mut()?;
                if !descending
                    && let Some(entry) = terminal.take()
                    && include(&entry.key, &range)
                {
                    return Some(&entry.value);
                }
                if let Some((_, child)) = children.next() {
                    if range.as_ref().is_some_and(|(bound, order, inclusive)| {
                        first_key(child).is_some_and(|first| first.first() > bound.first())
                            || last_key(child).is_some_and(|last| last.first() < bound.first())
                            || subtree_relation(child, bound, *order, *inclusive) == Some(false)
                    }) {
                        continue;
                    }
                    stack.push((child.terminal.as_ref(), child.children(descending)));
                } else if let Some(entry) = terminal.take()
                    && include(&entry.key, &range)
                {
                    return Some(&entry.value);
                } else {
                    stack.pop();
                }
            }
        })
    }

    pub(crate) fn ordered_values(&self, descending: bool, limit: usize) -> Vec<&V> {
        let mut output = Vec::with_capacity(limit.min(self.len));
        if let Some(root) = self.root.as_deref() {
            collect_all_values(root, descending, &mut output, limit);
        }
        output
    }

    #[cfg(test)]
    pub(crate) fn range_values(
        &self,
        bound: &[u8],
        ordering: Ordering,
        inclusive: bool,
        descending: bool,
        limit: usize,
    ) -> Vec<&V> {
        let mut output = Vec::with_capacity(limit.min(self.len));
        if let Some(root) = self.root.as_deref() {
            collect_range_values(
                root,
                bound,
                ordering,
                inclusive,
                descending,
                &mut output,
                limit,
                None,
            );
        }
        output
    }
    /// 将类型前缀约束下推到树遍历，跨类型子树在候选截断前被排除。
    pub(crate) fn range_values_in_kind(
        &self,
        bound: &[u8],
        ordering: Ordering,
        inclusive: bool,
        descending: bool,
        limit: usize,
        kind: u8,
    ) -> Vec<&V> {
        let mut output = Vec::with_capacity(limit.min(self.len));
        if let Some(root) = self.root.as_deref() {
            collect_range_values(
                root,
                bound,
                ordering,
                inclusive,
                descending,
                &mut output,
                limit,
                Some(kind),
            );
        }
        output
    }
}

fn common_prefix(left: &[u8], right: &[u8]) -> usize {
    left.iter().zip(right).take_while(|(a, b)| a == b).count()
}

fn insert_node<V>(node: &mut ArtNode<V>, key: Vec<u8>, offset: usize, value: V) -> Option<V> {
    let path = match (&node.branch, &node.terminal) {
        (Some(branch), _) => branch.prefix.as_slice(),
        (None, Some(entry)) => &entry.key[offset..],
        (None, None) => {
            *node = ArtNode::leaf(key, value);
            return None;
        }
    };
    let shared = common_prefix(path, &key[offset..]);
    let end = offset + shared;
    if shared == path.len() {
        if end == key.len() {
            return node
                .terminal
                .replace(Terminal { key, value })
                .map(|entry| entry.value);
        }
        let branch = node.branch.get_or_insert_with(|| {
            Box::new(Branch {
                prefix: Prefix::from(&key[offset..end]),
                children: Children::default(),
            })
        });
        let edge = key[end];
        return if let Some(child) = branch.children.get_mut(edge) {
            insert_node(child, key, end + 1, value)
        } else {
            branch.children.insert(edge, ArtNode::leaf(key, value));
            None
        };
    }

    let old_edge = path[shared];
    let mut children = Children::default();
    let mut old_branch = node.branch.take();
    if let Some(branch) = &mut old_branch {
        branch.prefix = Prefix::from(&branch.prefix.as_slice()[shared + 1..]);
    }
    children.insert(
        old_edge,
        ArtNode {
            terminal: node.terminal.take(),
            branch: old_branch,
        },
    );
    let prefix = Prefix::from(&key[offset..end]);
    if end == key.len() {
        node.terminal = Some(Terminal { key, value });
    } else {
        children.insert(key[end], ArtNode::leaf(key, value));
    }
    node.branch = Some(Box::new(Branch { prefix, children }));
    None
}

fn get_node<'a, V>(mut node: &'a ArtNode<V>, key: &[u8], mut offset: usize) -> Option<&'a V> {
    while let Some(branch) = &node.branch {
        let prefix = branch.prefix.as_slice();
        if !key[offset..].starts_with(prefix) {
            return None;
        }
        offset += prefix.len();
        let Some(&edge) = key.get(offset) else {
            return node.terminal.as_ref().map(|entry| &entry.value);
        };
        node = branch.children.get(edge)?;
        offset += 1;
    }
    node.terminal
        .as_ref()
        .filter(|entry| entry.matches_suffix(key, offset))
        .map(|entry| &entry.value)
}

fn prefix_root<'a, V>(mut node: &'a ArtNode<V>, prefix: &[u8]) -> Option<&'a ArtNode<V>> {
    let mut remaining = prefix;
    while let Some(branch) = &node.branch {
        let path = branch.prefix.as_slice();
        let shared = common_prefix(path, remaining);
        if shared == remaining.len() {
            return Some(node);
        }
        if shared != path.len() {
            return None;
        }
        node = branch.children.get(remaining[shared])?;
        remaining = &remaining[shared + 1..];
    }
    node.terminal
        .as_ref()
        .filter(|entry| entry.key.starts_with(prefix))
        .map(|_| node)
}

fn get_mut_node<'a, V>(node: &'a mut ArtNode<V>, key: &[u8], offset: usize) -> Option<&'a mut V> {
    if let Some(branch) = &mut node.branch {
        let prefix = branch.prefix.as_slice();
        if !key[offset..].starts_with(prefix) {
            return None;
        }
        let end = offset + prefix.len();
        return match key.get(end) {
            Some(&edge) => get_mut_node(branch.children.get_mut(edge)?, key, end + 1),
            None => node.terminal.as_mut().map(|entry| &mut entry.value),
        };
    }
    node.terminal
        .as_mut()
        .filter(|entry| entry.matches_suffix(key, offset))
        .map(|entry| &mut entry.value)
}

fn remove_node<V>(node: &mut ArtNode<V>, key: &[u8], offset: usize) -> Option<V> {
    let Some(branch) = &mut node.branch else {
        return node
            .terminal
            .take_if(|entry| entry.matches_suffix(key, offset))
            .map(|entry| entry.value);
    };
    let prefix = branch.prefix.as_slice();
    if !key[offset..].starts_with(prefix) {
        return None;
    }
    let end = offset + prefix.len();
    let removed = if let Some(&edge) = key.get(end) {
        let child = branch.children.get_mut(edge)?;
        let removed = remove_node(child, key, end + 1)?;
        if child.terminal.is_none() && child.branch.is_none() {
            branch.children.remove(edge);
        }
        removed
    } else {
        node.terminal.take()?.value
    };
    if branch.children.is_empty() {
        node.branch = None;
    } else if node.terminal.is_none()
        && let Some((edge, child)) = branch.children.take_only_child()
    {
        let mut child = *child;
        // 叶子已有完整键，只有合并两层分支时才需要拼接压缩路径。
        if let Some(next) = &mut child.branch {
            let mut joined = branch.prefix.as_slice().to_vec();
            joined.push(edge);
            joined.extend_from_slice(next.prefix.as_slice());
            next.prefix = Prefix::from(joined.as_slice());
        }
        *node = child;
    }
    Some(removed)
}

fn collect_all<'a, V>(
    node: &'a ArtNode<V>,
    descending: bool,
    output: &mut Vec<(&'a [u8], &'a V)>,
    limit: usize,
) {
    if output.len() >= limit {
        return;
    }
    if !descending && let Some(terminal) = &node.terminal {
        output.push((&terminal.key, &terminal.value));
    }
    for (_, child) in node.children(descending) {
        collect_all(child, descending, output, limit);
        if output.len() >= limit {
            break;
        }
    }
    if descending
        && output.len() < limit
        && let Some(terminal) = &node.terminal
    {
        output.push((&terminal.key, &terminal.value));
    }
}

fn collect_all_values<'a, V>(
    node: &'a ArtNode<V>,
    descending: bool,
    output: &mut Vec<&'a V>,
    limit: usize,
) {
    if output.len() >= limit {
        return;
    }
    if !descending && let Some(terminal) = &node.terminal {
        output.push(&terminal.value);
    }
    for (_, child) in node.children(descending) {
        collect_all_values(child, descending, output, limit);
        if output.len() >= limit {
            break;
        }
    }
    if descending
        && output.len() < limit
        && let Some(terminal) = &node.terminal
    {
        output.push(&terminal.value);
    }
}

fn first_key<V>(node: &ArtNode<V>) -> Option<&[u8]> {
    node.terminal
        .as_ref()
        .map(|terminal| terminal.key.as_slice())
        .or_else(|| {
            node.branch
                .as_ref()?
                .children
                .first()
                .and_then(|(_, child)| first_key(child))
        })
}

fn last_key<V>(node: &ArtNode<V>) -> Option<&[u8]> {
    node.branch
        .as_ref()
        .and_then(|branch| branch.children.last())
        .and_then(|(_, child)| last_key(child))
        .or_else(|| {
            node.terminal
                .as_ref()
                .map(|terminal| terminal.key.as_slice())
        })
}

fn key_matches(key: &[u8], bound: &[u8], ordering: Ordering, inclusive: bool) -> bool {
    let comparison = key.cmp(bound);
    match ordering {
        Ordering::Greater => {
            comparison == Ordering::Greater || inclusive && comparison == Ordering::Equal
        }
        Ordering::Less => {
            comparison == Ordering::Less || inclusive && comparison == Ordering::Equal
        }
        Ordering::Equal => comparison == Ordering::Equal,
    }
}

fn subtree_relation<V>(
    node: &ArtNode<V>,
    bound: &[u8],
    ordering: Ordering,
    inclusive: bool,
) -> Option<bool> {
    let first = first_key(node)?;
    let last = last_key(node)?;
    if key_matches(first, bound, ordering, inclusive)
        && key_matches(last, bound, ordering, inclusive)
    {
        Some(true)
    } else if !key_matches(first, bound, ordering, inclusive)
        && !key_matches(last, bound, ordering, inclusive)
        && ordering != Ordering::Equal
    {
        Some(false)
    } else {
        None
    }
}

fn collect_range_values<'a, V>(
    node: &'a ArtNode<V>,
    bound: &[u8],
    ordering: Ordering,
    inclusive: bool,
    descending: bool,
    output: &mut Vec<&'a V>,
    limit: usize,
    kind: Option<u8>,
) {
    if output.len() >= limit {
        return;
    }
    if node.branch.is_none() {
        if let Some(entry) = &node.terminal
            && kind.is_none_or(|kind| entry.key.first() == Some(&kind))
            && key_matches(&entry.key, bound, ordering, inclusive)
        {
            output.push(&entry.value);
        }
        return;
    }
    let homogeneous = if let Some(kind) = kind {
        let first = first_key(node).and_then(|key| key.first()).copied();
        let last = last_key(node).and_then(|key| key.first()).copied();
        if first.is_some_and(|first| first > kind) || last.is_some_and(|last| last < kind) {
            return;
        }
        first == Some(kind) && last == Some(kind)
    } else {
        true
    };
    match homogeneous
        .then(|| subtree_relation(node, bound, ordering, inclusive))
        .flatten()
    {
        Some(true) => {
            collect_all_values(node, descending, output, limit);
            return;
        }
        Some(false) => return,
        None => {}
    }
    if !descending {
        if let Some(terminal) = &node.terminal
            && kind.is_none_or(|kind| terminal.key.first() == Some(&kind))
            && key_matches(&terminal.key, bound, ordering, inclusive)
        {
            output.push(&terminal.value);
        }
        for (_, child) in node.children(false) {
            collect_range_values(
                child, bound, ordering, inclusive, descending, output, limit, kind,
            );
            if output.len() >= limit {
                break;
            }
        }
    } else {
        for (_, child) in node.children(true) {
            collect_range_values(
                child, bound, ordering, inclusive, descending, output, limit, kind,
            );
            if output.len() >= limit {
                break;
            }
        }
        if output.len() < limit
            && let Some(terminal) = &node.terminal
            && kind.is_none_or(|kind| terminal.key.first() == Some(&kind))
            && key_matches(&terminal.key, bound, ordering, inclusive)
        {
            output.push(&terminal.value);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::ArtMap;
    use rand::rngs::StdRng;
    use rand::{Rng, SeedableRng};
    use std::cmp::Ordering;
    use std::collections::BTreeMap;

    #[test]
    fn 长公共前缀拆分再合并后仍可按完整二进制键检索() {
        let parent = b"documents/tenant/\0/shared/";
        let first = [parent.as_slice(), b"item\0"].concat();
        let second = [parent.as_slice(), b"item\xff"].concat();
        let sibling = b"documents/tenant/\xff".to_vec();
        let keys = [&first[..], &second, parent, &sibling];
        let mut tree = ArtMap::default();
        let mut reference = BTreeMap::new();
        for (value, key) in keys.into_iter().enumerate() {
            assert_eq!(
                tree.insert(key.to_vec(), value),
                reference.insert(key.to_vec(), value)
            );
        }
        // 删除旁支后合并长路径，再删除父键和一个子键，使整棵树收缩为叶子。
        for removed in [&sibling[..], parent, &second] {
            assert_eq!(tree.remove(removed), reference.remove(removed));
            for key in keys {
                assert_eq!(tree.get(key), reference.get(key));
                for len in 0..=key.len() {
                    let prefix = &key[..len];
                    let expected: Vec<_> = reference
                        .iter()
                        .filter(|(key, _)| key.starts_with(prefix))
                        .map(|(key, value)| (key.as_slice(), value))
                        .collect();
                    assert_eq!(tree.prefix_entries(prefix), expected);
                }
            }
        }
        assert_eq!(tree.insert(first.clone(), 99), Some(0));
        assert_eq!(tree.remove(&first), Some(99));
        assert_eq!(tree.len(), 0);
    }

    #[test]
    fn art_前缀扫描与_btreemap_结果一致() {
        let mut art = ArtMap::default();
        let mut reference = BTreeMap::new();
        for (key, value) in [
            (b"ab".to_vec(), 1),
            (b"abc".to_vec(), 2),
            (b"abd".to_vec(), 3),
            (b"b".to_vec(), 4),
        ] {
            art.insert(key.clone(), value);
            reference.insert(key, value);
        }
        for prefix in [b"".as_slice(), b"a", b"ab", b"abc", b"abe", b"b"] {
            let mut actual = Vec::new();
            art.visit_prefix(prefix, |v| {
                actual.push(*v);
                Ok::<_, ()>(())
            })
            .unwrap();
            let expected = reference
                .iter()
                .filter(|(key, _)| key.starts_with(prefix))
                .map(|(_, value)| *value)
                .collect::<Vec<_>>();
            assert_eq!(actual, expected, "prefix={prefix:?}");
        }
    }

    #[test]
    fn art_稠密节点位图跨越四个字边界() {
        let mut art = ArtMap::default();
        let boundary_edges = [
            0u8, 1, 62, 63, 64, 65, 126, 127, 128, 129, 190, 191, 192, 193, 254, 255,
        ];
        for byte in boundary_edges {
            art.insert(vec![byte], byte);
        }
        for byte in 10u8..44 {
            art.insert(vec![byte], byte);
        }
        let mut expected = boundary_edges
            .into_iter()
            .chain(10u8..44)
            .collect::<Vec<_>>();
        expected.sort_unstable();
        expected.dedup();
        assert_eq!(
            art.entries(false)
                .into_iter()
                .map(|(key, _)| key[0])
                .collect::<Vec<_>>(),
            expected
        );
        let mut descending = expected.clone();
        descending.reverse();
        assert_eq!(
            art.entries(true)
                .into_iter()
                .map(|(key, _)| key[0])
                .collect::<Vec<_>>(),
            descending
        );
        for byte in [0u8, 63, 64, 127, 128, 191, 192, 255] {
            assert_eq!(art.remove(&[byte]), Some(byte));
        }
        assert_eq!(
            art.entries(false)
                .into_iter()
                .map(|(key, _)| key[0])
                .collect::<Vec<_>>(),
            expected
                .into_iter()
                .filter(|byte| ![0u8, 63, 64, 127, 128, 191, 192, 255].contains(byte))
                .collect::<Vec<_>>()
        );
    }

    #[test]
    fn art_真实节点布局跨越全部容量边界() {
        let mut art = ArtMap::default();
        for byte in 0u8..4 {
            art.insert(vec![byte], byte);
        }
        assert_eq!(art.root_kind(), Some(4));
        art.insert(vec![4], 4);
        assert_eq!(art.root_kind(), Some(16));
        for byte in 5u8..17 {
            art.insert(vec![byte], byte);
        }
        assert_eq!(art.root_kind(), Some(48));
        for byte in 17u8..49 {
            art.insert(vec![byte], byte);
        }
        assert_eq!(art.root_kind(), Some(256));

        assert_eq!(art.remove(&[48]), Some(48));
        assert_eq!(art.root_kind(), Some(48));
        for byte in (16u8..48).rev() {
            assert_eq!(art.remove(&[byte]), Some(byte));
        }
        assert_eq!(art.root_kind(), Some(16));
        for byte in (4u8..16).rev() {
            assert_eq!(art.remove(&[byte]), Some(byte));
        }
        assert_eq!(art.root_kind(), Some(4));
    }

    #[test]
    fn art_node48_删除空槽后重用映射保持有序() {
        let mut art = ArtMap::default();
        for byte in 0u8..40 {
            art.insert(vec![byte], u16::from(byte));
        }
        for byte in (1u8..40).step_by(2) {
            assert_eq!(art.remove(&[byte]), Some(u16::from(byte)));
        }
        for byte in 100u8..119 {
            art.insert(vec![byte], u16::from(byte));
        }
        let actual = art
            .entries(false)
            .into_iter()
            .map(|(key, value)| (key[0], *value))
            .collect::<Vec<_>>();
        let mut expected = (0u8..40)
            .filter(|byte| byte % 2 == 0)
            .chain(100u8..119)
            .map(|byte| (byte, u16::from(byte)))
            .collect::<Vec<_>>();
        expected.sort_unstable();
        assert_eq!(actual, expected);
        assert_eq!(art.root_kind(), Some(48));
    }

    #[test]
    fn art_节点自适应升级并在删除后收缩() {
        let mut art = ArtMap::default();
        for byte in 0u8..=200 {
            art.insert(vec![byte], byte);
        }
        assert_eq!(art.root_kind(), Some(256));
        for byte in 4u8..=200 {
            assert_eq!(art.remove(&[byte]), Some(byte));
        }
        assert_eq!(art.root_kind(), Some(4));
        assert_eq!(art.len(), 4);
    }

    #[test]
    fn art_路径压缩增删和有序遍历() {
        let mut art = ArtMap::default();
        for (index, key) in [b"abcd".as_slice(), b"abce", b"ab", b"xyz", b""]
            .into_iter()
            .enumerate()
        {
            art.insert(key.to_vec(), index);
        }
        assert_eq!(
            art.entries(false)
                .into_iter()
                .map(|(key, _)| key.to_vec())
                .collect::<Vec<_>>(),
            vec![
                b"".to_vec(),
                b"ab".to_vec(),
                b"abcd".to_vec(),
                b"abce".to_vec(),
                b"xyz".to_vec()
            ]
        );
        assert_eq!(art.remove(b"abcd"), Some(0));
        assert_eq!(art.remove(b"abce"), Some(1));
        assert_eq!(art.get_mut(b"ab"), Some(&mut 2));
        assert_eq!(art.len(), 3);
    }

    #[test]
    fn art_十万随机操作与_btreemap_差分一致() {
        let mut art = ArtMap::default();
        let mut truth = BTreeMap::new();
        let mut rng = StdRng::seed_from_u64(0xA2B0_1000);
        for operation in 0..100_000u32 {
            let key_len = rng.gen_range(0..=24);
            let key: Vec<u8> = (0..key_len).map(|_| rng.r#gen()).collect();
            match rng.gen_range(0..3) {
                0 | 1 => {
                    let value = rng.r#gen::<u64>();
                    assert_eq!(art.insert(key.clone(), value), truth.insert(key, value));
                }
                _ => assert_eq!(art.remove(&key), truth.remove(&key)),
            }
            if operation % 1_000 == 0 {
                assert_eq!(art.len(), truth.len());
                assert_eq!(
                    art.entries(false)
                        .into_iter()
                        .map(|(key, value)| (key.to_vec(), *value))
                        .collect::<Vec<_>>(),
                    truth
                        .iter()
                        .map(|(key, value)| (key.clone(), *value))
                        .collect::<Vec<_>>()
                );
            }
        }
    }

    #[test]
    fn art_范围随机差分覆盖四种边界和双向顺序() {
        let mut art = ArtMap::default();
        let mut truth = BTreeMap::new();
        let mut rng = StdRng::seed_from_u64(0xA2B0_AA55);
        for _ in 0..10_000 {
            let key = rng.r#gen::<u64>().to_be_bytes().to_vec();
            let value = rng.r#gen::<u32>();
            art.insert(key.clone(), value);
            truth.insert(key, value);
        }
        for _ in 0..1_000 {
            let bound = rng.r#gen::<u64>().to_be_bytes().to_vec();
            for ordering in [std::cmp::Ordering::Less, std::cmp::Ordering::Greater] {
                for inclusive in [false, true] {
                    for descending in [false, true] {
                        let limit = rng.gen_range(1..=100);
                        let actual: Vec<_> = art
                            .range_values(&bound, ordering, inclusive, descending, limit)
                            .into_iter()
                            .copied()
                            .collect();
                        let mut expected: Vec<_> = truth
                            .iter()
                            .filter(|(key, _)| super::key_matches(key, &bound, ordering, inclusive))
                            .map(|(_, value)| *value)
                            .collect();
                        if descending {
                            expected.reverse();
                        }
                        expected.truncate(limit);
                        assert_eq!(actual, expected);
                    }
                }
            }
        }
    }

    #[test]
    fn art_范围和降序_limit() {
        let mut art = ArtMap::default();
        for value in 0u16..300 {
            art.insert(value.to_be_bytes().to_vec(), value);
        }
        assert_eq!(
            art.range_values(&100u16.to_be_bytes(), Ordering::Greater, false, false, 3)
                .into_iter()
                .copied()
                .collect::<Vec<_>>(),
            vec![101, 102, 103]
        );
        assert_eq!(
            art.ordered_values(true, 3)
                .into_iter()
                .copied()
                .collect::<Vec<_>>(),
            vec![299, 298, 297]
        );
    }
}
