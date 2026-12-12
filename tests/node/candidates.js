'use strict'

const assert = require('node:assert/strict')
const path = require('node:path')
const fixture = require('../contracts/candidates.json')
const { invalid } = require('./input_errors')

const groups = fixture.groups.map(({ group_id, ids }) => ({ groupId: group_id, ids }))
const hits = fixture.expected.map(({ node_id, score }) => ({ nodeId: node_id, score: Math.fround(score) }))
const grouped = fixture.expected_groups.map(({ group_id, node_id, score }) =>
  ({ groupId: group_id, nodeId: node_id, score: Math.fround(score) }))

function checkResults(db) {
  const query = new Float32Array([99, ...fixture.query]).subarray(1)
  assert.deepEqual(db.searchCandidates(fixture.query, fixture.ids), hits)
  assert.deepEqual(db.searchGroupedCandidates(query, groups), grouped)
  assert.deepEqual(db.searchCandidates(query, fixture.ids, { minScore: 0 }), hits.slice(0, 2))
  assert.deepEqual(db.searchGroupedCandidates(fixture.query, groups, { topK: 2, minScore: null }), grouped.slice(0, 2))
  assert.deepEqual(db.searchCandidates(query, [], {}), [])
  assert.deepEqual(db.searchGroupedCandidates(query, []), [])
  // 默认仅返回前五条，同分节点按 ID 升序。
  assert.deepEqual(db.searchCandidates(query, [6, 5, 4, 3, 2, 1]), [
    { nodeId: 1, score: 1 }, { nodeId: 5, score: 1 }, { nodeId: 6, score: 1 }, ...hits.slice(0, 2),
  ])
  assert.deepEqual(db.searchGroupedCandidates(query, [{ groupId: Number.MAX_SAFE_INTEGER, ids: [1] }]),
    [{ groupId: Number.MAX_SAFE_INTEGER, nodeId: 1, score: 1 }])
}

function checkArguments(db, RequestContext) {
  const query = fixture.query
  const flat = (ids, options) => db.searchCandidates(query, ids, options)
  const byGroup = (groups, options) => db.searchGroupedCandidates(query, groups, options)
  for (const value of [null, true, '1', 1n, -1, 1.5, NaN, Infinity, 2 ** 53]) {
    assert.throws(() => flat([value]), invalid('/ids/0'))
    assert.throws(() => byGroup([{ groupId: value, ids: [1] }]), invalid('/groups/0/groupId'))
    assert.throws(() => byGroup([{ groupId: 0, ids: [1, value] }]), invalid('/groups/0/ids/1'))
    assert.throws(() => flat([1], { topK: value }), invalid('topK'))
    assert.throws(() => byGroup([], { maxCandidates: value }), invalid('maxCandidates'))
  }
  for (const value of [NaN, -Infinity, Infinity, Number.MAX_VALUE, false, '1', 1n]) {
    assert.throws(() => flat([1], { minScore: value }), invalid('minScore'))
  }
  for (const value of [null, 0, [], new Date(), 'options', new Float32Array(0)]) {
    assert.throws(() => flat([1], value), invalid('config'))
  }
  assert.throws(() => flat([0]), invalid('/ids/0'))
  assert.throws(() => flat([], { topK: 0 }), invalid('topK'))
  assert.throws(() => byGroup([], { maxCandidates: 0 }), invalid('maxCandidates'))
  assert.throws(() => db.searchCandidates([1, '0'], [1]), invalid('/queryVector/1'))
  assert.throws(() => db.searchGroupedCandidates([NaN, 0], []), { code: 'TDB_INVALID_VECTOR' })
  assert.throws(() => flat([1], { top_k: 1 }), invalid('/config/top_k'))
  assert.throws(() => byGroup([{ groupId: 0, ids: [], extra: true }]), invalid('/groups/0/extra'))
  assert.throws(() => byGroup([{ groupId: 0 }]), invalid('/groups/0/ids'))
  assert.throws(() => byGroup([[]]), invalid('/groups/0'))
  assert.throws(() => flat(new Uint32Array([1])), invalid('ids'))
  assert.throws(() => byGroup({}), invalid('groups'))
  for (const vector of [new Float32Array(0), new Float32Array(4), new Float64Array(2),
    new Float32Array(new SharedArrayBuffer(8)), new BigUint64Array(2)]) {
    assert.throws(() => db.searchCandidates(vector, [1]), invalid('queryVector'))
  }
  const context = new RequestContext('candidates')
  context.cancel()
  assert.throws(() => context.run(() => flat([1])), { code: 'TDB_QUERY_CANCELLED' })
  assert.throws(() => context.run(() => byGroup(groups)), { code: 'TDB_QUERY_CANCELLED' })
}

function checkBudgets(db) {
  // 故意令首项不可读，确保先核对长度，超额数组不会发生元素转换。
  const unreadable = new Array(3)
  Object.defineProperty(unreadable, 0, { get() { assert.fail('超额数组不应读取元素') } })
  const limit = { maxCandidates: 2 }
  for (const [resource, requested, run] of [
    ['candidate_references', 3, () => db.searchCandidates(fixture.query, unreadable, limit)],
    ['candidate_groups', 3, () => db.searchGroupedCandidates(fixture.query, unreadable, limit)],
    ['candidate_references', 4, () => db.searchGroupedCandidates(fixture.query,
      [{ groupId: 0, ids: [1] }, { groupId: 0, ids: unreadable }], limit)],
    ['candidate_references', 3, () => db.searchCandidates(fixture.query, [1, 1, 1], limit)],
  ]) {
    assert.throws(run, error => {
      assert.equal(error.code, 'QueueFull')
      assert.deepEqual(error.details, { resource, requested, used: 0, limit: 2 })
      return true
    })
  }
  assert.deepEqual(db.searchGroupedCandidates(fixture.query, [{ groupId: 7, ids: [1] }, { groupId: 7, ids: [1] }], limit),
    [{ groupId: 7, nodeId: 1, score: 1 }])
}

module.exports = function runCandidates(root, { TriviumDB, RequestContext }) {
  for (const dtype of ['f32', 'f16']) {
    const file = path.join(root, 'candidates-' + dtype + '.tdb')
    const options = { dim: 2, dtype, autoBuildQuiver: false }
    const db = new TriviumDB(file, options)
    try {
      for (const node of fixture.nodes) db.insertWithId(node.id, node.vector, { visible: node.id })
      checkResults(db)
      checkArguments(db, RequestContext)
      checkBudgets(db)
    } finally { db.close() }
    assert.throws(() => db.searchCandidates(fixture.query, [1]), { code: 'TDB_DATABASE_CLOSED' })
    assert.throws(() => db.searchGroupedCandidates(fixture.query, groups), { code: 'TDB_DATABASE_CLOSED' })
    const reopened = new TriviumDB(file, { ...options, accessMode: 'readOnly' })
    try { checkResults(reopened) } finally { reopened.close() }
  }

  // 两个 128 位向量只差最低位。经 number 中转会使两个向量出现错误平分。
  const db = new TriviumDB(path.join(root, 'candidate-bits.tdb'), { dim: 2, dtype: 'u64' })
  try {
    const bits = new BigUint64Array([1n << 63n, 0n, (1n << 63n) + 1n, 0n])
    db.batchInsertWithIds([5, 9], bits, [{}, {}])
    const query = bits.subarray(2)
    assert.deepEqual(db.searchCandidates(query, [5, 9]), [{ nodeId: 9, score: 128 }, { nodeId: 5, score: 127 }])
    assert.deepEqual(db.searchGroupedCandidates(query, [{ groupId: 1, ids: [5, 9] }]),
      [{ groupId: 1, nodeId: 9, score: 128 }])
    assert.deepEqual(db.searchCandidates([2 ** 63, 0], [9, 5], { minScore: 128 }), [{ nodeId: 5, score: 128 }])
    assert.throws(() => db.searchCandidates(new Float32Array(2), [5]), invalid('queryVector'))
    assert.throws(() => db.searchCandidates([-1, 0], [5]), invalid('/queryVector/0'))
  } finally { db.close() }
}
