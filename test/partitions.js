'use strict'

const { test } = require('node:test')
const { Qlobber } = require('qlobber')
const { KeyMapper } = require('../lib/partitions')

test('keyOf', (t) => {
  const mapper = new KeyMapper(['devices/:id/#', 'telemetry/+/:id', 'tenants/:tenant/users/:user'])
  const keys = {
    'devices/42': '42',
    'devices/42/status': '42',
    'devices/42/a/b': '42',
    'telemetry/v1/42': '42',
    'telemetry/v1/42/other': 'telemetry/v1/42/other',
    'tenants/a/users/b': 'a/b',
    devices: 'devices',
    'other/42': 'other/42'
  }
  for (const [topic, key] of Object.entries(keys)) {
    t.assert.strictEqual(mapper.keyOf(topic), key, topic)
  }
})

test('keysOf', (t) => {
  const mapper = new KeyMapper(['devices/:id/#', 'telemetry/+/:id'])
  const keys = {
    'devices/42/status': ['42'],
    'devices/42/#': ['42'],
    'devices/42/+/x': ['42'],
    'telemetry/+/42': ['42'],
    'other/42': ['other/42'],
    'devices/+/status': null,
    'devices/#': null,
    'telemetry/+/42/#': null, // telemetry/v1/42/other matches no pattern
    '+/42': null,
    'other/+': null,
    '#': null
  }
  for (const [subscription, expected] of Object.entries(keys)) {
    t.assert.deepStrictEqual(mapper.keysOf(subscription), expected, subscription)
  }
})

test('rejects invalid patterns', (t) => {
  t.assert.throws(() => new KeyMapper(['devices/#']), /at least a level like :id/)
  t.assert.throws(() => new KeyMapper(['devices/#/:id']), /must be the last level/)
  t.assert.throws(() => new KeyMapper([42]), /must be a string/)
})

test('subscriptions always include the key of the topics they match', (t) => {
  // Seeded, so that failures can be reproduced
  let seed = 42
  const random = (max) => {
    seed = (Math.imul(seed, 1103515245) + 12345) >>> 0
    return (seed >>> 16) % max
  }
  const build = (words, max) => Array.from({ length: 1 + random(max) }, () => words[random(words.length)]).join('/')
  let matches = 0
  let narrowed = 0

  for (let i = 0; i < 20000; i++) {
    const patterns = Array.from({ length: 1 + random(3) }, () => {
      const pattern = [build(['a', 'b', ':x', '+'], 2), ':id', ...(random(2) ? [build(['a', ':y', '+'], 2)] : [])].join('/')
      return random(2) ? pattern + '/#' : pattern
    })
    const mapper = new KeyMapper(patterns)
    const subscription = build(['a', 'b', '', 'a', 'b', '+', '#'], 5)
    const matcher = new Qlobber({
      match_empty_levels: random(2) === 0, separator: '/', wildcard_one: '+', wildcard_some: '#', max_wildcard_somes: 5
    })
    matcher.add(subscription, true)
    const keys = mapper.keysOf(subscription)

    for (let j = 0; j < 20; j++) {
      const topic = build(['a', 'b', ''], 5)
      if (matcher.match(topic).length === 0) continue
      matches++
      if (keys === null) continue
      narrowed++
      if (!keys.includes(mapper.keyOf(topic))) {
        t.assert.fail(`"${subscription}" misses "${topic}" with ${patterns}: ${keys}`)
      }
    }
  }

  t.assert.ok(matches > 10000 && narrowed > 1000, `${matches} matches, ${narrowed} narrowed`)
})
