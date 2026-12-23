'use strict'

const { once } = require('node:events')
const { test } = require('node:test')
const { setTimeout: sleep } = require('node:timers/promises')
const { promisify } = require('node:util')
const { Admin, Producer } = require('@platformatic/kafka')
const kafka = require('../')
const { partitionOf } = require('../lib/partitions')
const { bootstrapBrokers, createTopicName } = require('./helper')

function build (t, opts) {
  const mq = kafka({ bootstrapBrokers, ...opts })
  t.after(() => close(mq))
  return mq
}

const close = (mq) => new Promise((resolve) => mq.close(resolve))
const on = (mq, topic, fn) => new Promise((resolve) => mq.on(topic, fn, resolve))
const emit = (mq, msg) => promisify(mq.emit).call(mq, msg)

async function waitFor (fn) {
  const deadline = Date.now() + 20000
  while (!fn()) {
    if (Date.now() > deadline) throw new Error('timed out waiting for ' + fn)
    await sleep(10)
  }
}

test('delivers to every instance', async (t) => {
  const topic = createTopicName()
  const instances = [build(t, { topic }), build(t, { topic }), build(t, { topic })]
  const received = [[], [], []]

  await Promise.all(instances.map((mq, i) => on(mq, 'hello/+', (msg, cb) => {
    received[i].push(msg)
    cb()
  })))

  const msg = { topic: 'hello/world', payload: Buffer.from([0, 255, 1]), qos: 1, nested: { a: [1, null, 'b'] } }
  await emit(instances[0], msg)
  await waitFor(() => received.every((r) => r.length > 0))

  for (const r of received) {
    t.assert.deepStrictEqual(r, [msg])
  }
})

test('keeps the order of each topic with multiple partitions', async (t) => {
  const topic = createTopicName()
  const opts = { topic, partitions: 4 }
  const pub = build(t, opts)
  await once(pub.state, 'ready')
  const sub = build(t, opts)
  const received = {}
  let count = 0

  await on(sub, '#', (msg, cb) => {
    (received[msg.topic] ??= []).push(msg.n)
    count++
    cb()
  })
  t.assert.strictEqual(sub._positions.size, 4)

  for (let n = 0; n < 100; n++) {
    for (let i = 0; i < 20; i++) pub.emit({ topic: `t/${i}`, n })
  }

  await waitFor(() => count >= 2000)
  const expected = Array.from({ length: 100 }, (_, n) => n)
  t.assert.strictEqual(Object.keys(received).length, 20)
  for (const values of Object.values(received)) {
    t.assert.deepStrictEqual(values, expected)
  }
})

test('does not replay what was emitted before it started', async (t) => {
  const topic = createTopicName()
  const first = build(t, { topic })
  await emit(first, { topic: 'a', n: 1 })

  const second = build(t, { topic })
  const received = []
  await on(second, 'a', (msg, cb) => {
    received.push(msg.n)
    cb()
  })
  await emit(first, { topic: 'a', n: 2 })
  await waitFor(() => received.length > 0)
  t.assert.deepStrictEqual(received, [2])
})

test('applies backpressure when concurrency is set', async (t) => {
  const topic = createTopicName()
  const mq = build(t, { topic, concurrency: 1 })
  const total = 5000
  const received = []
  let maxLength = 0

  await on(mq, 'a', (msg, cb) => {
    maxLength = Math.max(maxLength, mq.length)
    received.push(msg.n)
    setImmediate(cb)
  })

  for (let n = 0; n < total; n++) mq.emit({ topic: 'a', n })
  await waitFor(() => received.length >= total)

  t.assert.deepStrictEqual(received, Array.from({ length: total }, (_, n) => n))
  t.assert.ok(maxLength <= 1024, `${maxLength} messages were queued`)
})

test('reports invalid records and skips them', async (t) => {
  const topic = createTopicName()
  const mq = build(t, { topic })
  const received = []
  const errors = []
  mq.state.on('error', (err) => errors.push(err))

  await on(mq, '#', (msg, cb) => {
    received.push(msg)
    cb()
  })

  const producer = new Producer({ clientId: 'test', bootstrapBrokers })
  t.after(() => producer.close())
  await producer.send({ messages: [{ topic, value: Buffer.from([0xc1]) }, { topic, value: Buffer.from([1]) }] })
  await emit(mq, { topic: 'valid' })
  await waitFor(() => received.length > 0)

  t.assert.deepStrictEqual(received, [{ topic: 'valid' }])
  t.assert.strictEqual(errors.length, 2)
  t.assert.match(errors[0].message, /^Invalid message at offset 0 of partition 0$/)
})

test('resumes without losses when the stream fails', async (t) => {
  const topic = createTopicName()
  const mq = build(t, { topic, reconnectDelay: 100 })
  const received = []
  const errors = []
  mq.state.on('error', (err) => errors.push(err.message))

  let stream
  const onRecord = mq._onRecord
  mq._onRecord = function (s, record) {
    stream = s
    onRecord.call(this, s, record)
  }

  await on(mq, 'a', (msg, cb) => {
    received.push(msg.n)
    cb()
  })
  await emit(mq, { topic: 'a', n: 1 })
  await waitFor(() => received.length === 1)

  stream.destroy(new Error('kaboom'))
  await emit(mq, { topic: 'a', n: 2 })
  await emit(mq, { topic: 'a', n: 3 })
  await waitFor(() => received.length >= 3)

  t.assert.deepStrictEqual(received, [1, 2, 3])
  t.assert.deepStrictEqual(errors, ['kaboom'])
})

test('creates the topic with the given options', async (t) => {
  const topic = createTopicName()
  const mq = build(t, { topic, partitions: 3, retention: 120000 })
  await once(mq.state, 'ready')

  const admin = new Admin({ clientId: 'test', bootstrapBrokers })
  t.after(() => admin.close())
  const metadata = await admin.metadata({ topics: [topic] })
  t.assert.strictEqual(metadata.topics.get(topic).partitionsCount, 3)
})

test('createTopic: false waits for the topic to exist', async (t) => {
  const topic = createTopicName()
  const mq = build(t, { topic, createTopic: false, retries: 0, reconnectDelay: 100 })
  const [err] = await once(mq.state, 'error')
  t.assert.ok(err)
  t.assert.strictEqual(mq.ready, false)

  mq.state.on('error', () => {})
  const ready = once(mq.state, 'ready')
  build(t, { topic })
  await ready
  t.assert.ok(mq.ready)
})

test('without a broker, reports errors and close() fails the pending emits', async (t) => {
  const mq = kafka({ bootstrapBrokers: ['127.0.0.1:1'], retries: 0, reconnectDelay: 50, drainTimeout: 200 })
  const emitted = emit(mq, { topic: 'a' })
  const failed = t.assert.rejects(emitted, /mqemitter-kafka is closed/)

  const [err] = await once(mq.state, 'error')
  t.assert.ok(err)
  mq.state.on('error', () => {})

  await close(mq)
  await failed
})

test('concurrent close calls all wait for the shutdown', async (t) => {
  const mq = kafka({ bootstrapBrokers, topic: createTopicName() })
  let closed = 0
  await Promise.all([1, 2].map(async () => {
    await close(mq)
    t.assert.ok(mq.closed)
    closed++
  }))
  await close(mq)
  t.assert.strictEqual(closed, 2)
})

test('reports messages that cannot be encoded', async (t) => {
  const mq = build(t, { topic: createTopicName() })
  const msg = { topic: 'a', get payload () { throw new Error('kaboom') } }
  await t.assert.rejects(emit(mq, msg), /kaboom/)
})

test('prefix: the same listener can be used on many topics', async (t) => {
  const topic = createTopicName()
  const mq = kafka.MQEmitterKafkaPrefix('pre/', { bootstrapBrokers, topic })
  t.after(() => close(mq))
  const received = []
  const listener = (msg, cb) => {
    received.push(msg.topic)
    cb()
  }

  await on(mq, 'a', listener)
  await on(mq, 'b', listener)
  await on(mq, 'c', listener)
  await new Promise((resolve) => mq.removeListener('a', listener, resolve))

  for (const topic of ['a', 'b', 'c']) await emit(mq, { topic })
  await waitFor(() => received.length >= 2)
  t.assert.deepStrictEqual(received, ['b', 'c'])
})

test('partitionBy: only reads the partitions of the listeners', async (t) => {
  const topic = createTopicName()
  const partitionBy = ['devices/:id/#', 'telemetry/:id']
  const opts = { topic, partitionBy, partitions: 32 }
  const pub = build(t, opts)
  await once(pub.state, 'ready')
  t.assert.strictEqual(pub._positions.size, 0)

  const sub = build(t, opts)
  const read = new Set()
  const onRecord = sub._onRecord
  sub._onRecord = function (stream, record) {
    read.add(record.partition)
    onRecord.call(this, stream, record)
  }

  const received = []
  const listener = (msg, cb) => {
    received.push(`${msg.topic} ${msg.n}`)
    cb()
  }
  await on(sub, 'devices/42/#', listener)
  await on(sub, 'telemetry/42', listener)
  t.assert.deepStrictEqual([...sub._positions.keys()], [partitionOf('42', 32)])

  for (let id = 0; id < 100; id++) pub.emit({ topic: `devices/${id}/status`, n: 1 })
  // The order is kept across all the topics of a device
  pub.emit({ topic: 'telemetry/42', n: 2 })
  pub.emit({ topic: 'devices/42/cmd', n: 3 })
  await waitFor(() => received.length >= 3)

  t.assert.deepStrictEqual(received, ['devices/42/status 1', 'telemetry/42 2', 'devices/42/cmd 3'])
  t.assert.deepStrictEqual([...read], [partitionOf('42', 32)])
})

test('partitionBy: subscribing and unsubscribing while receiving loses nothing', async (t) => {
  const topic = createTopicName()
  const opts = { topic, partitionBy: 'devices/:id/#', partitions: 32 }
  const pub = build(t, opts)
  const sub = build(t, opts)
  const received = []
  let n = 0

  await once(pub.state, 'ready')
  await on(sub, 'devices/0/#', (msg, cb) => {
    received.push(msg.n)
    cb()
  })
  const timer = setInterval(() => pub.emit({ topic: 'devices/0/a', n: n++ }), 1)
  t.after(() => clearInterval(timer))

  for (let id = 1; id <= 10; id++) {
    let got = 0
    const listener = (msg, cb) => {
      got++
      cb()
    }
    await on(sub, `devices/${id}/+`, listener)
    await emit(pub, { topic: `devices/${id}/a` })
    await waitFor(() => got === 1)
    await new Promise((resolve) => sub.removeListener(`devices/${id}/+`, listener, resolve))
  }

  clearInterval(timer)
  await waitFor(() => received.length >= n)
  t.assert.deepStrictEqual(received, Array.from({ length: n }, (_, i) => i))
  t.assert.ok(sub._positions.size <= 2, 'the partitions no longer needed are dropped')

  await on(sub, '#', (msg, cb) => cb())
  t.assert.strictEqual(sub._positions.size, 32)
})

test('partitionBy: works with a prefix', async (t) => {
  const topic = createTopicName()
  const mq = new kafka.MQEmitterKafkaPrefix('app/', { bootstrapBrokers, topic, partitionBy: ['devices/:id/#'] })
  t.after(() => close(mq))
  const received = []
  await on(mq, 'devices/42/+', (msg, cb) => {
    received.push(msg.topic)
    cb()
  })
  t.assert.deepStrictEqual([...mq._positions.keys()], [partitionOf('42', 16)])
  await emit(mq, { topic: 'devices/42/a' })
  await waitFor(() => received.length > 0)
  t.assert.deepStrictEqual(received, ['devices/42/a'])
})

test('a custom partitioner is used, and all the partitions are read', async (t) => {
  const topic = createTopicName()
  const producer = { partitioner: () => 2 }
  const mq = build(t, { topic, partitions: 4, producer })
  const received = []
  await on(mq, 'a', (msg, cb) => {
    received.push(msg.topic)
    cb()
  })
  t.assert.strictEqual(mq._positions.size, 4)
  const before = mq._positions.get(2)
  await emit(mq, { topic: 'a' })
  await waitFor(() => received.length > 0)
  t.assert.strictEqual(mq._positions.get(2), before + 1n)

  t.assert.throws(() => kafka({ producer, partitionBy: 'a/:id' }), /cannot be used together/)
})

test('reads the partitions added to the topic later', async (t) => {
  const topic = createTopicName()
  const mq = build(t, { topic, partitions: 1, consumer: { metadataMaxAge: 200, maxWaitTime: 200 } })
  const received = []
  await on(mq, '#', (msg, cb) => {
    received.push(msg.topic)
    cb()
  })
  await emit(mq, { topic: 'first' })
  await waitFor(() => received.length === 1)

  const admin = new Admin({ clientId: 'test', bootstrapBrokers })
  t.after(() => admin.close())
  await admin.createPartitions({ topics: [{ name: topic, count: 2, assignments: [{ brokerIds: [1] }] }] })

  const other = build(t, { topic, producer: { partitioner: () => 1 } })
  await emit(other, { topic: 'second' })
  await waitFor(() => received.length === 2)
  t.assert.deepStrictEqual(received, ['first', 'second'])
})
