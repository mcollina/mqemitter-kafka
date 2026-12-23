'use strict'

const { randomUUID } = require('node:crypto')
const { EventEmitter, once } = require('node:events')
const { setTimeout: sleep } = require('node:timers/promises')
const { inherits } = require('node:util')
const {
  Admin,
  Consumer,
  Producer,
  ListOffsetTimestamps,
  MessagesStreamFallbackModes,
  MessagesStreamModes
} = require('@platformatic/kafka')
const MQEmitter = require('mqemitter')
const { Packr } = require('msgpackr')
const { KeyMapper, partitionOf } = require('./lib/partitions')

// Plain msgpack maps, so that any msgpack implementation can read the records
const packr = new Packr({ useRecords: false })

const MAX_BUFFERED = 1024

function MQEmitterKafka (opts) {
  if (!(this instanceof MQEmitterKafka)) {
    return new MQEmitterKafka(opts)
  }

  const {
    // MQEmitter options
    concurrency,
    matchEmptyLevels,
    separator,
    wildcardOne,
    wildcardSome,
    // Own options
    topic = 'mqemitter',
    groupPrefix = 'mqemitter-kafka-',
    createTopic = true,
    partitionBy = [],
    partitions = partitionBy.length > 0 ? 16 : 1,
    replicas = -1,
    retention = 60 * 60 * 1000,
    reconnectDelay = 1000,
    drainTimeout = 5000,
    producer,
    consumer,
    // Everything else is shared by all the Kafka clients
    ...client
  } = opts || {}

  MQEmitter.call(this, { concurrency, matchEmptyLevels, separator, wildcardOne, wildcardSome })

  this._opts = { topic, groupPrefix, createTopic, partitions, replicas, retention, reconnectDelay, drainTimeout }
  this._mapper = new KeyMapper([].concat(partitionBy), { separator, wildcardOne, wildcardSome })
  // The partitions chosen by a custom partitioner are not known when subscribing
  this._partitioner = producer?.partitioner
  if (this._partitioner && partitionBy.length > 0) {
    throw new Error('partitionBy and producer.partitioner cannot be used together')
  }

  this._clientOpts = { clientId: 'mqemitter-kafka', bootstrapBrokers: ['localhost:9092'], ...client }
  this._consumerOpts = { ...this._clientOpts, ...consumer }

  this.state = new EventEmitter()
  this.closing = false
  this.ready = false

  this._waitingReady = []
  this._abort = new AbortController()
  this._inflight = 0
  this._partitionCount = 0
  this._subscriptions = new Map() // topic => listeners
  this._subscribing = [] // callbacks waiting for new partitions
  this._updating = false
  this._changed = new AbortController() // aborted when the partitions to read change
  this._positions = new Map() // partition => next offset to read, only for the partitions being read
  this._targets = new Map() // partition => offset to reach before closing
  this._checkDrained = noop

  this._onError = (err) => {
    if (err && !this.closing) {
      this.state.emit('error', err)
    }
  }

  // orderedSends keeps concurrent emits in order, even when they are retried
  this._producer = new Producer({ orderedSends: true, ...this._clientOpts, ...producer })
  this._admin = new Admin(this._clientOpts)
  this._running = this._run()
}

inherits(MQEmitterKafka, MQEmitter)

MQEmitterKafka.prototype._run = async function () {
  // Leave the constructor first, so that listeners can be added to this.state
  await null

  await this._retry(() => this._untilClosed(this._setup()))
  if (this.closed) return

  this.ready = true
  this._flushWaiting()
  this.state.emit('ready')

  await this._retry(() => this._consume())
}

// Runs fn until it succeeds or the emitter is closed
MQEmitterKafka.prototype._retry = async function (fn) {
  while (!this.closed) {
    let error
    try {
      await fn()
      return
    } catch (err) {
      error = err
    }

    if (this.closed) return

    // Do not let a throwing 'error' listener, or a missing one, break this loop
    process.nextTick(this._onError, error)
    await sleep(this._opts.reconnectDelay, null, { signal: this._abort.signal }).catch(noop)
  }
}

// Kafka clients keep retrying after they are closed, do not wait for them
MQEmitterKafka.prototype._untilClosed = function (promise) {
  return Promise.race([
    promise,
    aborted(this._abort.signal).then(() => { throw new Error('mqemitter-kafka is closed') })
  ])
}

// Makes sure the topic exists and records where it ends. Everything produced
// from now on is delivered, even if the consumer has yet to join its group.
MQEmitterKafka.prototype._setup = async function () {
  const { topic, createTopic, partitions, replicas, retention } = this._opts

  if (createTopic) {
    try {
      await this._admin.createTopics({
        topics: [topic],
        partitions,
        replicas,
        configs: [{ name: 'retention.ms', value: String(retention) }]
      })
    } catch (err) {
      if (!hasApiError(err, 'TOPIC_ALREADY_EXISTS')) throw err
    }
  }

  if (this.closed) return

  // It also warms up the producer, as sends are only ordered for known topics
  const metadata = await this._producer.metadata({ topics: [topic] })
  const count = metadata.topics.get(topic).partitionsCount
  const offsets = await this._endOffsets(range(count))

  this._partitionCount = count
  for (const partition of this._wantedPartitions()) {
    this._positions.set(partition, offsets.get(partition))
  }
}

MQEmitterKafka.prototype._endOffsets = async function (partitions) {
  const [{ partitions: offsets }] = await this._admin.listOffsets({
    topics: [{
      name: this._opts.topic,
      partitions: partitions.map((partitionIndex) => ({
        partitionIndex,
        timestamp: ListOffsetTimestamps.LATEST
      }))
    }]
  })

  return new Map(offsets.map(({ partitionIndex, offset }) => [partitionIndex, offset]))
}

// The partitions that can have messages for a subscription
MQEmitterKafka.prototype._partitionsOf = function (topic) {
  const keys = this._partitioner ? null : this._mapper.keysOf(topic)
  return keys ? keys.map((key) => partitionOf(key, this._partitionCount)) : range(this._partitionCount)
}

MQEmitterKafka.prototype._wantedPartitions = function () {
  const wanted = new Set()
  for (const topic of this._subscriptions.keys()) {
    for (const partition of this._partitionsOf(topic)) wanted.add(partition)
    if (wanted.size === this._partitionCount) break
  }
  return wanted
}

MQEmitterKafka.prototype._subscribe = function (topic, done) {
  if (this.closed || this._partitionsOf(topic).every((partition) => this._positions.has(partition))) {
    setImmediate(done)
    return
  }

  this._subscribing.push(done)
  if (!this._updating) {
    this._updating = true
    this._updatePartitions()
  }
}

// Starts reading the partitions of the new subscriptions. The ones which are no
// longer needed are only dropped here, to avoid a rebalance when unsubscribing.
MQEmitterKafka.prototype._updatePartitions = async function () {
  await null // handle together all the calls to on() of this tick

  while (this._subscribing.length > 0) {
    const callbacks = this._subscribing
    this._subscribing = []

    await this._retry(async () => {
      const missing = [...this._wantedPartitions()].filter((partition) => !this._positions.has(partition))
      if (missing.length === 0) return

      for (const [partition, offset] of await this._untilClosed(this._endOffsets(missing))) {
        this._positions.set(partition, offset)
      }

      const wanted = this._wantedPartitions()
      for (const partition of this._positions.keys()) {
        if (!wanted.has(partition)) this._positions.delete(partition)
      }

      this._changed.abort()
    })

    for (const done of callbacks) setImmediate(done)
  }

  this._updating = false
}

// Every instance must receive every message it is subscribed to, so each one has
// its own group. Nothing is committed: positions are only kept in memory.
MQEmitterKafka.prototype._consume = async function () {
  const { topic, groupPrefix, reconnectDelay } = this._opts

  while (this._positions.size === 0) {
    this._changed = new AbortController()
    await aborted(AbortSignal.any([this._changed.signal, this._abort.signal]))
    if (this.closed) return
  }

  const consumer = new Consumer({
    recoverFetchErrors: true,
    groupLostRejoinDelay: reconnectDelay,
    ...this._consumerOpts,
    groupId: groupPrefix + randomUUID(),
    groupProtocol: 'classic',
    autocommit: false,
    partitionAssigner: (memberId, members, topics, metadata) => {
      // Include the partitions added to the topic after the start
      const partitions = this._positions.size >= this._partitionCount
        ? range(metadata.topics.get(topic).partitionsCount)
        : [...this._positions.keys()]
      return [{ memberId, assignments: new Map([[topic, { topic, partitions }]]) }]
    }
  })
  consumer.on('error', this._onError)

  try {
    while (!this.closed) {
      await this._read(consumer)
    }
  } finally {
    await consumer.close(true).catch(noop)
  }
}

// Reads the current partitions until they change
MQEmitterKafka.prototype._read = async function (consumer) {
  const { topic } = this._opts
  const { signal } = this._changed = new AbortController()

  const stream = await consumer.consume({
    topics: [topic],
    mode: MessagesStreamModes.MANUAL,
    // Used by partitions added later, and by positions removed by the retention
    fallbackMode: MessagesStreamFallbackModes.EARLIEST,
    offsets: Array.from(this._positions, ([partition, offset]) => ({ topic, partition, offset }))
  })

  stream.on('fetchError', this._onError)
  stream.on('partitionError', this._onError)
  stream.on('data', (record) => this._onRecord(stream, record))

  // Rejects if the stream fails
  const closed = once(stream, 'close', { signal: this._abort.signal })
  const stop = () => stream.close().catch(noop)
  if (signal.aborted) {
    stop()
  } else {
    signal.addEventListener('abort', stop, { once: true })
  }

  await closed
  if (!signal.aborted) {
    throw new Error('mqemitter-kafka consumer stream closed')
  }
}

MQEmitterKafka.prototype._onRecord = function (stream, record) {
  if (this.closed) return

  // A stream which is being replaced can still have some records buffered
  const { partition, offset } = record
  const position = this._positions.get(partition)
  if (position === undefined ? partition < this._partitionCount : offset < position) return

  this._positions.set(partition, offset + 1n)

  let msg
  try {
    msg = packr.unpack(record.value)
    if (typeof msg?.topic !== 'string') {
      throw new TypeError('missing topic')
    }
  } catch (cause) {
    this._checkDrained()
    this._onError(new Error(`Invalid message at offset ${offset} of partition ${partition}`, { cause }))
    return
  }

  MQEmitter.prototype.emit.call(this, msg, () => {
    if (stream.isPaused() && this.length < MAX_BUFFERED) {
      stream.resume()
    }
  })

  // Messages only queue up when concurrency is set. Leave them in Kafka
  // rather than buffering without limits.
  if (this.length >= MAX_BUFFERED) {
    stream.pause()
  }

  this._checkDrained()
}

MQEmitterKafka.prototype._flushWaiting = function () {
  const waiting = this._waitingReady
  this._waitingReady = []
  for (const fn of waiting) fn()
}

MQEmitterKafka.prototype._whenReady = function (fn) {
  if (this.ready || this.closed) {
    fn()
  } else {
    this._waitingReady.push(fn)
  }
}

MQEmitterKafka.prototype.on = function (topic, notify, done) {
  MQEmitter.prototype.on.call(this, topic, notify)

  const listeners = this._subscriptions.get(topic)
  if (listeners) {
    listeners.push(notify)
  } else {
    this._subscriptions.set(topic, [notify])
  }

  this._whenReady(() => this._subscribe(topic, done || noop))

  return this
}

MQEmitterKafka.prototype.removeListener = function (topic, notify, done) {
  MQEmitter.prototype.removeListener.call(this, topic, notify, done)

  const listeners = this._subscriptions.get(topic)
  const index = listeners ? listeners.lastIndexOf(notify) : -1
  if (index >= 0) {
    listeners.splice(index, 1)
    if (listeners.length === 0) this._subscriptions.delete(topic)
  }

  return this
}

MQEmitterKafka.prototype.removeAllListeners = function (topic, done) {
  MQEmitter.prototype.removeAllListeners.call(this, topic, done)
  this._subscriptions.delete(topic)
  return this
}

MQEmitterKafka.prototype.emit = function (msg, done) {
  done = done || this._onError

  if (this.closing) {
    done(new Error('mqemitter-kafka is closed'))
    return this
  }

  // Encode now, as the caller might change the message later
  let value
  try {
    value = packr.pack(msg)
  } catch (err) {
    done(err)
    return this
  }

  const { topic } = msg
  this._inflight++
  this._whenReady(() => this._send(topic, value, done))

  return this
}

MQEmitterKafka.prototype._send = function (topic, value, done) {
  const finish = (err, result) => {
    this._inflight--

    // close() waits for the local listeners of what was emitted before it
    if (!err && this._matcher.match(topic).length > 0) {
      for (const { partition, offset } of result.offsets || []) {
        const target = this._targets.get(partition)
        if (target === undefined || offset > target) {
          this._targets.set(partition, offset)
        }
      }
    }

    this._checkDrained()
    done(err || undefined)
  }

  if (this.closed) {
    finish(new Error('mqemitter-kafka is closed'))
    return
  }

  // Messages with the same key are in the same partition, in order
  const key = this._mapper.keyOf(topic)
  const message = { topic: this._opts.topic, key: Buffer.from(key), value }
  if (!this._partitioner) {
    message.partition = partitionOf(key, this._partitionCount)
  }
  this._producer.send({ messages: [message] }, finish)
}

MQEmitterKafka.prototype._isDrained = function () {
  if (this._inflight > 0) return false

  const wanted = this._wantedPartitions()
  for (const [partition, target] of this._targets) {
    if (!wanted.has(partition)) continue // the listeners were removed
    const position = this._positions.get(partition)
    if (position === undefined || position <= target) return false
  }

  return true
}

MQEmitterKafka.prototype._drain = function () {
  return new Promise((resolve) => {
    const timer = setTimeout(resolve, this._opts.drainTimeout)

    this._checkDrained = () => {
      if (this._isDrained()) {
        clearTimeout(timer)
        resolve()
      }
    }

    this._checkDrained()
  })
}

MQEmitterKafka.prototype.close = function (cb) {
  cb = cb || noop

  if (!this.closing) {
    this.closing = true
    this._closed = this._shutdown()
  }

  this._closed.then(() => MQEmitter.prototype.close.call(this, cb))

  return this
}

MQEmitterKafka.prototype._shutdown = async function () {
  await this._drain()

  this.closed = true
  this._checkDrained = noop
  this._abort.abort()
  this._flushWaiting()

  await Promise.all([
    this._running,
    this._producer.close().catch(noop),
    this._admin.close().catch(noop)
  ])
}

function hasApiError (err, apiId) {
  return err.apiId === apiId ||
    (err.errors || []).some((nested) => hasApiError(nested, apiId)) ||
    (err.cause ? hasApiError(err.cause, apiId) : false)
}

function range (count) {
  return Array.from({ length: count }, (_, i) => i)
}

async function aborted (signal) {
  if (!signal.aborted) await once(signal, 'abort')
}

function noop () {}

function MQEmitterKafkaPrefix (prefix, opts) {
  if (!(this instanceof MQEmitterKafkaPrefix)) {
    return new MQEmitterKafkaPrefix(prefix, opts)
  }

  // The patterns are relative to the prefix, like all the other topics
  if (opts?.partitionBy) {
    opts = { ...opts, partitionBy: [].concat(opts.partitionBy).map((pattern) => prefix + pattern) }
  }

  MQEmitterKafka.call(this, opts)
  this._prefix = prefix
  this._proxies = new WeakMap() // listener => proxied listener
}

inherits(MQEmitterKafkaPrefix, MQEmitterKafka)

MQEmitterKafkaPrefix.prototype._proxy = function (notify) {
  let proxy = this._proxies.get(notify)
  if (!proxy) {
    const that = this
    proxy = function (msg, cb) {
      notify.call(that, { ...msg, topic: msg.topic.slice(that._prefix.length) }, cb)
    }
    this._proxies.set(notify, proxy)
  }
  return proxy
}

MQEmitterKafkaPrefix.prototype.on = function (topic, notify, done) {
  return MQEmitterKafka.prototype.on.call(this, this._prefix + topic, this._proxy(notify), done)
}

MQEmitterKafkaPrefix.prototype.removeListener = function (topic, notify, done) {
  return MQEmitterKafka.prototype.removeListener.call(this, this._prefix + topic, this._proxy(notify), done)
}

MQEmitterKafkaPrefix.prototype.removeAllListeners = function (topic, done) {
  return MQEmitterKafka.prototype.removeAllListeners.call(this, this._prefix + topic, done)
}

MQEmitterKafkaPrefix.prototype.emit = function (msg, done) {
  return MQEmitterKafka.prototype.emit.call(this, { ...msg, topic: this._prefix + msg.topic }, done)
}

module.exports = MQEmitterKafka
module.exports.MQEmitterKafkaPrefix = MQEmitterKafkaPrefix
