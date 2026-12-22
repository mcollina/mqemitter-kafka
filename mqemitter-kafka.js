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
    partitions = 1,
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
  this._clientOpts = { clientId: 'mqemitter-kafka', bootstrapBrokers: ['localhost:9092'], ...client }
  this._consumerOpts = { ...this._clientOpts, ...consumer }

  this.state = new EventEmitter()
  this.closing = false
  this.ready = false

  this._waitingReady = []
  this._abort = new AbortController()
  this._inflight = 0
  this._positions = new Map() // partition => next offset to read
  this._targets = new Map() // partition => offset to reach before closing
  this._checkDrained = noop

  this._onError = (err) => {
    if (err && !this.closing) {
      this.state.emit('error', err)
    }
  }

  // orderedSends keeps concurrent emits in order, even when they are retried
  this._producer = new Producer({ orderedSends: true, ...this._clientOpts, ...producer })
  this._running = this._run()
}

inherits(MQEmitterKafka, MQEmitter)

MQEmitterKafka.prototype._run = async function () {
  // Leave the constructor first, so that listeners can be added to this.state
  await null

  await this._retry(() => this._setup())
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

// Makes sure the topic exists and records where it ends. Everything produced
// from now on is delivered, even if the consumer has yet to join its group.
MQEmitterKafka.prototype._setup = async function () {
  const { topic, createTopic, partitions, replicas, retention } = this._opts
  const admin = new Admin(this._clientOpts)

  try {
    if (createTopic) {
      try {
        await admin.createTopics({
          topics: [topic],
          partitions,
          replicas,
          configs: [{ name: 'retention.ms', value: String(retention) }]
        })
      } catch (err) {
        if (!hasApiError(err, 'TOPIC_ALREADY_EXISTS')) throw err
      }
    }

    // It also warms up the producer, as sends are only ordered for known topics
    const metadata = await this._producer.metadata({ topics: [topic] })
    const count = metadata.topics.get(topic).partitionsCount

    const [{ partitions: offsets }] = await admin.listOffsets({
      topics: [{
        name: topic,
        partitions: Array.from({ length: count }, (_, partitionIndex) => ({
          partitionIndex,
          timestamp: ListOffsetTimestamps.LATEST
        }))
      }]
    })

    for (const { partitionIndex, offset } of offsets) {
      this._positions.set(partitionIndex, offset)
    }
  } finally {
    await admin.close().catch(noop)
  }
}

// Every instance must receive every message, so each one has its own group.
// Nothing is committed: positions are only kept in memory.
MQEmitterKafka.prototype._consume = async function () {
  const { topic, groupPrefix, reconnectDelay } = this._opts
  const consumer = new Consumer({
    recoverFetchErrors: true,
    groupLostRejoinDelay: reconnectDelay,
    ...this._consumerOpts,
    groupId: groupPrefix + randomUUID(),
    autocommit: false
  })
  consumer.on('error', this._onError)

  try {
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
    await once(stream, 'close', { signal: this._abort.signal })
    throw new Error('mqemitter-kafka consumer stream closed')
  } finally {
    await consumer.close(true).catch(noop)
  }
}

MQEmitterKafka.prototype._onRecord = function (stream, record) {
  if (this.closed) return

  this._positions.set(record.partition, record.offset + 1n)

  let msg
  try {
    msg = packr.unpack(record.value)
    if (typeof msg?.topic !== 'string') {
      throw new TypeError('missing topic')
    }
  } catch (cause) {
    const { partition, offset } = record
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

  if (done) {
    this._whenReady(() => setImmediate(done))
  }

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

  // The key keeps all the messages of a topic in the same partition, in order
  const messages = [{ topic: this._opts.topic, key: Buffer.from(topic), value }]
  this._producer.send({ messages }, finish)
}

MQEmitterKafka.prototype._isDrained = function () {
  if (this._inflight > 0) return false

  for (const [partition, target] of this._targets) {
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

  await Promise.all([this._running, this._producer.close().catch(noop)])
}

function hasApiError (err, apiId) {
  return err.apiId === apiId ||
    (err.errors || []).some((nested) => hasApiError(nested, apiId)) ||
    (err.cause ? hasApiError(err.cause, apiId) : false)
}

function noop () {}

function MQEmitterKafkaPrefix (prefix, opts) {
  if (!(this instanceof MQEmitterKafkaPrefix)) {
    return new MQEmitterKafkaPrefix(prefix, opts)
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
