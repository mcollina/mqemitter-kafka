# mqemitter-kafka&nbsp;&nbsp;[![ci](https://github.com/mcollina/mqemitter-kafka/actions/workflows/ci.yml/badge.svg)](https://github.com/mcollina/mqemitter-kafka/actions/workflows/ci.yml)

Kafka-powered [MQEmitter](https://github.com/mcollina/mqemitter), based on
[@platformatic/kafka](https://github.com/platformatic/kafka).

See [MQEmitter](https://github.com/mcollina/mqemitter) for the actual API.

## Install

```bash
npm install @matteo.collina/mqemitter-kafka
```

It requires Node.js >= 22.22.0 or >= 24.6.0.

## Example

```js
const kafka = require('@matteo.collina/mqemitter-kafka')

const mq = kafka({
  bootstrapBrokers: ['localhost:9092']
})

mq.state.on('error', console.error)

mq.on('hello/+', function (message, cb) {
  console.log(message)
  // call callback when you are done
  // do not pass any errors, the emitter cannot handle it.
  cb()
}, function () {
  // topic is mandatory
  mq.emit({ topic: 'hello/world', payload: 'or any other fields' }, function (err) {
    // called when Kafka has acknowledged the message, or with an error
    mq.close()
  })
})
```

## How it works

- All messages go through a **single Kafka topic**. MQEmitter topics such as
  `hello/world` are matched in process, so they can contain any character, use
  wildcards, and be as many as you like. Every instance therefore reads all the
  messages, including the ones it has no listeners for.
- **Every instance receives every message.** Each one joins its own consumer
  group, with a random ID, and never commits offsets.
- Only messages emitted after an instance is ready are delivered to it. There
  is no replay after a restart. If the connection is lost, the instance continues
  from where it was, as long as the messages are still retained by Kafka.
- Messages with the same MQEmitter topic are delivered **in order**, as the topic
  is used as the record key. With more than one partition there is no order across
  different topics.
- A message may be delivered twice if the producer has to retry. Pass
  `producer: { idempotent: true }` to avoid it; the producer will then
  retry for as long as the broker is not available.
- Messages are encoded with [msgpack](https://msgpack.org), so buffers are preserved.

## API

### kafka([opts])

Creates a new instance. It accepts all the options of MQEmitter, plus:

| Option | Default | Description |
| --- | --- | --- |
| `bootstrapBrokers` | `['localhost:9092']` | Kafka brokers to connect to |
| `topic` | `'mqemitter'` | Kafka topic that carries all the messages |
| `createTopic` | `true` | Create the Kafka topic if it does not exist |
| `partitions` | `1` | Partitions of the created topic |
| `replicas` | `-1` | Replicas of the created topic. `-1` uses the default of the broker |
| `retention` | `3600000` | `retention.ms` of the created topic |
| `groupPrefix` | `'mqemitter-kafka-'` | Prefix of the consumer group ID, useful for ACLs |
| `reconnectDelay` | `1000` | Milliseconds to wait before trying again after a failure |
| `drainTimeout` | `5000` | Maximum milliseconds `close()` waits for the messages already emitted |
| `producer` | | Options for the [Producer](https://github.com/platformatic/kafka/blob/main/docs/producer.md) only |
| `consumer` | | Options for the [Consumer](https://github.com/platformatic/kafka/blob/main/docs/consumer.md) only |

`partitions`, `replicas` and `retention` have no effect on a topic that already exists.

Any other option, such as `clientId`, `tls`, `sasl` or `retries`, is passed to all
the [@platformatic/kafka](https://github.com/platformatic/kafka/blob/main/docs/base.md) clients.

When `concurrency` is set and the listeners cannot keep up, the instance stops
reading from Kafka instead of buffering messages in memory without limits.

### mq.state

An `EventEmitter` with the following events:

- `ready`: the Kafka topic exists, and everything emitted from now on is delivered.
  Messages emitted earlier are queued until then, and so are the callbacks of `on()`.
- `error`: something failed. The instance keeps trying to recover until it is closed.
  As with any `EventEmitter`, the process crashes if there is no listener.

### mq.close([cb])

Waits for the messages already emitted to be acknowledged by Kafka and delivered to the
listeners of this instance, for up to `drainTimeout` milliseconds, then disconnects.

### new MQEmitterKafkaPrefix(prefix, [opts])

Like the above, but adds `prefix` to all the topics, and removes it from the messages passed
to the listeners. Use it to share a Kafka topic between applications.

```js
const { MQEmitterKafkaPrefix } = require('@matteo.collina/mqemitter-kafka')
const mq = new MQEmitterKafkaPrefix('my-app/', { bootstrapBrokers: ['localhost:9092'] })
```

## Startup latency

Brokers wait `group.initial.rebalance.delay.ms` (3 seconds by default) before a new consumer
group starts. The first messages are delayed by that long after an instance starts, but
they are not lost.

## Development

```bash
npm run kafka # starts Kafka with Docker
npm test
```

## License

MIT
