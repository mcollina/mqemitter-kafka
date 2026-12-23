import { describe, expect, it } from 'tstyche'
import mqEmitterKafka, { type Message, type MQEmitterKafka, MQEmitterKafkaPrefix } from './mqemitter-kafka.js'

describe('MQEmitterKafka', () => {
  describe('constructor', () => {
    it('returns an instance', () => {
      expect(mqEmitterKafka()).type.toBe<MQEmitterKafka>()
      expect(new MQEmitterKafkaPrefix('prefix/')).type.toBe<MQEmitterKafka>()
    })

    it('accepts MQEmitter, own and Kafka options', () => {
      expect(
        mqEmitterKafka({
          concurrency: 10,
          matchEmptyLevels: true,
          separator: '/',
          wildcardOne: '+',
          wildcardSome: '#',
          topic: 'events',
          partitions: 3,
          partitionBy: ['devices/:id/#', 'users/:id'],
          bootstrapBrokers: ['localhost:9092'],
          sasl: { mechanism: 'PLAIN', username: 'user', password: 'pass' },
          producer: { compression: 'gzip' },
          consumer: { maxWaitTime: 100 }
        })
      ).type.toBe<MQEmitterKafka>()
    })

    it('rejects a custom groupId', () => {
      expect(mqEmitterKafka).type.not.toBeCallableWith({ consumer: { groupId: 'shared' } })
    })
  })

  describe('methods', () => {
    function listener (_message: Message, _done: () => void) {}

    it('are typed', () => {
      expect(mqEmitterKafka().on('topic', listener)).type.toBe<MQEmitterKafka>()
      expect(mqEmitterKafka().removeListener('topic', listener)).type.toBe<void>()
      expect(mqEmitterKafka().emit).type.not.toBeCallableWith(null)
      expect(mqEmitterKafka().emit({ topic: 'test', prop1: 'prop1' })).type.toBe<void>()
      expect(mqEmitterKafka().close(() => null)).type.toBe<void>()
    })
  })
})
