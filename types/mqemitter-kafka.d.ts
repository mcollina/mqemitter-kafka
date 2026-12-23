import type { EventEmitter } from 'node:events'
import type { BaseOptions, ConsumerOptions, ProducerOptions } from '@platformatic/kafka'
import type { MQEmitter } from 'mqemitter'

declare namespace MQEmitterKafka {
  export interface MQEmitterOptions {
    concurrency?: number;
    matchEmptyLevels?: boolean;
    separator?: string;
    wildcardOne?: string;
    wildcardSome?: string;
  }

  export interface KafkaOptions extends Partial<BaseOptions> {
    /** Kafka topic that carries all the messages. Default: 'mqemitter' */
    topic?: string;
    /** Prefix of the consumer group ID, which is unique for each instance. Default: 'mqemitter-kafka-' */
    groupPrefix?: string;
    /** Create the Kafka topic if it does not exist. Default: true */
    createTopic?: boolean;
    /**
     * Patterns such as 'devices/:id/#'. Messages with the same parameters go to the same partition,
     * and only the partitions needed by the listeners are read. The first match wins.
     */
    partitionBy?: string | string[];
    /** Partitions of the created topic. Default: 16 with partitionBy, 1 otherwise */
    partitions?: number;
    /** Replicas of the created topic. Default: -1, the default of the broker */
    replicas?: number;
    /** Retention of the created topic, in milliseconds. Default: one hour */
    retention?: number;
    /** Milliseconds to wait before trying again after a failure. Default: 1000 */
    reconnectDelay?: number;
    /** Maximum milliseconds close() waits for the messages already emitted. Default: 5000 */
    drainTimeout?: number;
    /** Options for the producer only */
    producer?: Partial<ProducerOptions<Buffer, Buffer, Buffer, Buffer>>;
    /** Options for the consumer only */
    consumer?: Partial<Omit<ConsumerOptions<Buffer, Buffer, Buffer, Buffer>, 'groupId' | 'groupProtocol' | 'partitionAssigner' | 'autocommit'>>;
  }

  export type Options = MQEmitterOptions & KafkaOptions

  export type Message = Record<string, any> & { topic: string }

  export type Listener = (message: Message, done: () => void) => void

  export interface MQEmitterKafka extends MQEmitter {
    current: number;
    concurrent: number;
    readonly ready: boolean;
    readonly closing: boolean;
    readonly closed: boolean;
    /** Emits 'ready' and 'error' */
    readonly state: EventEmitter;
    on(topic: string, listener: Listener, callback?: () => void): this;
    emit(message: Message, callback?: (error?: Error) => void): void;
    removeListener(topic: string, listener: Listener, callback?: () => void): void;
    removeAllListeners(topic: string, callback?: () => void): void;
    close(callback?: () => void): void;
  }

  export const MQEmitterKafkaPrefix: {
    new (prefix: string, options?: Options): MQEmitterKafka;
    (prefix: string, options?: Options): MQEmitterKafka;
  }
}

declare function MQEmitterKafka (options?: MQEmitterKafka.Options): MQEmitterKafka.MQEmitterKafka

export = MQEmitterKafka
