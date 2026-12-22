'use strict'

const { test } = require('node:test')
const abstractTests = require('mqemitter/abstractTest.js')
const { MQEmitterKafkaPrefix } = require('../')
const { bootstrapBrokers, createTopicName } = require('./helper')

const topic = createTopicName()

abstractTests({
  builder: (opts) => new MQEmitterKafkaPrefix('some_prefix/', { bootstrapBrokers, topic, ...opts }),
  test
})
