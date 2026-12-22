'use strict'

const { test } = require('node:test')
const abstractTests = require('mqemitter/abstractTest.js')
const kafka = require('../')
const { bootstrapBrokers, createTopicName } = require('./helper')

const topic = createTopicName()

abstractTests({
  builder: (opts) => kafka({ bootstrapBrokers, topic, ...opts }),
  test
})
