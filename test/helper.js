'use strict'

const { randomUUID } = require('node:crypto')
const { after } = require('node:test')
const { Admin } = require('@platformatic/kafka')

const bootstrapBrokers = [process.env.KAFKA_BROKER || 'localhost:9092']

// A Kafka topic for each test file, deleted at the end, so that they can run in parallel
function createTopicName () {
  const topic = `mqemitter-test-${randomUUID()}`

  after(async () => {
    const admin = new Admin({ clientId: 'mqemitter-test', bootstrapBrokers, retries: 0 })
    await admin.deleteTopics({ topics: [topic] }).catch(() => {})
    await admin.close()
  })

  return topic
}

module.exports = { bootstrapBrokers, createTopicName }
