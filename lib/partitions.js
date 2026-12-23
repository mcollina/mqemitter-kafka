'use strict'

const { murmur2 } = require('@platformatic/kafka')

// Decides the key of each topic, and which keys a subscription can match.
//
// Patterns look like 'devices/:id/#': the values of the parameters are the key.
// The first pattern which matches a topic wins, and topics which match none
// are their own key.
class KeyMapper {
  constructor (patterns, { separator = '/', wildcardOne = '+', wildcardSome = '#' } = {}) {
    this._separator = separator
    this._one = wildcardOne
    this._some = wildcardSome
    this._patterns = patterns.map((pattern) => this._parse(pattern))
  }

  _parse (pattern) {
    if (typeof pattern !== 'string') {
      throw new TypeError('partitionBy must be a string or an array of strings')
    }

    const levels = pattern.split(this._separator)
    const open = levels.at(-1) === this._some
    if (open) levels.pop()

    if (levels.includes(this._some)) {
      throw new Error(`Invalid partitionBy "${pattern}": ${this._some} must be the last level`)
    }

    const params = []
    levels.forEach((level, i) => {
      if (level.length > 1 && level[0] === ':') params.push(i)
    })

    if (params.length === 0) {
      throw new Error(`Invalid partitionBy "${pattern}": it must have at least a level like :id`)
    }

    // null matches any level
    const literals = levels.map((level, i) => params.includes(i) || level === this._one ? null : level)
    return { literals, params, open }
  }

  keyOf (topic) {
    const levels = topic.split(this._separator)

    for (const { literals, params, open } of this._patterns) {
      if (
        (open ? levels.length >= literals.length : levels.length === literals.length) &&
        literals.every((literal, i) => literal === null || literal === levels[i])
      ) {
        return params.map((i) => levels[i]).join(this._separator)
      }
    }

    return topic
  }

  // Returns the keys of all the topics matched by a subscription, or null if they are not known
  keysOf (subscription) {
    let levels = subscription.split(this._separator)
    const some = levels.indexOf(this._some)

    if (some === -1 && !levels.includes(this._one)) {
      return [this.keyOf(subscription)]
    }

    // What follows the first # can be at any level, so it is ignored
    const open = some !== -1
    if (open) levels = levels.slice(0, some)

    const keys = []
    for (const pattern of this._patterns) {
      if (!this._overlaps(levels, open, pattern)) continue

      const values = pattern.params.map((i) => levels[i])
      if (values.some((value) => value === undefined || value === this._one)) return null
      keys.push(values.join(this._separator))

      // No topic is left for the next patterns
      if (this._covers(levels, open, pattern)) return keys
    }

    // Some topics may match no pattern
    return null
  }

  // Is there any topic matched by both?
  _overlaps (levels, open, { literals, open: patternOpen }) {
    const common = Math.min(levels.length, literals.length)
    for (let i = 0; i < common; i++) {
      if (literals[i] !== null && levels[i] !== this._one && literals[i] !== levels[i]) return false
    }

    return (levels.length <= literals.length || patternOpen) && (levels.length >= literals.length || open)
  }

  // Are all the topics of the subscription matched by the pattern?
  _covers (levels, open, { literals, open: patternOpen }) {
    if (levels.length < literals.length) return false
    if (!patternOpen && (open || levels.length > literals.length)) return false
    return literals.every((literal, i) => literal === null || literal === levels[i])
  }
}

// The same partitions as the default partitioner of @platformatic/kafka
function partitionOf (key, count) {
  return (murmur2(Buffer.from(key)) >>> 0) % count
}

module.exports = { KeyMapper, partitionOf }
