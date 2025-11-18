// Produces eligible voter IDs to Kafka by reading voters.json periodically
const { Kafka } = require('kafkajs')
const fs = require('fs')

async function main() {
  const broker = process.env.KAFKA_BROKER || 'kafka:9092'
  const kafka = new Kafka({ clientId: 'voter-registration-service', brokers: [broker] })
  const producer = kafka.producer()
  await producer.connect()

  const seen = new Set()
  // Prevent duplicate publishes by tracking seen IDs

  function readIds() {
    try {
      const data = JSON.parse(fs.readFileSync('./voters.json', 'utf-8'))
      return Array.isArray(data) ? data : []
    } catch {
      // If file missing or invalid, return empty list
      return []
    }
  }

  async function publish(ids) {
    for (const user_id of ids) {
      const key = String(user_id)
      if (seen.has(key)) continue
      // Kafka produce: eligible_voters keyed by user_id for compaction
      await producer.send({ topic: 'eligible_voters', messages: [{ key, value: 'eligible' }] })
      seen.add(key)
    }
  }

  // Initial publish and periodic refresh
  await publish(readIds())
  setInterval(async () => { await publish(readIds()) }, 3000)
}

main().catch(err => { process.exit(1) })