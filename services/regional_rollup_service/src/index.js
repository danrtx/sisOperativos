// Regional counts aggregator: consumes raw votes from Kafka, publishes per-region results via RabbitMQ
const { Kafka } = require('kafkajs')
const amqplib = require('amqplib')

async function main() {
  const broker = process.env.KAFKA_BROKER || 'kafka:9092'
  const kafka = new Kafka({ clientId: 'regional-rollup-service', brokers: [broker] })
  const consumer = kafka.consumer({ groupId: 'regional-rollup-service' })
  await consumer.connect()
  // Kafka consumer: maintain rolling regional counts by candidate
  await consumer.subscribe({ topic: 'raw_votes', fromBeginning: true })

  const counts = {}
  const lastByUser = new Map()

  await consumer.run({ eachMessage: async ({ message }) => {
    const key = message.key ? message.key.toString() : ''
    const v = JSON.parse(message.value.toString())
    const prev = lastByUser.get(key)
    if (prev) {
      const pr = prev.region
      const pc = prev.candidate_id
      counts[pr] = counts[pr] || {}
      counts[pr][pc] = (counts[pr][pc] || 0) - 1
    }
    const r = v.region
    const c = v.candidate_id
    counts[r] = counts[r] || {}
    counts[r][c] = (counts[r][c] || 0) + 1
    lastByUser.set(key, v)
  } })

  const rabbitUrl = process.env.RABBITMQ_URL || 'amqp://rabbitmq'
  const conn = await amqplib.connect(rabbitUrl)
  const ch = await conn.createChannel()
  const ex = 'live_results_regional'
  // RabbitMQ topic exchange: publish each region to key results.<region>
  await ch.assertExchange(ex, 'topic', { durable: false })
  setInterval(() => {
    for (const region of Object.keys(counts)) {
      const routing = `results.${region.toLowerCase()}`
      ch.publish(ex, routing, Buffer.from(JSON.stringify(counts[region])))
    }
  }, 5000)
}

main().catch(err => { process.exit(1) })