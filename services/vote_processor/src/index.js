// Global counts aggregator: consumes raw votes from Kafka, publishes live results via RabbitMQ
const { Kafka } = require('kafkajs')
const amqplib = require('amqplib')

async function main() {
  const broker = process.env.KAFKA_BROKER || 'kafka:9092'
  const kafka = new Kafka({ clientId: 'vote-processor', brokers: [broker] })
  const consumer = kafka.consumer({ groupId: 'vote-processor' })
  await consumer.connect()
  // Kafka consumer: track last vote per user and maintain global counts
  await consumer.subscribe({ topic: 'raw_votes', fromBeginning: true })

  const counts = {}
  const lastByUser = new Map()

  await consumer.run({ eachMessage: async ({ message }) => {
    const key = message.key ? message.key.toString() : ''
    const v = JSON.parse(message.value.toString())
    const prev = lastByUser.get(key)
    if (prev && prev.candidate_id) {
      const p = prev.candidate_id
      counts[p] = (counts[p] || 0) - 1
    }
    const c = v.candidate_id
    counts[c] = (counts[c] || 0) + 1
    lastByUser.set(key, v)
  } })

  const rabbitUrl = process.env.RABBITMQ_URL || 'amqp://rabbitmq'
  const conn = await amqplib.connect(rabbitUrl)
  const ch = await conn.createChannel()
  const ex = 'live_results_global'
  // RabbitMQ fanout exchange: broadcast latest counts to all dashboards
  await ch.assertExchange(ex, 'fanout', { durable: false })
  setInterval(() => {
    ch.publish(ex, '', Buffer.from(JSON.stringify(counts)))
  }, 1000)
}

main().catch(err => { process.exit(1) })