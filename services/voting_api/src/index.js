// HTTP API: validates users via RabbitMQ (RPC) and publishes events to Kafka
const express = require('express')
const cors = require('cors')
const { Kafka } = require('kafkajs')
const amqplib = require('amqplib')
const crypto = require('crypto')

async function main() {
  const app = express()
  app.use(cors())
  app.use(express.json())
  const port = Number(process.env.PORT || 8080)

  // Kafka producer: sends eligible_voters and raw_votes
  const broker = process.env.KAFKA_BROKER || 'kafka:9092'
  const kafka = new Kafka({ clientId: 'voting-api', brokers: [broker] })
  const producer = kafka.producer()
  await producer.connect()

  // RabbitMQ: request/reply queue for user validation (RPC)
  const rabbitUrl = process.env.RABBITMQ_URL || 'amqp://rabbitmq'
  const conn = await amqplib.connect(rabbitUrl)
  const ch = await conn.createChannel()
  await ch.assertQueue('user_validation_queue', { durable: false })
  const reply = await ch.assertQueue('', { exclusive: true })
  const pending = new Map()
  ch.consume(reply.queue, msg => {
    const resolver = pending.get(msg.properties.correlationId)
    if (resolver) {
      resolver(msg.content.toString())
      pending.delete(msg.properties.correlationId)
    }
  }, { noAck: true })

  // Endpoint: validate user via RabbitMQ; if valid, publish raw vote to Kafka
  app.post('/vote', async (req, res) => {
    const { user_id, candidate_id, region, ip_address } = req.body || {}
    if (!user_id || !candidate_id || !region || !ip_address) return res.status(400).json({ error: 'bad_request' })
    const correlationId = crypto.randomUUID()
    const response = new Promise(resolve => pending.set(correlationId, resolve))
    ch.sendToQueue('user_validation_queue', Buffer.from(JSON.stringify({ user_id })), { replyTo: reply.queue, correlationId })
    const result = await response
    if (result !== 'valido') return res.status(403).json({ status: 'rejected' })
    await producer.send({ topic: 'raw_votes', messages: [{ key: String(user_id), value: JSON.stringify({ user_id, candidate_id, region, ip_address, ts: Date.now() }) }] })
    res.json({ status: 'ok' })
  })

  // Endpoint: register user as eligible by producing to Kafka
  app.post('/register', async (req, res) => {
    const { user_id } = req.body || {}
    if (!user_id) return res.status(400).json({ error: 'bad_request' })
    await producer.send({ topic: 'eligible_voters', messages: [{ key: String(user_id), value: 'eligible' }] })
    res.json({ status: 'ok' })
  })

  app.listen(port)
}

main().catch(err => { process.exit(1) })