// Global dashboard server: serves static UI, WebSocket; consumes RabbitMQ results and Kafka alerts
const express = require('express')
const amqplib = require('amqplib')
const { Server } = require('ws')
const { Kafka } = require('kafkajs')

async function main() {
  const port = Number(process.env.PORT || 8090)
  const app = express()
  app.use(express.static('public'))
  const server = app.listen(port)
  // WebSocket broadcasts live updates to connected clients
  const wss = new Server({ server })

  const rabbitUrl = process.env.RABBITMQ_URL || 'amqp://rabbitmq'
  const conn = await amqplib.connect(rabbitUrl)
  const ch = await conn.createChannel()
  const ex = 'live_results_global'
  // RabbitMQ fanout: consume global counts
  await ch.assertExchange(ex, 'fanout', { durable: false })
  const q = await ch.assertQueue('', { exclusive: true })
  await ch.bindQueue(q.queue, ex, '')
  ch.consume(q.queue, msg => {
    try {
      const data = JSON.parse(msg.content.toString())
      const payload = JSON.stringify({ type: 'results', data })
      wss.clients.forEach(c => { if (c.readyState === 1) c.send(payload) })
    } catch {}
  }, { noAck: true })

  const broker = process.env.KAFKA_BROKER || 'kafka:9092'
  const kafka = new Kafka({ clientId: 'global-dashboard-worker', brokers: [broker] })
  const consumer = kafka.consumer({ groupId: 'global-dashboard-alerts' })
  // Keep a small window of recent alerts to replay on new connections
  const lastAlerts = []
  wss.on('connection', sock => {
    lastAlerts.forEach(payload => { try { sock.send(JSON.stringify({ type: 'alert', data: JSON.parse(payload) })) } catch {} })
  })
  await consumer.connect()
  await consumer.subscribe({ topic: 'security_alerts', fromBeginning: false })
  await consumer.run({ eachMessage: async ({ message }) => {
    try {
      const payload = message.value ? message.value.toString() : '{}'
      const obj = JSON.parse(payload)
      if (!obj || !obj.ip_address) return
      lastAlerts.unshift(payload)
      if (lastAlerts.length > 50) lastAlerts.pop()
      const out = JSON.stringify({ type: 'alert', data: obj })
      wss.clients.forEach(c => { if (c.readyState === 1) c.send(out) })
    } catch {}
  } })
}

main().catch(err => { process.exit(1) })