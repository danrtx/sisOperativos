// Regional dashboard server: serves static UI, WebSocket; consumes RabbitMQ topic results
const express = require('express')
const amqplib = require('amqplib')
const { Server } = require('ws')

async function main() {
  const port = Number(process.env.PORT || 8091)
  const app = express()
  app.use(express.static('public'))
  const server = app.listen(port)
  const wss = new Server({ server })

  const rabbitUrl = process.env.RABBITMQ_URL || 'amqp://rabbitmq'
  const conn = await amqplib.connect(rabbitUrl)
  const ch = await conn.createChannel()
  const ex = 'live_results_regional'
  // RabbitMQ topic: consume any results.<region>
  await ch.assertExchange(ex, 'topic', { durable: false })
  const q = await ch.assertQueue('', { exclusive: true })
  await ch.bindQueue(q.queue, ex, 'results.*')
  ch.consume(q.queue, msg => {
    const routing = msg.fields.routingKey
    const region = routing.split('.')[1]
    const payload = { region, counts: JSON.parse(msg.content.toString()) }
    wss.clients.forEach(c => { if (c.readyState === 1) c.send(JSON.stringify(payload)) })
  }, { noAck: true })
}

main().catch(err => { process.exit(1) })