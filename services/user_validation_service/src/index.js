// Validates users: consumes eligible IDs from Kafka and serves RabbitMQ RPC requests
const { Kafka } = require('kafkajs')
const amqplib = require('amqplib')

async function main() {
  const broker = process.env.KAFKA_BROKER || 'kafka:9092'
  const kafka = new Kafka({ clientId: 'user-validation-service', brokers: [broker] })
  const consumer = kafka.consumer({ groupId: 'user-validation-service' })
  const valid = new Set()
  await consumer.connect()
  // Kafka consumer: build a set of eligible user IDs
  await consumer.subscribe({ topic: 'eligible_voters', fromBeginning: true })
  await consumer.run({ eachMessage: async ({ message }) => { if (message.key) valid.add(message.key.toString()) } })

  const rabbitUrl = process.env.RABBITMQ_URL || 'amqp://rabbitmq'
  const conn = await amqplib.connect(rabbitUrl)
  const ch = await conn.createChannel()
  // RabbitMQ: RPC handler on user_validation_queue
  await ch.assertQueue('user_validation_queue', { durable: false })
  ch.consume('user_validation_queue', msg => {
    const body = JSON.parse(msg.content.toString())
    const res = valid.has(String(body.user_id)) ? 'valido' : 'invalido'
    ch.sendToQueue(msg.properties.replyTo, Buffer.from(res), { correlationId: msg.properties.correlationId })
    ch.ack(msg)
  })
}

main().catch(err => { process.exit(1) })