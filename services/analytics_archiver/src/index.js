// Analytics archiver: simple Kafka consumer that logs raw_votes
const { Kafka } = require('kafkajs')

async function main() {
  const broker = process.env.KAFKA_BROKER || 'kafka:9092'
  const kafka = new Kafka({ clientId: 'analytics-archiver', brokers: [broker] })
  const consumer = kafka.consumer({ groupId: 'analytics-archiver' })
  await consumer.connect()
  // Kafka consumer: stream raw_votes for long-term storage/analysis
  await consumer.subscribe({ topic: 'raw_votes', fromBeginning: true })
  await consumer.run({ eachMessage: async ({ message }) => { console.log(message.value.toString()) } })
}

main().catch(err => { process.exit(1) })