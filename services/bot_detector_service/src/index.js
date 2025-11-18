// Bot detector: consumes raw votes (Kafka) to detect IPs with many users; produces security alerts (Kafka)
const { Kafka } = require('kafkajs')

async function main() {
  const broker = process.env.KAFKA_BROKER || 'kafka:9092'
  const kafka = new Kafka({ clientId: 'bot-detector-service', brokers: [broker] })
  const consumer = kafka.consumer({ groupId: 'bot-detector-service' })
  const producer = kafka.producer()
  await consumer.connect()
  await producer.connect()
  // Kafka consumer: build per-IP sets of recent users
  await consumer.subscribe({ topic: 'raw_votes', fromBeginning: true })

  const ipUsers = new Map()

  function cleanup() {
    const threshold = Date.now() - 60000
    for (const [ip, state] of ipUsers.entries()) {
      for (const [uid, ts] of state.users.entries()) {
        if (ts < threshold) state.users.delete(uid)
      }
      if (state.users.size === 0) ipUsers.delete(ip)
    }
  }

  setInterval(cleanup, 10000)

  await consumer.run({ eachMessage: async ({ message }) => {
    const v = JSON.parse(message.value.toString())
    const ip = v.ip_address
    const uid = String(v.user_id)
    let state = ipUsers.get(ip)
    if (!state) { state = { users: new Map() }; ipUsers.set(ip, state) }
    state.users.set(uid, Date.now())
    try { console.log(JSON.stringify({ event: 'ip_update', ip_address: ip, users: Array.from(state.users.keys()), size: state.users.size, ts: Date.now() })) } catch {}
    // If many distinct users share an IP, emit a security alert to Kafka
    if (state.users.size >= 4) {
      const payload = { ip_address: ip, user_ids: Array.from(state.users.keys()), ts: Date.now() }
      await producer.send({ topic: 'security_alerts', messages: [{ key: ip, value: JSON.stringify(payload) }] })
      try { console.log(JSON.stringify({ event: 'alert_sent', ...payload })) } catch {}
    }
  } })
}

main().catch(err => { process.exit(1) })