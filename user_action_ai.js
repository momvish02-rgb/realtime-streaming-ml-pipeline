const { Kafka } = require('kafkajs');
const kafka = new Kafka({ clientId: 'web-frontend', brokers: ['127.0.0.1:9092'] });
const producer = kafka.producer();

const actions = ['LOGIN_SUCCESS', 'PURCHASE_COMPLETED', 'PASSWORD_FAILED', 'LOGOUT'];
const users = ['user_alex', 'user_maria', 'user_john', 'user_dev'];

async function start() {
    await producer.connect();
    console.log("🟢 Connected to Redpanda Stream Broker.");
    setInterval(async () => {
        const randomUser = users[Math.floor(Math.random() * users.length)];
        const eventPayload = {
            username: randomUser,
            action: actions[Math.floor(Math.random() * actions.length)],
            timestamp: Date.now(),
            typing_speed_ms: Math.floor(Math.random() * 200) + 20,
            device_changed: Math.random() > 0.7
        };
        await producer.send({
            topic: 'user-events',
            messages: [{ value: JSON.stringify(eventPayload) }],
        });
        console.log(`[🚀 Stream Out] Telemetry event sent for ${randomUser}`);
    }, 2000);
}
start().catch(console.error);
