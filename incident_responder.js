const { Kafka } = require('kafkajs');

const kafka = new Kafka({ clientId: 'incident-responder', brokers: ['127.0.0.1:9092'] });
const consumer = kafka.consumer({ groupId: 'incident-response-group' });

async function run() {
    await consumer.connect();
    // Subscribe specifically to the fraud alerts channel
    await consumer.subscribe({ topic: 'high-risk-alerts', fromBeginning: false });
    console.log("🚨 Incident Response Dispatcher Active. Monitoring high-risk-alerts...");

    await consumer.run({
        eachMessage: async ({ message }) => {
            const alert = JSON.parse(message.value.toString());
            
            console.log(`\n🔥 [CRITICAL INCIDENT DETECTED] 🔥`);
            console.log(`📡 Dispatching immediate security broadcast...`);
            console.log(`>> User target:  ${alert.username}`);
            console.log(`>> Violation:    ${alert.violation}`);
            console.log(`>> Action Flood: ${alert.action_flooded}`);
            console.log(`📬 Simulation: Email sent to security-team@company.com with severity [${alert.severity}]`);
        },
    });
}
run().catch(console.error);
