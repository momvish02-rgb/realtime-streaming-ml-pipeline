const { Kafka } = require('kafkajs');
const { createClient } = require('redis');

const kafka = new Kafka({ clientId: 'fraud-detector', brokers: ['127.0.0.1:9092'] });
const consumer = kafka.consumer({ groupId: 'fraud-detection-group' });
const producer = kafka.producer();
const redisClient = createClient({ url: 'redis://127.0.0.1:6379' });

async function run() {
    await redisClient.connect();
    await consumer.connect();
    await producer.connect();
    await consumer.subscribe({ topic: 'user-events', fromBeginning: false });
    console.log("🛡️  Fraud Detection & Rate-Limiter Engine Active...");

    await consumer.run({
        eachMessage: async ({ message }) => {
            const event = JSON.parse(message.value.toString());
            const rateLimitKey = `rate:${event.username}:${event.action}`;

            // Count how many times this specific user did this specific action in a small window
            const currentClicks = await redisClient.incr(rateLimitKey);
            
            if (currentClicks === 1) {
                // Set a short 5-second window expiration for behavioral velocity tracking
                await redisClient.expire(rateLimitKey, 5);
            }

            // If a user triggers the same event more than twice inside 5 seconds, flag it as fraud spamming!
            if (currentClicks > 2) {
                console.log(`⚠️  FRAUD ALERT: ${event.username} is spamming ${event.action}! (${currentClicks} times)`);
                
                const fraudAlert = {
                    username: event.username,
                    violation: `VELOCITY_LIMIT_EXCEEDED`,
                    action_flooded: event.action,
                    severity: 'CRITICAL',
                    timestamp: Date.now()
                };

                // Push this notification forward to a dedicated high-priority stream queue
                await producer.send({
                    topic: 'high-risk-alerts',
                    messages: [{ value: JSON.stringify(fraudAlert) }]
                });
                console.log(`📣 [Stream Out] Distributed fraud alert event payload to 'high-risk-alerts' topic.`);
            }
        },
    });
}
run().catch(console.error);
