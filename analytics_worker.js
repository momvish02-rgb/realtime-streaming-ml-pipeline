const { Kafka } = require('kafkajs');
const { createClient } = require('redis');

const kafka = new Kafka({ clientId: 'analytics-worker', brokers: ['127.0.0.1:9092'] });
const consumer = kafka.consumer({ groupId: 'business-analytics-group' });
const redisClient = createClient({ url: 'redis://127.0.0.1:6379' });

async function run() {
    await redisClient.connect();
await redisClient.flushDb(); 
    console.log("🧹 Redis database flushed. Counters reset to 0.");    

await consumer.connect();
    await consumer.subscribe({ topic: 'user-events', fromBeginning: false });
    console.log("📊 Business Analytics Engine running...");

    await consumer.run({
        eachMessage: async ({ message }) => {
            const event = JSON.parse(message.value.toString());
            
            // 1. Increment total global events processed
            await redisClient.incr('stats:total_events');

            // 2. Track the frequency of specific actions (e.g., how many PURCHASES vs LOGINS)
            await redisClient.hIncrBy('stats:action_counts', event.action, 1);

            // 3. Keep track of the last active timestamp for this specific user
            await redisClient.hSet('stats:user_heartbeats', event.username, Date.now());

            console.log(`\n📊 [Analytics Saved] Metric aggregated for action: ${event.action}`);
            
            // Fetch fresh stats out of Redis memory cache to display live metrics
            const total = await redisClient.get('stats:total_events');
            console.log(`📈 Cumulative System Events Tracked: ${total}`);
        },
    });
}
run().catch(console.error);
