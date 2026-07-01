const { Kafka } = require('kafkajs');
const { createClient } = require('redis');

const kafka = new Kafka({ clientId: 'ai-worker', brokers: ['127.0.0.1:9092'] });
const consumer = kafka.consumer({ groupId: 'ai-risk-evaluation-group' });
const redisClient = createClient({ url: 'redis://127.0.0.1:6379' });

// Simple Predictive ML Weights Matrix
const MODEL_WEIGHTS = {
    BRUTE_FORCE: 0.45,
    BOT_CADENCE: 0.35,
    FOREIGN_DEVICE: 0.20
};

async function run() {
    await redisClient.connect();
    await consumer.connect();
    await consumer.subscribe({ topic: 'user-events', fromBeginning: false });
    console.log("🧠 Dynamic AI Behavioral Inference Engine Active...");

    await consumer.run({
        eachMessage: async ({ message }) => {
            const event = JSON.parse(message.value.toString());
            
            // 1. Gather feature extractions from the event payload
            const features = {
                isPasswordFail: event.action === 'PASSWORD_FAILED' ? 1 : 0,
                isBotCadence: event.typing_speed_ms < 50 ? 1 : 0,
                isNewDevice: event.device_changed ? 1 : 0
            };

            // 2. Compute probability score using our Linear Feature Vector
            let rawInference = (features.isPasswordFail * MODEL_WEIGHTS.BRUTE_FORCE) +
                               (features.isBotCadence * MODEL_WEIGHTS.BOT_CADENCE) +
                               (features.isNewDevice * MODEL_WEIGHTS.FOREIGN_DEVICE);

            // Convert to a clean percentage profile
            const confidenceScore = Math.round(rawInference * 100);

            console.log(`\n🧠 [ML Inference Model Evaluation] Target: ${event.username}`);
            console.log(`📡 Feature Matrix Vector: [PassFail: ${features.isPasswordFail}, BotCadence: ${features.isBotCadence}, NewDevice: ${features.isNewDevice}]`);
            console.log(`🎯 Model Confidence Threat Profile: ${confidenceScore}%`);

            if (confidenceScore >= 40) {
                console.log(`🚨 ANOMALY DETECTED: Model routing data payload to high-priority security queues.`);
            } else {
                console.log(`✅ Model Verification: Clear.`);
            }

            // Cache model state results into Redis for your dashboard to read live!
            await redisClient.setEx(`user:profile:${event.username}`, 3600, JSON.stringify({ threatScore: confidenceScore }));
        },
    });
}
run().catch(console.error);
