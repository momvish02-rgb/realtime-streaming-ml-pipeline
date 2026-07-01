const express = require('express');
const { createServer } = require('http');
const { Server } = require('socket.io');
const { createClient } = require('redis');
const path = require('path');

const app = express();
const httpServer = createServer(app);
const io = new Server(httpServer);
const redisClient = createClient({ url: 'redis://127.0.0.1:6379' });

// Serve the static HTML frontend file
app.get('/', (req, res) => {
    res.sendFile(path.join(__dirname, 'index.html'));
});

async function start() {
    await redisClient.connect();
    console.log("🖥️  Dashboard Core Server Active on http://localhost:3000");

    // Every 1 second, pull stats out of Redis and stream them to the UI
    setInterval(async () => {
        try {
            const totalEvents = await redisClient.get('stats:total_events') || 0;
            const actionCounts = await redisClient.hGetAll('stats:action_counts') || {};
            
            // Get threat metrics for our users
            const users = ['user_alex', 'user_maria', 'user_john', 'user_dev'];
            let userScores = {};
            for (const user of users) {
                const profile = await redisClient.get(`user:profile:${user}`);
                userScores[user] = profile ? JSON.parse(profile).threatScore : 20;
            }

            // Broadcast data to the connected frontend dashboard
            io.emit('metrics_update', {
                totalEvents,
                actionCounts,
                userScores
            });
        } catch (err) {
            console.error("Error fetching Redis stats:", err);
        }
    }, 1000);

    httpServer.listen(3000);
}

start().catch(console.error);
