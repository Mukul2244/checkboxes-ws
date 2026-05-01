import http from 'node:http';
import path from 'node:path';

import express from 'express';
import { Server } from 'socket.io';

import { publisher, subscriber, redis } from "./redis-connection.js";

const CHECKBOX_SIZE = 100;
const CHECKBOX_STATE_KEY = "checkbox-state";

const rateLimitingMap = new Map();

async function main() {
    const PORT = process.env.PORT || 8000;

    const app = express();
    const server = http.createServer(app);

    const io = new Server();
    io.attach(server);

    await subscriber.subscribe("internal-server:checkbox:change");
    subscriber.on("message", (channel, message) => {
        if (channel === "internal-server:checkbox:change") {
            const data = JSON.parse(message);
            io.emit('server:checkbox:change', data);
        }
    });

    // socket.io handlers
    io.on('connection', (socket) => {
        console.log("Socket Connected", { id: socket.id });

        socket.on('client:checkbox:change', async (data) => {
            console.log(`Socket id : ${socket.id} - with data : ${JSON.stringify(data)}`);
            const lastOperationTime = await redis.get(`rate-limit:${socket.id}`);
            if (lastOperationTime) {
                const timeElapsed = Date.now() - lastOperationTime;
                if (timeElapsed < 5000) {
                    socket.emit("server:rate-limit", { message: "Please wait before trying again." })
                    return;
                }
            }
            await redis.set(`rate-limit:${socket.id}`, Date.now());

            const existingState = await redis.get(CHECKBOX_STATE_KEY);
            if (existingState) {
                const remoteData = JSON.parse(existingState);
                remoteData[data.index] = data.checked;
                await redis.set(CHECKBOX_STATE_KEY, JSON.stringify(remoteData));
            } else {
                await redis.set(CHECKBOX_STATE_KEY, JSON.stringify(new Array(CHECKBOX_SIZE).fill(false)));
            }
            await publisher.publish(
                "internal-server:checkbox:change",
                JSON.stringify(data)
            );
        });
    });

    // express handlers
    app.use(express.static(path.resolve('./public')));

    app.get("/health", (req, res) => res.json({ healthy: true }));

    app.get("/checkboxes", async (req, res) => {
        const existingState = await redis.get(CHECKBOX_STATE_KEY);
        return res.json({
            checkboxes: existingState
                ? JSON.parse(existingState)
                : new Array(CHECKBOX_SIZE).fill(false)
        });
    });

    server.listen(PORT, () => {
        console.log(`Server is running on http://localhost:${PORT}`);
    });
}

main();