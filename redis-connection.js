import Redis from "ioredis";

function createRedisConnection() {
    return new Redis({
        host: "localhost",
        port: 6379,
    });
}

const publisher = createRedisConnection();
const subscriber = createRedisConnection();
const redis = createRedisConnection();


export { publisher, subscriber, redis };