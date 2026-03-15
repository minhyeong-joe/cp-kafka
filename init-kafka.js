import kafka from "./kafka-client.js";

const admin = kafka.admin();
await admin.connect();

await admin.createTopics({
	topics: [
		{ topic: "orders", numPartitions: 3, replicationFactor: 1 },
		{ topic: "notifications", numPartitions: 3, replicationFactor: 1 },
	],
});

console.log(
	"Created 'orders' and 'notifications' topics with 3 partitions each",
);
await admin.disconnect();
