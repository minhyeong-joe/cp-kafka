import kafka from "./kafka-client.js";

const consumer = kafka.consumer({
	groupId: "notification-group", // consumer group ID - ensures load balancing and fault tolerance
});

async function notifyUser(notification) {
	console.log("\n[Notification] Notifying User:", notification.userId);
	console.log("[Notification] Notification content:", notification.message);

	// some long-running processing logic here
	// like check user notification preference, send email or push notification, etc
	await new Promise((resolve) => setTimeout(resolve, 2000));

	console.log("[Notification] Notification sent to User:", notification.userId);
}

async function startConsumer() {
	await consumer.connect();
	console.log("***** Consumer connected to Kafka *****");

	await consumer.subscribe({
		topic: "notifications",
		fromBeginning: false,
	});

	await consumer.run({
		eachMessage: async ({ topic, partition, message }) => {
			try {
				const notification = JSON.parse(message.value.toString());

				console.log(
					`\n[Notification] Received message from topic ${topic}, partition ${partition}, offset ${message.offset}`,
				);

				await notifyUser(notification);
			} catch (error) {
				console.error("[Notification] Error processing message:", error);
				// In real life scenario, send the message to DLQ
			}
		},
	});
}

const shutdown = async () => {
	console.log("\n[Notification] Shutting down consumer...");
	await consumer.disconnect();
	process.exit(0);
};

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

startConsumer().catch((error) => {
	console.error("[Notification] Error:", error);
	process.exit(1);
});

console.log("[Notification] Service started");
