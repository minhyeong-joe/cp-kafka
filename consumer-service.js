import kafka from "./kafka-client.js";

const consumer = kafka.consumer({
	groupId: "order-processing-group", // consumer group ID - ensures load balancing and fault tolerance
});

async function processOrder(order) {
	console.log("\n[Consumer] Processing order:", order.orderId);
	console.log("[Consumer] User:", order.userId);
	console.log("[Consumer] Items:", order.items?.length || 0);
	console.log("[Consumer] Total: $" + order.totalAmount);

	// some long-running processing logic here
	// like payment processing, payment and inventory DB update, etc
	await new Promise((resolve) => setTimeout(resolve, 3000));

	console.log("[Consumer] Order completed:", order.orderId);
}

async function startConsumer() {
	await consumer.connect();
	console.log("***** Consumer connected to Kafka *****");

	await consumer.subscribe({
		topic: "orders",
		fromBeginning: true,
	});

	await consumer.run({
		eachMessage: async ({ topic, partition, message }) => {
			try {
				const order = JSON.parse(message.value.toString());

				console.log(
					`\n[Consumer] Received message from topic ${topic}, partition ${partition}, offset ${message.offset}`,
				);

				await processOrder(order);
			} catch (error) {
				console.error("[Consumer] Error processing message:", error);
				// In real life scenario, send the message to DLQ
			}
		},
	});
}

const shutdown = async () => {
	console.log("\n[Consumer] Shutting down consumer...");
	await consumer.disconnect();
	process.exit(0);
};

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

startConsumer().catch((error) => {
	console.error("[Consumer] Error:", error);
	process.exit(1);
});

console.log("[Consumer] Order consumer service started");
