import kafka from "./kafka-client.js";

const consumer = kafka.consumer({
	groupId: "order-processing-group", // consumer group ID - ensures load balancing and fault tolerance
});
const producer = kafka.producer();

(async () => {
	await producer.connect();
	console.log("***** Producer connected to Kafka *****");
})();

async function sendOrderConfirmation(order) {
	const confirmation = {
		userId: order.userId,
		message: `Your order ${order.orderId} has been processed successfully!`,
	};
	await producer.send({
		topic: "notifications",
		messages: [
			{
				key: order.userId,
				value: JSON.stringify(confirmation),
				headers: {
					"correlation-id": order.orderId, // for tracing the notification through the system
				},
			},
		],
	});

	console.log("[Producer] Order confirmation sent for:", order.orderId);
}

async function processOrder(order) {
	console.log("\n[Consumer] Processing order:", order.orderId);
	console.log("[Consumer] User:", order.userId);
	console.log("[Consumer] Items:", order.items?.length || 0);
	console.log("[Consumer] Total: $" + order.totalAmount);

	// some long-running processing logic here
	// like payment processing, payment and inventory DB update, etc
	await new Promise((resolve) => setTimeout(resolve, 5000));

	console.log("[Consumer] Order completed:", order.orderId);

	await sendOrderConfirmation(order);
}

async function startConsumer() {
	await consumer.connect();
	console.log("***** Consumer connected to Kafka *****");

	await consumer.subscribe({
		topic: "orders",
		fromBeginning: false,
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
	console.log("[Producer] Shutting down producer...");
	await producer.disconnect();
	process.exit(0);
};

process.on("SIGTERM", shutdown);
process.on("SIGINT", shutdown);

startConsumer().catch((error) => {
	console.error("[Consumer] Error:", error);
	process.exit(1);
});

console.log("[Consumer] Order consumer service started");
