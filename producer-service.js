import express from "express";
import bodyParser from "body-parser";
import kafka from "./kafka-client.js";

const app = express();
app.use(bodyParser.json());

const producer = kafka.producer();

(async () => {
	await producer.connect();
	console.log("***** Producer connected to Kafka *****");
})();

// mock-up create order API
app.post("/orders", async (req, res) => {
	const { userId, items, totalAmount } = req.body;

	const order = {
		orderId: `order-${Date.now()}`, // simple, mock-up order ID
		userId,
		items,
		totalAmount,
		status: "pending",
		timestamp: new Date().toISOString(),
	};

	try {
		// publishes the order event to Kafka topic "orders"
		const result = await producer.send({
			topic: "orders",
			messages: [
				{
					key: userId, // partitioning key - ensures same user's orders go to same partition and keep the order
					value: JSON.stringify(order),
					headers: {
						"correlation-id": order.orderId, // for tracing the order through the system
					},
				},
			],
		});

		// console.log("[Producer] Kafka send result:", result);
		console.log("[Producer] Order published:", order.orderId);
		console.log("[Producer] Partition:", result[0].partition);
		console.log("[Producer] Offset:", result[0].offset);

		// send order placed notification
		const notification = {
			userId,
			message: `Your order ${order.orderId} has been received and is being processed.`,
		};
		await producer
			.send({
				topic: "notifications",
				messages: [
					{
						key: userId,
						value: JSON.stringify(notification),
						headers: {
							"correlation-id": order.orderId, // for tracing the notification through the system
						},
					},
				],
			})
			.then(() => {
				console.log(
					"[Producer] Notification published for order:",
					order.orderId,
				);
			})
			.catch((error) => {
				console.error("[Producer] Failed to send notification: ", error);
			});

		res.status(202).json({
			message: "Order received",
			orderId: order.orderId,
			status: "processing",
		});
	} catch (error) {
		console.error("[Producer] Failed to publish order: ", error);
		res.status(500).json({ error: "Failed to process order" });
	}
});

process.on("SIGTERM", async () => {
	await producer.disconnect();
	process.exit(0);
});

const PORT = 3000;
app.listen(PORT, () => {
	console.log(`[Producer] Service running on port ${PORT}`);
});
