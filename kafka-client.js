import { Kafka } from "kafkajs";

const kafka = new Kafka({
	clientId: "order-system",
	brokers: ["localhost:9092"],
	retry: {
		retries: 5,
		initialRetryTime: 100,
	},
});

export default kafka;
