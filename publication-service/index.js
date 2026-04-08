const express = require("express");
const { Kafka } = require('kafkajs')

const app = express();
const PORT = 3001;

const kafka = new Kafka({
  clientId: "publication-service",
  brokers: ["localhost:9092"], // coincide con tu KAFKA_ADVERTISED_LISTENERS
});

const consumer = kafka.consumer({ groupId: 'test-group' })

// Conectar consumer al iniciar la app
const startKafka = async () => {
  await consumer.connect()
  console.log("Kafka Consumer conectado");
};

startKafka().catch(console.error);

const runConsumer = async () => {
  await consumer.subscribe({ topic: 'publication-requested', fromBeginning: true })
  
  await consumer.run({
    eachMessage: async ({ topic, partition, message }) => {
      const receivedMessage = message.value.toString();
      console.log(`Mensaje recibido en Publication Service: ${receivedMessage}`);
      // Aquí puedes agregar lógica para procesar el mensaje, como guardar en una base de datos
    }
  })
};

runConsumer().catch(console.error);

app.listen(PORT, () => {
  console.log(`User Service running at http://localhost:${PORT}`);
});