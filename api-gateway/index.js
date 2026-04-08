const express = require("express");
const { Kafka } = require('kafkajs')
const { createProxyMiddleware } = require("http-proxy-middleware");

const app = express();
app.use(express.json()); 

const PORT = 3000;

const kafka = new Kafka({
  clientId: "api-gateway",
  brokers: ["localhost:9092"], // coincide con tu KAFKA_ADVERTISED_LISTENERS
});

const producer = kafka.producer()

// Conectar producer al iniciar la app
const startKafka = async () => {
  await producer.connect();
  console.log("Kafka Producer conectado");
};

startKafka().catch(console.error);

app.post("/publish", async (req, res) => {
  try {
    const message = req.body;

    await producer.send({
      topic: "publication-requested",
      messages: [
        {
          key: "publication",
          value: JSON.stringify(message),
        },
      ],
    });

    res.json({ status: "Mensaje enviado a Kafka" });
  } catch (error) {
    console.error(error);
    res.status(500).json({ error: "Error enviando mensaje" });
  }
});

app.listen(PORT, () => {
  console.log(`API Gateway running at http://localhost:${PORT}`);
});