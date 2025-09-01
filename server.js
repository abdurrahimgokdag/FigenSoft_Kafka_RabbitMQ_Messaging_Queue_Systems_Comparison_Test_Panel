// server.js (CommonJS)
const express = require("express");
const cors = require("cors");
const { Kafka, logLevel, Partitioners } = require("kafkajs");
const amqp = require("amqplib");

const AMQP_URL = process.env.AMQP_URL || "amqp://localhost";
const KAFKA_BROKERS = (process.env.KAFKA_BROKERS || "localhost:9092").split(",");
const PORT = process.env.PORT || 5003;

const app = express();
app.use(express.json());
app.use(cors());

const kafka = new Kafka({
  clientId: "test-client",
  brokers: KAFKA_BROKERS,
  logLevel: logLevel.WARN,
});

// ---------- Topic create/reset ----------
async function kafkaCreateOrResetTopic(topic, partitions) {
  const admin = kafka.admin();
  await admin.connect();
  const topics = await admin.listTopics();
  
  if (topics.includes(topic)) {
    await admin.deleteTopics({ topics: [topic] });
    await new Promise(r => setTimeout(r, 2000));
  }
  
  await admin.createTopics({ topics: [{ topic, numPartitions: partitions }] });
  await admin.disconnect();
}

// ---------- Producer ----------
async function kafkaProduce(topic, totalMessages, messageSize) {
  const producer = kafka.producer({ createPartitioner: Partitioners.LegacyPartitioner });
  await producer.connect();

  const payload = "x".repeat(messageSize || 100); // default 100 byte
  const batch = [];
  for (let i = 0; i < totalMessages; i++) {
    batch.push({ value: JSON.stringify({ msg: payload, ts: Date.now() }) });
    if (batch.length >= 1000) {
      await producer.send({ topic, messages: batch });
      batch.length = 0;
    }
  }
  if (batch.length > 0) {
    await producer.send({ topic, messages: batch });
  }

  await producer.disconnect();
}

// ---------- Consumer ----------
async function kafkaConsume({ topic, groupId, consumersPerGroup, expectedMessages }) {
  const consumerInstances = [];
  const details = new Array(consumersPerGroup).fill(0).map(() => ({ count: 0, partitions: {} }));
  let totalConsumed = 0;

  let totalLatency = 0, latencyCount = 0, minLatency = Infinity, maxLatency = -Infinity;
  let stopResolve;
  const stopPromise = new Promise(r => { stopResolve = r; });

  const seenMessages = new Set();

  for (let i = 0; i < consumersPerGroup; i++) {
    const consumer = kafka.consumer({ groupId });
    consumerInstances.push({ consumer, index: i });
    await consumer.connect();
    await consumer.subscribe({ topic, fromBeginning: true });
  }

  consumerInstances.forEach(({ consumer, index }) => {
    consumer.run({
      eachMessage: async ({ partition, message }) => {
        details[index].count++;
        details[index].partitions[partition] = (details[index].partitions[partition] || 0) + 1;
        totalConsumed++;

        const key = message.key?.toString() || message.offset;
        if (!seenMessages.has(key)) {
          seenMessages.add(key);
          try {
            const payload = JSON.parse(message.value.toString());
            if (payload?.ts) {
              const latency = Date.now() - payload.ts;
              totalLatency += latency;
              latencyCount++;
              if (latency < minLatency) minLatency = latency;
              if (latency > maxLatency) maxLatency = latency;
            }
          } catch {}
        }

        if (totalConsumed >= expectedMessages && stopResolve) {
          const r = stopResolve;
          stopResolve = null;
          r();
        }
      },
    }).catch(err => console.error("consumer.run error:", err));
  });

  await stopPromise;

  await Promise.all(consumerInstances.map(async ({ consumer }) => {
    try { await consumer.stop?.(); await consumer.disconnect(); } catch {}
  }));

  const avgLatency = latencyCount ? totalLatency / latencyCount : 0;
  const outputDetails = details.map((d, i) => ({ consumerId: `${groupId}_c${i}`, count: d.count, partitions: d.partitions }));

  return { totalConsumed, details: outputDetails, latency: { avg: avgLatency, min: minLatency === Infinity ? 0 : minLatency, max: maxLatency === -Infinity ? 0 : maxLatency } };
}

// ---------- Kafka endpoint ----------
app.post("/api/kafka/send", async (req, res) => {
  try {
    const { topic, partitions, total_messages, consumer_groups, consumers_per_group, message_size } = req.body;

    await kafkaCreateOrResetTopic(topic, partitions);

    const start = Date.now();
    await kafkaProduce(topic, total_messages, message_size);

    const groupConsumeTasks = [];
    for (let g = 0; g < (consumer_groups || 1); g++) {
      const groupId = `g${g+1}`;
      groupConsumeTasks.push(
        kafkaConsume({
          topic,
          groupId,
          consumersPerGroup: consumers_per_group || 1,
          expectedMessages: total_messages
        })
      );
    }

    const resultsPerGroup = await Promise.all(groupConsumeTasks);
    const duration = (Date.now() - start)/1000;

    let totalConsumed = 0, allDetails = [], latencySum = 0, latencySamples = 0, minLatency = Infinity, maxLatency = -Infinity;
    resultsPerGroup.forEach((r, idx) => {
      totalConsumed += r.totalConsumed;
      allDetails.push(...r.details.map(d => ({ groupId: `g${idx+1}`, ...d })));
      if (r.latency.avg > 0) { latencySum += r.latency.avg; latencySamples++; }
      if (r.latency.min < minLatency) minLatency = r.latency.min;
      if (r.latency.max > maxLatency) maxLatency = r.latency.max;
    });

    const throughput = totalConsumed / Math.max(duration, 0.000001);
    const avgLatency = latencySamples ? latencySum / latencySamples : 0;

    res.json({
      topic,
      partitions,
      consumer_groups,
      consumers_per_group,
      total_messages_published: total_messages,
      total_messages_consumed: totalConsumed,
      message_size: message_size || 100,
      duration_seconds: duration.toFixed(4),
      throughput_msg_sec: throughput.toFixed(2),
      throughput_bytes_sec: (throughput * (message_size || 100)).toFixed(2),
      latency_avg_ms: avgLatency.toFixed(2),
      latency_min_ms: minLatency === Infinity ? 0 : minLatency,
      latency_max_ms: maxLatency === -Infinity ? 0 : maxLatency,
      consumer_details: allDetails
    });

  } catch (err) {
    console.error("Kafka API error:", err);
    res.status(500).json({ error: err && err.message ? err.message : String(err) });
  }
});

// ---------- RabbitMQ endpoint ----------
app.post("/api/rabbitmq/send", async (req, res) => {
  let conn, ch;
  try {
    const { exchange, exchange_type, queue_name, routing_key, total_messages, consumer_count, cleanup, message_size } = req.body;

    conn = await amqp.connect(AMQP_URL);
    ch = await conn.createChannel();

    const type = (exchange_type || '').toLowerCase();

    try { await ch.deleteExchange(exchange); } catch {}
    await ch.assertExchange(exchange, type, { durable: true });

    const consumerDetails = [];
    const consumerPromises = [];
    const queues = [];

    if (type === "direct") {
      const q = queue_name;
      queues.push(q);
      await ch.assertQueue(q, { durable: true });
      await ch.bindQueue(q, exchange, routing_key || "");

      for (let i = 0; i < consumer_count; i++) {
        consumerDetails.push({ consumerId: `consumer_${i}`, queue: q, count: 0 });
      }

      const done = new Promise(async (resolve) => {
        let consumerTag;
        const consumeResult = await ch.consume(q, (msg) => {
          if (msg) {
            const idx = Math.floor(Math.random() * consumer_count);
            consumerDetails[idx].count++;
            ch.ack(msg);

            const totalConsumed = consumerDetails.reduce((acc, c) => acc + c.count, 0);
            if (totalConsumed >= total_messages) {
              if (consumerTag) ch.cancel(consumerTag).catch(() => {});
              resolve();
            }
          }
        });
        consumerTag = consumeResult.consumerTag;
      });

      consumerPromises.push(done);

    } else if (type === "fanout") {
      for (let i = 0; i < consumer_count; i++) {
        const q = `${queue_name}_${i}`;
        queues.push(q);
        await ch.assertQueue(q, { durable: true });
        await ch.bindQueue(q, exchange, "");

        consumerDetails.push({ consumerId: `consumer_${i}`, queue: q, count: 0 });

        consumerPromises.push(new Promise(async (resolve) => {
          let consumerTag;
          const consumeResult = await ch.consume(q, (msg) => {
            if (msg) {
              consumerDetails[i].count++;
              ch.ack(msg);
              if (consumerDetails[i].count >= total_messages) {
                if (consumerTag) ch.cancel(consumerTag).catch(() => {});
                resolve();
              }
            }
          });
          consumerTag = consumeResult.consumerTag;
        }));
      }
    } else {
      throw new Error(`Desteklenmeyen exchange_type: ${exchange_type}`);
    }

    // ---------- süre ölçümü ----------
    const start = Date.now();
    const payload = "x".repeat(message_size || 100);
    for (let i = 0; i < total_messages; i++) {
      ch.publish(exchange, routing_key || "", Buffer.from(payload));
    }

    await Promise.all(consumerPromises);

    const duration = (Date.now() - start) / 1000;
    const totalConsumed = consumerDetails.reduce((acc, c) => acc + c.count, 0);
    const throughput = totalConsumed / Math.max(duration, 0.000001);

    if (cleanup) {
      for (const q of queues) {
        try { await ch.deleteQueue(q); } catch {}
      }
      try { await ch.deleteExchange(exchange); } catch {}
    }

    res.json({
      exchange,
      exchange_type,
      consumer_count,
      total_messages_published: total_messages,
      total_messages_consumed: totalConsumed,
      message_size: message_size || 100,
      duration_seconds: duration.toFixed(4),
      throughput_msg_sec: throughput.toFixed(2),
      throughput_bytes_sec: (throughput * (message_size || 100)).toFixed(2),
      consumer_details: consumerDetails
    });

  } catch (err) {
    console.error("RabbitMQ API error:", err);
    res.status(500).json({ error: err && err.message ? err.message : String(err) });
  } finally {
    if (ch) await ch.close().catch(() => {});
    if (conn) await conn.close().catch(() => {});
  }
});

app.listen(PORT, () => console.log(`Server ${PORT} portunda çalışıyor`));
