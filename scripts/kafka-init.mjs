import { Kafka } from 'kafkajs';
import { KAFKA_TOPICS } from './config.mjs';

const kafka = new Kafka({
  clientId: 'payflow-setup',
  brokers: [process.env.KAFKA_BROKER ?? 'localhost:9092'],
});

const admin = kafka.admin();

try {
  await admin.connect();

  const existing = await admin.listTopics();
  const toCreate = KAFKA_TOPICS.filter((topic) => !existing.includes(topic));

  if (toCreate.length === 0) {
    console.log('Kafka topics already exist.');
  } else {
    await admin.createTopics({
      topics: toCreate.map((topic) => ({
        topic,
        numPartitions: 3,
        replicationFactor: 1,
      })),
    });
    console.log(`Created Kafka topics: ${toCreate.join(', ')}`);
  }
} catch (error) {
  console.error(
    'Could not initialize Kafka topics. Is Kafka running? (npm run infra:up)',
  );
  throw error;
} finally {
  await admin.disconnect();
}
