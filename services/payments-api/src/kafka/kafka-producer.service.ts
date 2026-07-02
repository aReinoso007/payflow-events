import { Injectable, OnModuleDestroy, OnModuleInit } from '@nestjs/common';
import { Kafka, Producer } from 'kafkajs';
import { EventEnvelope } from '@payflow/shared';

@Injectable()
export class KafkaProducerService implements OnModuleInit, OnModuleDestroy {
  private readonly kafka = new Kafka({
    clientId: 'payments-api',
    brokers: [process.env.KAFKA_BROKER ?? 'localhost:9092'],
  });

  private producer: Producer = this.kafka.producer();

  async onModuleInit() {
    await this.producer.connect();
  }

  async onModuleDestroy() {
    await this.producer.disconnect();
  }

  /**
   * Publishes an event keyed by paymentId. Keying by paymentId (not
   * eventId) matters: it guarantees every event for the same payment
   * lands on the same partition, so consumers see them in order.
   */
  async publish<T>(topic: string, key: string, event: EventEnvelope<T>) {
    await this.producer.send({
      topic,
      messages: [
        {
          key,
          value: JSON.stringify(event),
          headers: { eventId: event.eventId },
        },
      ],
    });
  }
}
