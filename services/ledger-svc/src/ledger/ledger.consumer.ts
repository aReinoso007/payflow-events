import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { randomUUID } from 'crypto';
import { Consumer, Kafka } from 'kafkajs';
import {
  CONSUMER_GROUPS,
  DeadLetterEvent,
  PaymentProcessedEvent,
  TOPICS,
} from '@payflow/shared';
import { IdempotencyService } from '../idempotency/idempotency.service';
import { KafkaProducerService } from '../kafka/kafka-producer.service';
import { LedgerService } from './ledger.service';

@Injectable()
export class LedgerConsumer implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(LedgerConsumer.name);

  private readonly kafka = new Kafka({
    clientId: 'ledger-svc',
    brokers: [process.env.KAFKA_BROKER ?? 'localhost:9092'],
  });

  private consumer: Consumer = this.kafka.consumer({
    groupId: CONSUMER_GROUPS.LEDGER,
  });

  constructor(
    private readonly ledger: LedgerService,
    private readonly idempotency: IdempotencyService,
    private readonly kafkaProducer: KafkaProducerService,
  ) {}

  async onModuleInit() {
    await this.consumer.connect();
    await this.consumer.subscribe({
      topic: TOPICS.PAYMENTS_PROCESSED,
      fromBeginning: false,
    });

    await this.consumer.run({
      eachMessage: async ({ topic, message }) => {
        await this.handleMessage(topic, message);
      },
    });

    this.logger.log(
      `Consuming ${TOPICS.PAYMENTS_PROCESSED} as ${CONSUMER_GROUPS.LEDGER}`,
    );
  }

  async onModuleDestroy() {
    await this.consumer.disconnect();
  }

  private async handleMessage(
    topic: string,
    message: { value: Buffer | null },
  ) {
    if (!message.value) {
      this.logger.warn('Received message with empty value, skipping');
      return;
    }

    let event: PaymentProcessedEvent;

    try {
      event = JSON.parse(message.value.toString()) as PaymentProcessedEvent;
    } catch (error) {
      await this.publishDeadLetter({
        originalTopic: topic,
        originalEventId: 'unknown',
        originalPayload: message.value.toString(),
        error: error instanceof Error ? error.message : String(error),
        retryCount: 0,
      });
      return;
    }

    if (!event.eventId || !event.payload?.paymentId) {
      await this.publishDeadLetter({
        originalTopic: topic,
        originalEventId: event.eventId ?? 'unknown',
        originalPayload: event,
        error: 'Malformed event envelope',
        retryCount: 0,
      });
      return;
    }

    if (this.idempotency.hasProcessed(event.eventId)) {
      this.logger.debug(`Skipping duplicate event ${event.eventId}`);
      return;
    }

    try {
      await this.ledger.recordProcessedPayment(event);
      this.idempotency.markProcessed(event.eventId);
    } catch (error) {
      await this.publishDeadLetter({
        originalTopic: topic,
        originalEventId: event.eventId,
        originalPayload: event,
        error: error instanceof Error ? error.message : String(error),
        retryCount: 0,
      });
    }
  }

  private async publishDeadLetter(params: {
    originalTopic: string;
    originalEventId: string;
    originalPayload: unknown;
    error: string;
    retryCount: number;
  }) {
    const key =
      typeof params.originalPayload === 'object' &&
      params.originalPayload !== null &&
      'payload' in params.originalPayload &&
      typeof (params.originalPayload as PaymentProcessedEvent).payload
        ?.paymentId === 'string'
        ? (params.originalPayload as PaymentProcessedEvent).payload.paymentId
        : params.originalEventId;

    const dlq: DeadLetterEvent = {
      eventId: randomUUID(),
      occurredAt: new Date().toISOString(),
      payload: {
        originalTopic: params.originalTopic,
        originalEventId: params.originalEventId,
        consumerGroup: CONSUMER_GROUPS.LEDGER,
        error: params.error,
        failedAt: new Date().toISOString(),
        retryCount: params.retryCount,
        originalPayload: params.originalPayload,
      },
    };

    await this.kafkaProducer.publish(TOPICS.DEAD_LETTER, key, dlq);

    this.logger.error(
      `Published to DLQ: ${params.error} (originalEventId=${params.originalEventId})`,
    );
  }
}
