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
  PaymentFailedEvent,
  PaymentProcessedEvent,
  TOPICS,
} from '@payflow/shared';
import { IdempotencyService } from '../idempotency/idempotency.service';
import { KafkaProducerService } from '../kafka/kafka-producer.service';
import { NotificationsService } from './notifications.service';

@Injectable()
export class NotificationConsumer implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(NotificationConsumer.name);

  private readonly kafka = new Kafka({
    clientId: 'notification-svc',
    brokers: [process.env.KAFKA_BROKER ?? 'localhost:9092'],
  });

  private consumer: Consumer = this.kafka.consumer({
    groupId: CONSUMER_GROUPS.NOTIFICATION,
  });

  constructor(
    private readonly notifications: NotificationsService,
    private readonly idempotency: IdempotencyService,
    private readonly kafkaProducer: KafkaProducerService,
  ) {}

  async onModuleInit() {
    await this.consumer.connect();
    await this.consumer.subscribe({
      topics: [TOPICS.PAYMENTS_PROCESSED, TOPICS.PAYMENTS_FAILED],
      fromBeginning: false,
    });

    await this.consumer.run({
      eachMessage: async ({ topic, message }) => {
        await this.handleMessage(topic, message);
      },
    });

    this.logger.log(
      `Consuming ${TOPICS.PAYMENTS_PROCESSED} + ${TOPICS.PAYMENTS_FAILED} as ${CONSUMER_GROUPS.NOTIFICATION}`,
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

    let parsed: unknown;

    try {
      parsed = JSON.parse(message.value.toString());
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

    const event = parsed as PaymentProcessedEvent | PaymentFailedEvent;

    if (!event.eventId || !event.payload?.paymentId) {
      await this.publishDeadLetter({
        originalTopic: topic,
        originalEventId: event.eventId ?? 'unknown',
        originalPayload: parsed,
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
      if (topic === TOPICS.PAYMENTS_PROCESSED) {
        await this.notifications.notifyProcessed(
          event as PaymentProcessedEvent,
        );
      } else if (topic === TOPICS.PAYMENTS_FAILED) {
        await this.notifications.notifyFailed(event as PaymentFailedEvent);
      }

      this.idempotency.markProcessed(event.eventId);
    } catch (error) {
      await this.publishDeadLetter({
        originalTopic: topic,
        originalEventId: event.eventId,
        originalPayload: parsed,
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
        consumerGroup: CONSUMER_GROUPS.NOTIFICATION,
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
