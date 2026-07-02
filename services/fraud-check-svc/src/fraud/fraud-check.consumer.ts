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
  PaymentCreatedEvent,
  PaymentFailedEvent,
  PaymentProcessedEvent,
  TOPICS,
} from '@payflow/shared';
import { IdempotencyService } from '../idempotency/idempotency.service';
import { KafkaProducerService } from '../kafka/kafka-producer.service';
import { FraudScoringService } from './fraud-scoring.service';

@Injectable()
export class FraudCheckConsumer implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(FraudCheckConsumer.name);

  private readonly kafka = new Kafka({
    clientId: 'fraud-check-svc',
    brokers: [process.env.KAFKA_BROKER ?? 'localhost:9092'],
  });

  private consumer: Consumer = this.kafka.consumer({
    groupId: CONSUMER_GROUPS.FRAUD_CHECK,
  });

  constructor(
    private readonly fraudScoring: FraudScoringService,
    private readonly idempotency: IdempotencyService,
    private readonly kafkaProducer: KafkaProducerService,
  ) {}

  async onModuleInit() {
    await this.consumer.connect();
    await this.consumer.subscribe({
      topic: TOPICS.PAYMENTS_CREATED,
      fromBeginning: false,
    });

    await this.consumer.run({
      eachMessage: async ({ topic, message }) => {
        await this.handleMessage(topic, message);
      },
    });

    this.logger.log(
      `Consuming ${TOPICS.PAYMENTS_CREATED} as ${CONSUMER_GROUPS.FRAUD_CHECK}`,
    );
  }

  async onModuleDestroy() {
    await this.consumer.disconnect();
  }

  private async handleMessage(
    topic: string,
    message: { value: Buffer | null; key: Buffer | null },
  ) {
    if (!message.value) {
      this.logger.warn('Received message with empty value, skipping');
      return;
    }

    let event: PaymentCreatedEvent;

    try {
      event = JSON.parse(message.value.toString()) as PaymentCreatedEvent;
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

    if (this.idempotency.hasProcessed(event.eventId)) {
      this.logger.debug(`Skipping duplicate event ${event.eventId}`);
      return;
    }

    try {
      const decision = this.fraudScoring.evaluate(event.payload);
      const { paymentId } = event.payload;

      if (decision.approved) {
        const processed: PaymentProcessedEvent = {
          eventId: randomUUID(),
          occurredAt: new Date().toISOString(),
          payload: {
            ...event.payload,
            fraudScore: decision.fraudScore,
          },
        };

        await this.kafkaProducer.publish(
          TOPICS.PAYMENTS_PROCESSED,
          paymentId,
          processed,
        );

        this.logger.log(
          `Payment ${paymentId} approved (score=${decision.fraudScore})`,
        );
      } else {
        const failed: PaymentFailedEvent = {
          eventId: randomUUID(),
          occurredAt: new Date().toISOString(),
          payload: {
            ...event.payload,
            fraudScore: decision.fraudScore,
            reason: decision.reason ?? 'Fraud check failed',
          },
        };

        await this.kafkaProducer.publish(
          TOPICS.PAYMENTS_FAILED,
          paymentId,
          failed,
        );

        this.logger.warn(
          `Payment ${paymentId} rejected (score=${decision.fraudScore}): ${decision.reason}`,
        );
      }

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
    const dlq: DeadLetterEvent = {
      eventId: randomUUID(),
      occurredAt: new Date().toISOString(),
      payload: {
        originalTopic: params.originalTopic,
        originalEventId: params.originalEventId,
        consumerGroup: CONSUMER_GROUPS.FRAUD_CHECK,
        error: params.error,
        failedAt: new Date().toISOString(),
        retryCount: params.retryCount,
        originalPayload: params.originalPayload,
      },
    };

    const key =
      typeof params.originalPayload === 'object' &&
      params.originalPayload !== null &&
      'payload' in params.originalPayload &&
      typeof (params.originalPayload as PaymentCreatedEvent).payload
        ?.paymentId === 'string'
        ? (params.originalPayload as PaymentCreatedEvent).payload.paymentId
        : params.originalEventId;

    await this.kafkaProducer.publish(TOPICS.DEAD_LETTER, key, dlq);

    this.logger.error(
      `Published to DLQ: ${params.error} (originalEventId=${params.originalEventId})`,
    );
  }
}
