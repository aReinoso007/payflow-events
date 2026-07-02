import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { Consumer, Kafka } from 'kafkajs';
import {
  CONSUMER_GROUPS,
  PaymentFailedEvent,
  PaymentProcessedEvent,
  TOPICS,
} from '@payflow/shared';
import { IdempotencyService } from '../idempotency/idempotency.service';
import { PrismaService } from '../prisma/prisma.service';

@Injectable()
export class PaymentStatusConsumer implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(PaymentStatusConsumer.name);

  private readonly kafka = new Kafka({
    clientId: 'payments-api-status',
    brokers: [process.env.KAFKA_BROKER ?? 'localhost:9092'],
  });

  private consumer: Consumer = this.kafka.consumer({
    groupId: CONSUMER_GROUPS.PAYMENT_STATUS,
  });

  constructor(
    private readonly prisma: PrismaService,
    private readonly idempotency: IdempotencyService,
  ) {}

  async onModuleInit() {
    await this.consumer.connect();
    await this.consumer.subscribe({
      topics: [TOPICS.PAYMENTS_PROCESSED, TOPICS.PAYMENTS_FAILED],
      fromBeginning: false,
    });

    await this.consumer.run({
      eachMessage: async ({ topic, message }) => {
        if (!message.value) {
          return;
        }

        try {
          const event = JSON.parse(message.value.toString()) as
            | PaymentProcessedEvent
            | PaymentFailedEvent;

          if (this.idempotency.hasProcessed(event.eventId)) {
            return;
          }

          const paymentId = event.payload.paymentId;
          const status = topic === TOPICS.PAYMENTS_PROCESSED ? 'PROCESSED' : 'FAILED';

          await this.prisma.payment.update({
            where: { id: paymentId },
            data: { status },
          });

          this.idempotency.markProcessed(event.eventId);
          this.logger.log(`Payment ${paymentId} status → ${status}`);
        } catch (error) {
          this.logger.error(
            `Failed to project payment status: ${error instanceof Error ? error.message : error}`,
          );
        }
      },
    });

    this.logger.log(
      `Projecting payment status from ${TOPICS.PAYMENTS_PROCESSED} + ${TOPICS.PAYMENTS_FAILED}`,
    );
  }

  async onModuleDestroy() {
    await this.consumer.disconnect();
  }
}
