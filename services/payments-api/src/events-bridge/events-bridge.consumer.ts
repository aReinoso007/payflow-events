import {
  Injectable,
  Logger,
  OnModuleDestroy,
  OnModuleInit,
} from '@nestjs/common';
import { Consumer, Kafka } from 'kafkajs';
import { CONSUMER_GROUPS, TOPICS } from '@payflow/shared';
import { EventsGateway } from './events.gateway';
import { StreamedEvent } from './events.types';

@Injectable()
export class EventsBridgeConsumer implements OnModuleInit, OnModuleDestroy {
  private readonly logger = new Logger(EventsBridgeConsumer.name);

  private readonly kafka = new Kafka({
    clientId: 'payments-api-bridge',
    brokers: [process.env.KAFKA_BROKER ?? 'localhost:9092'],
  });

  private consumer: Consumer = this.kafka.consumer({
    groupId: CONSUMER_GROUPS.DASHBOARD_BRIDGE,
  });

  private started = false;
  private stopping = false;

  constructor(private readonly gateway: EventsGateway) {}

  onModuleInit() {
    void this.startConsumer();
  }

  async onModuleDestroy() {
    this.stopping = true;
    await this.consumer.disconnect().catch(() => undefined);
  }

  private async startConsumer() {
    if (this.started || this.stopping) {
      return;
    }

    try {
      await this.consumer.connect();
      await this.consumer.subscribe({
        topics: [
          TOPICS.PAYMENTS_CREATED,
          TOPICS.PAYMENTS_PROCESSED,
          TOPICS.PAYMENTS_FAILED,
          TOPICS.DEAD_LETTER,
        ],
        fromBeginning: false,
      });

      await this.consumer.run({
        eachMessage: async ({ topic, message }) => {
          if (!message.value) {
            return;
          }

          try {
            const parsed = JSON.parse(message.value.toString()) as {
              eventId: string;
              occurredAt: string;
              payload: unknown;
            };

            const streamed: StreamedEvent = {
              topic,
              eventId: parsed.eventId,
              occurredAt: parsed.occurredAt,
              payload: parsed.payload,
              receivedAt: new Date().toISOString(),
            };

            this.gateway.broadcast(streamed);
          } catch (error) {
            this.logger.warn(
              `Skipping unparseable message on ${topic}: ${error instanceof Error ? error.message : error}`,
            );
          }
        },
      });

      this.started = true;
      this.logger.log(
        `Dashboard bridge consuming all payment topics as ${CONSUMER_GROUPS.DASHBOARD_BRIDGE}`,
      );
    } catch (error) {
      this.logger.warn(
        `Kafka bridge not ready (${error instanceof Error ? error.message : error}), retrying in 3s`,
      );
      setTimeout(() => {
        void this.startConsumer();
      }, 3000);
    }
  }
}
