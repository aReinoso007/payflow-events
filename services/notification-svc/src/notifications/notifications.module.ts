import { Module } from '@nestjs/common';
import { IdempotencyService } from '../idempotency/idempotency.service';
import { KafkaProducerService } from '../kafka/kafka-producer.service';
import { PrismaService } from '../prisma/prisma.service';
import { NotificationConsumer } from './notification.consumer';
import { NotificationsController } from './notifications.controller';
import { NotificationsService } from './notifications.service';

@Module({
  controllers: [NotificationsController],
  providers: [
    NotificationConsumer,
    NotificationsService,
    PrismaService,
    IdempotencyService,
    KafkaProducerService,
  ],
})
export class NotificationsModule {}
