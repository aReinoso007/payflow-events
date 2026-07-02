import { Module } from '@nestjs/common';
import { IdempotencyService } from '../idempotency/idempotency.service';
import { KafkaProducerService } from '../kafka/kafka-producer.service';
import { PrismaService } from '../prisma/prisma.service';
import { PaymentStatusConsumer } from './payment-status.consumer';
import { PaymentsResolver } from './payments.resolver';
import { PaymentsService } from './payments.service';

@Module({
  providers: [
    PaymentsResolver,
    PaymentsService,
    PrismaService,
    KafkaProducerService,
    PaymentStatusConsumer,
    IdempotencyService,
  ],
})
export class PaymentsModule {}
