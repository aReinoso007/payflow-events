import { Module } from '@nestjs/common';
import { PaymentsResolver } from './payments.resolver';
import { PaymentsService } from './payments.service';
import { PrismaService } from '../prisma/prisma.service';
import { KafkaProducerService } from '../kafka/kafka-producer.service';

@Module({
  providers: [PaymentsResolver, PaymentsService, PrismaService, KafkaProducerService],
})
export class PaymentsModule {}
