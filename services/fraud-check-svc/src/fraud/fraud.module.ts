import { Module } from '@nestjs/common';
import { IdempotencyService } from '../idempotency/idempotency.service';
import { KafkaProducerService } from '../kafka/kafka-producer.service';
import { FraudCheckConsumer } from './fraud-check.consumer';
import { FraudScoringService } from './fraud-scoring.service';

@Module({
  providers: [
    FraudCheckConsumer,
    FraudScoringService,
    IdempotencyService,
    KafkaProducerService,
  ],
})
export class FraudModule {}
