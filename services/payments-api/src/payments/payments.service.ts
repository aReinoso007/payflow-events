import { Injectable } from '@nestjs/common';
import { randomUUID } from 'crypto';
import { TOPICS, PaymentCreatedEvent } from '@payflow/shared';
import { PrismaService } from '../prisma/prisma.service';
import { KafkaProducerService } from '../kafka/kafka-producer.service';
import { CreatePaymentInput } from './dto/create-payment.input';

@Injectable()
export class PaymentsService {
  constructor(
    private readonly prisma: PrismaService,
    private readonly kafkaProducer: KafkaProducerService,
  ) {}

  async createPayment(input: CreatePaymentInput) {
    // 1. Persist as PENDING first — this row is the source of truth
    //    that the payment request was received, independent of Kafka.
    const payment = await this.prisma.payment.create({
      data: {
        amount: input.amount,
        currency: input.currency.toUpperCase(),
        payerEmail: input.payerEmail,
        merchantId: input.merchantId,
        status: 'PENDING',
      },
    });

    // 2. Publish payments.created. If this fails after the DB write
    //    succeeded, the payment is stuck in PENDING — a known dual-write
    //    problem. The README covers the outbox-pattern alternative and
    //    why this POC keeps the simpler version for clarity.
    const event: PaymentCreatedEvent = {
      eventId: randomUUID(),
      occurredAt: new Date().toISOString(),
      payload: {
        paymentId: payment.id,
        amount: Number(payment.amount),
        currency: payment.currency,
        payerEmail: payment.payerEmail,
        merchantId: payment.merchantId,
      },
    };

    await this.kafkaProducer.publish(TOPICS.PAYMENTS_CREATED, payment.id, event);

    return payment;
  }

  async findById(id: string) {
    return this.prisma.payment.findUnique({ where: { id } });
  }

  async findAll() {
    return this.prisma.payment.findMany({ orderBy: { createdAt: 'desc' } });
  }
}
