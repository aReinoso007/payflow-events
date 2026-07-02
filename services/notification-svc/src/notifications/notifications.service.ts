import { Injectable, Logger } from '@nestjs/common';
import {
  PaymentFailedEvent,
  PaymentProcessedEvent,
} from '@payflow/shared';
import { NotificationOutcome } from '../../generated/client';
import { PrismaService } from '../prisma/prisma.service';

@Injectable()
export class NotificationsService {
  private readonly logger = new Logger(NotificationsService.name);

  constructor(private readonly prisma: PrismaService) {}

  async notifyProcessed(event: PaymentProcessedEvent) {
    const { paymentId, payerEmail } = event.payload;
    const message = `Email sent to ${payerEmail}: payment ${paymentId} succeeded`;

    await this.persist(event.eventId, paymentId, payerEmail, 'PROCESSED', message);
    this.logger.log(message);
  }

  async notifyFailed(event: PaymentFailedEvent) {
    const { paymentId, payerEmail, reason } = event.payload;
    const message = `Email sent to ${payerEmail}: payment ${paymentId} failed — ${reason}`;

    await this.persist(event.eventId, paymentId, payerEmail, 'FAILED', message);
    this.logger.warn(message);
  }

  async findAll() {
    return this.prisma.notification.findMany({
      orderBy: { createdAt: 'desc' },
    });
  }

  private async persist(
    eventId: string,
    paymentId: string,
    payerEmail: string,
    outcome: NotificationOutcome,
    message: string,
  ) {
    await this.prisma.notification.create({
      data: {
        eventId,
        paymentId,
        payerEmail,
        outcome,
        message,
      },
    });
  }
}
