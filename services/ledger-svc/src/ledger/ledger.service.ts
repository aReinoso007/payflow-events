import { Injectable, Logger } from '@nestjs/common';
import { PaymentProcessedEvent } from '@payflow/shared';
import { PrismaService } from '../prisma/prisma.service';

@Injectable()
export class LedgerService {
  private readonly logger = new Logger(LedgerService.name);

  constructor(private readonly prisma: PrismaService) {}

  async recordProcessedPayment(event: PaymentProcessedEvent) {
    const { paymentId, amount, currency, merchantId } = event.payload;

    await this.prisma.ledgerEntry.create({
      data: {
        eventId: event.eventId,
        paymentId,
        amount,
        currency,
        merchantId,
        recordedAt: new Date(event.occurredAt),
      },
    });

    this.logger.log(
      `Recorded ledger entry for payment ${paymentId} (merchant=${merchantId}, amount=${amount} ${currency})`,
    );
  }

  async getBalance(merchantId: string) {
    const result = await this.prisma.ledgerEntry.aggregate({
      where: { merchantId },
      _sum: { amount: true },
      _count: { id: true },
    });

    const entries = await this.prisma.ledgerEntry.findMany({
      where: { merchantId },
      orderBy: { recordedAt: 'desc' },
      take: 1,
    });

    return {
      merchantId,
      balance: Number(result._sum.amount ?? 0),
      entryCount: result._count.id,
      currency: entries[0]?.currency ?? null,
    };
  }

  async getEntries(merchantId: string) {
    return this.prisma.ledgerEntry.findMany({
      where: { merchantId },
      orderBy: { recordedAt: 'desc' },
    });
  }
}
