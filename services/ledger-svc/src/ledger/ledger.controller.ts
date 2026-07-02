import { Controller, Get, Param } from '@nestjs/common';
import { LedgerService } from './ledger.service';

@Controller('ledger')
export class LedgerController {
  constructor(private readonly ledger: LedgerService) {}

  @Get(':merchantId/balance')
  getBalance(@Param('merchantId') merchantId: string) {
    return this.ledger.getBalance(merchantId);
  }

  @Get(':merchantId/entries')
  getEntries(@Param('merchantId') merchantId: string) {
    return this.ledger.getEntries(merchantId);
  }
}
