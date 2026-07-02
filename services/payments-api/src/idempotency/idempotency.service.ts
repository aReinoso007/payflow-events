import { Injectable } from '@nestjs/common';

@Injectable()
export class IdempotencyService {
  private readonly processed = new Set<string>();

  hasProcessed(eventId: string): boolean {
    return this.processed.has(eventId);
  }

  markProcessed(eventId: string): void {
    this.processed.add(eventId);
  }
}
