import { Injectable } from '@nestjs/common';

/**
 * In-memory dedupe store keyed by eventId. Survives duplicate
 * deliveries within a single process lifetime; a Postgres-backed
 * store would be needed for durability across restarts.
 */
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
