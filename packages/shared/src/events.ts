/**
 * Every event on the bus shares this envelope. `eventId` is what
 * consumers use for idempotency (see IdempotentConsumer in each
 * service) — if we've already processed this eventId, skip it.
 */
export interface EventEnvelope<TPayload> {
  eventId: string; // UUID, generated once at the producer
  occurredAt: string; // ISO timestamp
  payload: TPayload;
}

export interface PaymentCreatedPayload {
  paymentId: string;
  amount: number;
  currency: string;
  payerEmail: string;
  merchantId: string;
}

export interface PaymentProcessedPayload {
  paymentId: string;
  amount: number;
  currency: string;
  payerEmail: string;
  merchantId: string;
  fraudScore: number;
}

export interface PaymentFailedPayload {
  paymentId: string;
  amount: number;
  currency: string;
  payerEmail: string;
  merchantId: string;
  reason: string;
  fraudScore: number;
}

/**
 * Dead-letter envelope wraps the ORIGINAL event plus metadata about
 * why it ended up here. This is a technical failure (consumer threw,
 * DB was down, etc) — not to be confused with PaymentFailedPayload,
 * which is a legitimate business outcome from Fraud-Check.
 */
export interface DeadLetterPayload {
  originalTopic: string;
  originalEventId: string;
  consumerGroup: string;
  error: string;
  failedAt: string;
  retryCount: number;
  originalPayload: unknown;
}

export type PaymentCreatedEvent = EventEnvelope<PaymentCreatedPayload>;
export type PaymentProcessedEvent = EventEnvelope<PaymentProcessedPayload>;
export type PaymentFailedEvent = EventEnvelope<PaymentFailedPayload>;
export type DeadLetterEvent = EventEnvelope<DeadLetterPayload>;
