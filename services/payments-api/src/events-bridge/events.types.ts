export interface StreamedEvent {
  topic: string;
  eventId: string;
  occurredAt: string;
  payload: unknown;
  receivedAt: string;
}
