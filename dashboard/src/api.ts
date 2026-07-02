const paymentsApi = import.meta.env.VITE_PAYMENTS_API ?? 'http://localhost:3000';
const notificationsApi =
  import.meta.env.VITE_NOTIFICATIONS_API ?? 'http://localhost:3002';
const ledgerApi = import.meta.env.VITE_LEDGER_API ?? 'http://localhost:3003';
const eventsWs = import.meta.env.VITE_EVENTS_WS ?? 'ws://localhost:3000/events';

export interface Payment {
  id: string;
  amount: number;
  currency: string;
  payerEmail: string;
  merchantId: string;
  status: string;
  createdAt: string;
}

export interface StreamedEvent {
  topic: string;
  eventId: string;
  occurredAt: string;
  payload: Record<string, unknown>;
  receivedAt: string;
}

export interface Notification {
  id: string;
  paymentId: string;
  payerEmail: string;
  outcome: string;
  message: string;
  createdAt: string;
}

export interface LedgerBalance {
  merchantId: string;
  balance: number;
  entryCount: number;
  currency: string | null;
}

const graphqlHeaders = (operationName: string) => ({
  'Content-Type': 'application/json',
  'apollo-require-preflight': 'true',
  'x-apollo-operation-name': operationName,
});

async function graphqlRequest<T>(
  operationName: string,
  query: string,
  variables?: Record<string, unknown>,
): Promise<T> {
  const response = await fetch(`${paymentsApi}/graphql`, {
    method: 'POST',
    headers: graphqlHeaders(operationName),
    body: JSON.stringify({ query, variables }),
  });

  const json = await response.json();
  if (json.errors?.length) {
    throw new Error(json.errors[0].message);
  }
  return json.data;
}

export async function fetchPayments(): Promise<Payment[]> {
  const data = await graphqlRequest<{ payments: Payment[] }>(
    'Payments',
    `query Payments { payments { id amount currency payerEmail merchantId status createdAt } }`,
  );
  return data.payments;
}

export async function createPayment(input: {
  amount: number;
  currency: string;
  payerEmail: string;
  merchantId: string;
}): Promise<Payment> {
  const data = await graphqlRequest<{ createPayment: Payment }>(
    'CreatePayment',
    `
      mutation CreatePayment($input: CreatePaymentInput!) {
        createPayment(input: $input) { id amount currency payerEmail merchantId status createdAt }
      }
    `,
    { input },
  );
  return data.createPayment;
}

export async function fetchNotifications(): Promise<Notification[]> {
  const response = await fetch(`${notificationsApi}/notifications`);
  return response.json();
}

export async function fetchLedgerBalance(
  merchantId: string,
): Promise<LedgerBalance> {
  const response = await fetch(`${ledgerApi}/ledger/${merchantId}/balance`);
  return response.json();
}

export function connectEventStream(
  onEvent: (event: StreamedEvent) => void,
  onStatusChange?: (connected: boolean) => void,
): () => void {
  let socket: WebSocket | null = null;
  let retryTimer: ReturnType<typeof setTimeout> | null = null;
  let stopped = false;

  const connect = () => {
    if (stopped) {
      return;
    }

    socket = new WebSocket(eventsWs);

    socket.onopen = () => onStatusChange?.(true);

    socket.onmessage = (message) => {
      onEvent(JSON.parse(message.data));
    };

    socket.onerror = () => {
      onStatusChange?.(false);
    };

    socket.onclose = () => {
      onStatusChange?.(false);
      socket = null;

      if (!stopped) {
        retryTimer = setTimeout(connect, 2000);
      }
    };
  };

  connect();

  return () => {
    stopped = true;
    if (retryTimer) {
      clearTimeout(retryTimer);
    }
    socket?.close();
  };
}

export function topicLabel(topic: string) {
  return topic.replace('payments.', '').replace('.dlq', ' (DLQ)');
}

export function topicClass(topic: string) {
  if (topic.includes('created')) return 'event-created';
  if (topic.includes('processed')) return 'event-processed';
  if (topic.includes('failed')) return 'event-failed';
  return 'event-dlq';
}
