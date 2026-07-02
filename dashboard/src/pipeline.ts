import { StreamedEvent } from './api';

export type PipelineStatus = 'pending' | 'processed' | 'failed';

export type StepState = 'pending' | 'active' | 'done' | 'failed' | 'skipped';

export interface PipelineStep {
  id: string;
  label: string;
  state: StepState;
  detail?: string;
}

export interface PaymentPipeline {
  paymentId: string;
  amount?: number;
  currency?: string;
  payerEmail?: string;
  status: PipelineStatus;
  steps: PipelineStep[];
  lastUpdated: string;
}

function payloadPaymentId(event: StreamedEvent): string | null {
  const id = event.payload.paymentId;
  return typeof id === 'string' ? id : null;
}

export function buildPipelines(events: StreamedEvent[]): PaymentPipeline[] {
  const byPayment = new Map<
    string,
    {
      created?: StreamedEvent;
      processed?: StreamedEvent;
      failed?: StreamedEvent;
    }
  >();

  for (const event of events) {
    const paymentId = payloadPaymentId(event);
    if (!paymentId) {
      continue;
    }

    const entry = byPayment.get(paymentId) ?? {};
    if (event.topic.includes('created')) {
      entry.created = event;
    } else if (event.topic.includes('processed')) {
      entry.processed = event;
    } else if (event.topic.includes('failed') && !event.topic.includes('dlq')) {
      entry.failed = event;
    }
    byPayment.set(paymentId, entry);
  }

  return [...byPayment.entries()]
    .map(([paymentId, flow]) => toPipeline(paymentId, flow))
    .sort(
      (a, b) =>
        new Date(b.lastUpdated).getTime() - new Date(a.lastUpdated).getTime(),
    );
}

function toPipeline(
  paymentId: string,
  flow: {
    created?: StreamedEvent;
    processed?: StreamedEvent;
    failed?: StreamedEvent;
  },
): PaymentPipeline {
  const createdPayload = flow.created?.payload;
  const processedPayload = flow.processed?.payload;
  const failedPayload = flow.failed?.payload;

  const amount =
    (createdPayload?.amount as number | undefined) ??
    (processedPayload?.amount as number | undefined) ??
    (failedPayload?.amount as number | undefined);

  const currency =
    (createdPayload?.currency as string | undefined) ??
    (processedPayload?.currency as string | undefined) ??
    (failedPayload?.currency as string | undefined);

  const payerEmail =
    (createdPayload?.payerEmail as string | undefined) ??
    (processedPayload?.payerEmail as string | undefined) ??
    (failedPayload?.payerEmail as string | undefined);

  const hasCreated = Boolean(flow.created);
  const hasProcessed = Boolean(flow.processed);
  const hasFailed = Boolean(flow.failed);
  const isFinal = hasProcessed || hasFailed;

  const status: PipelineStatus = hasProcessed
    ? 'processed'
    : hasFailed
      ? 'failed'
      : 'pending';

  const fraudState: StepState = hasCreated
    ? isFinal
      ? 'done'
      : 'active'
    : 'pending';

  const outcomeState: StepState = hasProcessed
    ? 'done'
    : hasFailed
      ? 'failed'
      : hasCreated
        ? 'active'
        : 'pending';

  const ledgerState: StepState = hasProcessed
    ? 'done'
    : hasFailed
      ? 'skipped'
      : hasCreated
        ? 'pending'
        : 'pending';

  const notificationState: StepState = isFinal
    ? 'done'
    : hasCreated
      ? 'pending'
      : 'pending';

  const steps: PipelineStep[] = [
    {
      id: 'created',
      label: 'Created',
      state: hasCreated ? 'done' : 'pending',
      detail: hasCreated ? 'Payment submitted to API' : undefined,
    },
    {
      id: 'fraud',
      label: 'Fraud check',
      state: fraudState,
      detail: hasFailed
        ? String(failedPayload?.reason ?? 'Rejected by fraud rules')
        : hasProcessed
          ? `Score: ${processedPayload?.fraudScore ?? '—'}`
          : hasCreated
            ? 'Evaluating rules…'
            : undefined,
    },
    {
      id: 'outcome',
      label: hasFailed ? 'Failed' : 'Processed',
      state: outcomeState,
      detail: hasFailed
        ? 'Business rejection'
        : hasProcessed
          ? 'Approved for settlement'
          : undefined,
    },
    {
      id: 'ledger',
      label: 'Ledger',
      state: ledgerState,
      detail: hasProcessed
        ? 'Entry recorded'
        : hasFailed
          ? 'Skipped (failed payments never ledger)'
          : undefined,
    },
    {
      id: 'notification',
      label: 'Notification',
      state: notificationState,
      detail: isFinal ? 'User notified' : undefined,
    },
  ];

  const lastUpdated =
    flow.failed?.receivedAt ??
    flow.processed?.receivedAt ??
    flow.created?.receivedAt ??
    new Date().toISOString();

  return {
    paymentId,
    amount,
    currency,
    payerEmail,
    status,
    steps,
    lastUpdated,
  };
}

export function derivePaymentStatus(
  paymentId: string,
  apiStatus: string,
  pipelines: PaymentPipeline[],
): string {
  const pipeline = pipelines.find((item) => item.paymentId === paymentId);
  if (pipeline?.status === 'processed') {
    return 'PROCESSED';
  }
  if (pipeline?.status === 'failed') {
    return 'FAILED';
  }
  return apiStatus;
}
