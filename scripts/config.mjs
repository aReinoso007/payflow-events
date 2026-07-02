/** Dev server ports — keep in sync with each service's .env.example */
export const APP_PORTS = {
  '@payflow/payments-api': 3000,
  '@payflow/fraud-check-svc': 3001,
  '@payflow/notification-svc': 3002,
  '@payflow/ledger-svc': 3003,
  '@payflow/dashboard': 5173,
};

export const SERVICE_DIRS = [
  'services/payments-api',
  'services/fraud-check-svc',
  'services/notification-svc',
  'services/ledger-svc',
];

/** Workspaces with a prisma/schema.prisma — setup runs generate + db push for each */
export const PRISMA_SERVICES = [
  'services/payments-api',
  'services/notification-svc',
  'services/ledger-svc',
];

export const INFRA_CHECKS = [
  { host: '127.0.0.1', port: 9092, label: 'Kafka' },
  { host: '127.0.0.1', port: 5432, label: 'Postgres' },
];

export const KAFKA_TOPICS = [
  'payments.created',
  'payments.processed',
  'payments.failed',
  'payments.dlq',
];
