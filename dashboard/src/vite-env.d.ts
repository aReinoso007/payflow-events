/// <reference types="vite/client" />

interface ImportMetaEnv {
  readonly VITE_PAYMENTS_API: string;
  readonly VITE_NOTIFICATIONS_API: string;
  readonly VITE_LEDGER_API: string;
  readonly VITE_EVENTS_WS: string;
}

interface ImportMeta {
  readonly env: ImportMetaEnv;
}
