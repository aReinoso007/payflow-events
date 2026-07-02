import { FormEvent, useEffect, useState } from 'react';
import {
  LedgerBalance,
  Notification,
  Payment,
  StreamedEvent,
  connectEventStream,
  createPayment,
  fetchLedgerBalance,
  fetchNotifications,
  fetchPayments,
  topicClass,
  topicLabel,
} from './api';

const DEFAULT_MERCHANT = 'merchant-1';

export default function App() {
  const [payments, setPayments] = useState<Payment[]>([]);
  const [events, setEvents] = useState<StreamedEvent[]>([]);
  const [notifications, setNotifications] = useState<Notification[]>([]);
  const [balance, setBalance] = useState<LedgerBalance | null>(null);
  const [connected, setConnected] = useState(false);
  const [submitting, setSubmitting] = useState(false);
  const [error, setError] = useState<string | null>(null);

  const [amount, setAmount] = useState('120.50');
  const [payerEmail, setPayerEmail] = useState('buyer@example.com');

  async function refreshSideData() {
    const [nextPayments, nextNotifications, nextBalance] = await Promise.all([
      fetchPayments(),
      fetchNotifications(),
      fetchLedgerBalance(DEFAULT_MERCHANT),
    ]);
    setPayments(nextPayments);
    setNotifications(nextNotifications);
    setBalance(nextBalance);
  }

  useEffect(() => {
    refreshSideData().catch((err) =>
      setError(err instanceof Error ? err.message : 'Failed to load data'),
    );

    const disconnect = connectEventStream(
      (event) => {
        setEvents((current) => [event, ...current].slice(0, 100));
        void refreshSideData();
      },
      setConnected,
    );

    return () => disconnect();
  }, []);

  async function handleSubmit(event: FormEvent) {
    event.preventDefault();
    setSubmitting(true);
    setError(null);

    try {
      await createPayment({
        amount: Number(amount),
        currency: 'USD',
        payerEmail,
        merchantId: DEFAULT_MERCHANT,
      });
      await refreshSideData();
    } catch (err) {
      setError(err instanceof Error ? err.message : 'Payment failed');
    } finally {
      setSubmitting(false);
    }
  }

  return (
    <div className="app">
      <header className="header">
        <div>
          <p className="eyebrow">PayFlow Events</p>
          <h1>Event-driven payment dashboard</h1>
        </div>
        <div className={`status ${connected ? 'online' : 'offline'}`}>
          {connected ? 'Live stream connected' : 'Stream disconnected'}
        </div>
      </header>

      {error && <div className="error-banner">{error}</div>}

      <div className="grid">
        <section className="panel">
          <h2>Create payment</h2>
          <form className="form" onSubmit={handleSubmit}>
            <label>
              Amount (USD)
              <input
                type="number"
                min="0.01"
                step="0.01"
                value={amount}
                onChange={(e) => setAmount(e.target.value)}
                required
              />
            </label>
            <label>
              Payer email
              <input
                type="email"
                value={payerEmail}
                onChange={(e) => setPayerEmail(e.target.value)}
                required
              />
            </label>
            <p className="hint">
              Try <code>6000</code> or <code>buyer@fraud.test</code> to trigger
              a failure.
            </p>
            <button type="submit" disabled={submitting}>
              {submitting ? 'Submitting…' : 'Create payment'}
            </button>
          </form>

          <div className="stats">
            <div className="stat">
              <span>Ledger balance</span>
              <strong>
                {balance
                  ? `${balance.balance.toFixed(2)} ${balance.currency ?? 'USD'}`
                  : '—'}
              </strong>
              <small>{balance?.entryCount ?? 0} committed entries</small>
            </div>
            <div className="stat">
              <span>Notifications sent</span>
              <strong>{notifications.length}</strong>
            </div>
          </div>
        </section>

        <section className="panel panel-wide">
          <h2>Live event feed</h2>
          <div className="event-list">
            {events.length === 0 && (
              <p className="empty">Create a payment to see events stream in.</p>
            )}
            {events.map((event) => (
              <article
                key={`${event.topic}-${event.eventId}`}
                className={`event-card ${topicClass(event.topic)}`}
              >
                <div className="event-head">
                  <span className="topic">{topicLabel(event.topic)}</span>
                  <time>{new Date(event.receivedAt).toLocaleTimeString()}</time>
                </div>
                <pre>{JSON.stringify(event.payload, null, 2)}</pre>
              </article>
            ))}
          </div>
        </section>

        <section className="panel">
          <h2>Payments</h2>
          <div className="table-wrap">
            <table>
              <thead>
                <tr>
                  <th>Amount</th>
                  <th>Payer</th>
                  <th>Status</th>
                </tr>
              </thead>
              <tbody>
                {payments.map((payment) => (
                  <tr key={payment.id}>
                    <td>
                      {payment.amount} {payment.currency}
                    </td>
                    <td>{payment.payerEmail}</td>
                    <td>
                      <span className={`badge badge-${payment.status.toLowerCase()}`}>
                        {payment.status}
                      </span>
                    </td>
                  </tr>
                ))}
              </tbody>
            </table>
          </div>
        </section>

        <section className="panel">
          <h2>Notifications</h2>
          <div className="notification-list">
            {notifications.length === 0 && (
              <p className="empty">No notifications yet.</p>
            )}
            {notifications.slice(0, 8).map((item) => (
              <div key={item.id} className="notification-item">
                <span
                  className={`badge badge-${item.outcome.toLowerCase()}`}
                >
                  {item.outcome}
                </span>
                <p>{item.message}</p>
              </div>
            ))}
          </div>
        </section>
      </div>
    </div>
  );
}
