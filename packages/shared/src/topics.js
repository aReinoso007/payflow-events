"use strict";
/**
 * Single source of truth for Kafka topic names and consumer group IDs.
 * Every service imports from here instead of hardcoding strings —
 * avoids typo bugs where a producer and consumer silently disagree
 * on a topic name.
 */
Object.defineProperty(exports, "__esModule", { value: true });
exports.CONSUMER_GROUPS = exports.TOPICS = void 0;
exports.TOPICS = {
    PAYMENTS_CREATED: 'payments.created',
    PAYMENTS_PROCESSED: 'payments.processed',
    PAYMENTS_FAILED: 'payments.failed',
    DEAD_LETTER: 'payments.dlq',
};
exports.CONSUMER_GROUPS = {
    FRAUD_CHECK: 'fraud-check-group',
    NOTIFICATION: 'notification-group',
    LEDGER: 'ledger-group',
    DASHBOARD_BRIDGE: 'dashboard-bridge-group',
};
