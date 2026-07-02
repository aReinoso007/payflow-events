import { Injectable } from '@nestjs/common';
import { PaymentCreatedPayload } from '@payflow/shared';

const FRAUD_THRESHOLD = 50;

const BLOCKED_EMAIL_DOMAINS = new Set(['fraud.test', 'blocked.com', 'scammer.io']);

export interface FraudDecision {
  approved: boolean;
  fraudScore: number;
  reason?: string;
}

@Injectable()
export class FraudScoringService {
  evaluate(payload: PaymentCreatedPayload): FraudDecision {
    let score = 0;
    const reasons: string[] = [];

    if (payload.amount > 5000) {
      score += 60;
      reasons.push('Amount exceeds $5,000 limit');
    }

    const domain = payload.payerEmail.split('@')[1]?.toLowerCase();
    if (domain && BLOCKED_EMAIL_DOMAINS.has(domain)) {
      score += 50;
      reasons.push(`Blocked email domain: ${domain}`);
    }

    // ~10% random audit flag on small payments — makes demos show both paths.
    if (payload.amount < 50 && Math.random() < 0.1) {
      score += 45;
      reasons.push('Random audit flag on small payment');
    }

    const approved = score < FRAUD_THRESHOLD;

    return {
      approved,
      fraudScore: score,
      reason: approved ? undefined : reasons.join('; '),
    };
  }
}
