import { PaymentPipeline, PipelineStep, StepState } from './pipeline';

function stepIcon(state: StepState) {
  switch (state) {
    case 'done':
      return '✓';
    case 'failed':
      return '✕';
    case 'skipped':
      return '—';
    case 'active':
      return '●';
    default:
      return '○';
  }
}

function StepNode({ step }: { step: PipelineStep }) {
  return (
    <div className={`pipeline-step pipeline-step-${step.state}`}>
      <div className="pipeline-step-icon">{stepIcon(step.state)}</div>
      <div className="pipeline-step-body">
        <strong>{step.label}</strong>
        {step.detail && <small>{step.detail}</small>}
      </div>
    </div>
  );
}

export function PaymentPipelineCard({
  pipeline,
  active,
}: {
  pipeline: PaymentPipeline;
  active?: boolean;
}) {
  return (
    <article
      className={`pipeline-card pipeline-${pipeline.status}${active ? ' pipeline-active' : ''}`}
    >
      <div className="pipeline-card-head">
        <div>
          <strong>
            {pipeline.amount != null
              ? `${pipeline.amount} ${pipeline.currency ?? 'USD'}`
              : 'Payment'}
          </strong>
          <small>{pipeline.payerEmail ?? pipeline.paymentId.slice(0, 8)}</small>
        </div>
        <span className={`badge badge-${pipeline.status}`}>
          {pipeline.status.toUpperCase()}
        </span>
      </div>

      <div className="pipeline-track">
        {pipeline.steps.map((step, index) => (
          <div key={step.id} className="pipeline-track-segment">
            {index > 0 && (
              <div
                className={`pipeline-connector pipeline-connector-${step.state}`}
              />
            )}
            <StepNode step={step} />
          </div>
        ))}
      </div>
    </article>
  );
}
