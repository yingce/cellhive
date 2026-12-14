import { Box, Braces, Database, GitFork, KeyRound, Layers3, ListOrdered, Network, Server, Workflow } from 'lucide-react';
import { Details } from './ui';

const bindingTypes = {
  kv_namespace: ['KV', Layers3, 'namespace_id'],
  d1: ['D1 database', Database, 'id'],
  r2_bucket: ['R2 bucket', Box, 'bucket_name'],
  queue: ['Queue', ListOrdered, 'queue_name'],
  durable_object_namespace: ['Durable Object', Box, 'class_name', 'namespace_id'],
  service: ['Service', Network, 'service', 'entrypoint'],
  workflow: ['Workflow', Workflow, 'workflow_name', 'class_name'],
  hyperdrive: ['Hyperdrive', Server, 'id'],
  vectorize: ['Vectorize', GitFork, 'index_name'],
  plain_text: ['Environment variable', Braces],
  secret_text: ['Secret', KeyRound],
  ai: ['AI', Braces],
  assets: ['Static assets', Box],
  images: ['Images', Box],
};

export function WorkerBindingGraph({ worker, version, bindings }) {
  if (!bindings.length) return <p className="empty">No bindings on the active version.</p>;
  return <div className="binding-graph" aria-label={worker + ' binding graph'}>
    <div className="binding-origin">
      <Network size={19} aria-hidden="true" />
      <span><strong>{worker}</strong><small>Active version {version}</small></span>
    </div>
    <ul className="binding-branches" aria-label="Bindings">
      {bindings.map(binding => {
        const [label, Icon, targetField, detailField] = bindingTypes[binding.type] || [binding.type, GitFork];
        const variable = binding.type === 'plain_text';
        const target = variable ? binding.text : targetField ? binding[targetField] : null;
        const detail = detailField ? binding[detailField] : null;
        return <li className="binding-branch" key={binding.name}>
          <div className="binding-node">
            <code className="binding-alias">{binding.name}</code>
            <div className="binding-target">
              <Icon size={16} aria-hidden="true" />
              <div><small>{label}</small>{variable || target ? <code>{target === '' ? '(empty)' : target}</code> : null}{detail && <small title={detail}>{detail}</small>}</div>
            </div>
          </div>
        </li>;
      })}
    </ul>
  </div>;
}

const timeFormat = new Intl.DateTimeFormat(undefined, {
  month: 'short', day: 'numeric', hour: '2-digit', minute: '2-digit', second: '2-digit', fractionalSecondDigits: 3,
});

export function WorkerLogLines({ entries }) {
  if (!entries.length) return <p className="empty">No recent log entries.</p>;
  return <ol className="worker-log-lines" aria-label="Log entries">
    {entries.slice().reverse().map(({ seq, at_ms, level, message, ...metadata }) => {
      const date = new Date(at_ms);
      const formatted = Number.isFinite(date.getTime()) ? date.toISOString() : undefined;
      return <li key={seq}><details>
        <summary>
          <time dateTime={formatted} title={formatted}>{formatted ? timeFormat.format(date) : '—'}</time>
          <span className={'log-level ' + (['error', 'warn', 'warning'].includes(level) ? 'log-' + level : '')}>{level || 'log'}</span>
          <span className="log-message">{message || '—'}</span>
          <span className="log-request" title={metadata.request_id}>{metadata.request_id}</span>
        </summary>
        <div className="log-details stack"><pre>{message || '—'}</pre><Details value={metadata} /></div>
      </details></li>;
    })}
  </ol>;
}
