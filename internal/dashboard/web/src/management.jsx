import { useState } from 'react';
import { dashboard, account, control, segment, url, useAction, useLoad } from './api';
import { confirmAction, DataTable, Details, Drawer, Feedback, Field, Pager, parseJSON, Refresh, Result, SelectField, submit, TextArea } from './ui';

export function QueuePanel({ api, namespace, resource, tab, onTabChange }) {
  const base = account(namespace, '/queues/' + segment(resource.id));
  const queue = { queue: resource.id };
  const action = useAction();
  const consumers = useLoad(api, tab === 'Consumers' ? base + '/consumers' : null);
  const [target, setTarget] = useState(null);
  const workers = useLoad(api, target ? dashboard('workers', { namespace, all: 1 }) : null);
  const queues = useLoad(api, target ? url('/v1/queue/resources', { namespace }) : null);
  const activeWorkers = (workers.value?.workers || []).filter(worker => worker.active > 0);
  const [cursors, setCursors] = useState(['']);
  const cursor = cursors.at(-1);
  const dead = useLoad(api, tab === 'Dead letters' ? control('queue/dlq/messages', namespace, { ...queue, cursor, limit: 25 }) : null);
  const status = useLoad(api, tab === 'Operations' ? base + '/purge' : null);
  return <div className="stack">
    <Feedback state={action.feedback} />
    {tab === 'Consumers' && <>
      <Result load={consumers}>{payload => <DataTable headings={['Worker', 'Type', 'Actions']} rows={(payload?.result || []).map(item => [
        item.script || item.consumer_id, item.type,
        <div className="actions">
          <button onClick={() => setTarget(item)}>Edit</button>
          <button className="danger quiet" disabled={action.pending} onClick={() => confirmAction(action, 'Remove this queue consumer?', async () => {
            await api(base + '/consumers/' + segment(item.consumer_id), { method: 'DELETE' }); consumers.refresh(); setTarget(null);
          }, 'Consumer removed.')}>Remove</button>
        </div>,
      ])} empty="No queue consumers." />}</Result>
      {target === null ? <button className="primary fit" onClick={() => setTarget({})}>Add consumer</button> :
        <Drawer title={target.consumer_id ? 'Edit consumer' : 'Add consumer'} busy={action.pending} onClose={() => setTarget(null)}>
        <form key={target.consumer_id || 'new'} className="stack" onSubmit={submit(action, async data => {
          const number = name => data.get(name) === '' ? undefined : Number(data.get(name));
          await api(base + '/consumers' + (target.consumer_id ? '/' + segment(target.consumer_id) : ''), {
            method: target.consumer_id ? 'PUT' : 'POST',
            json: { type: 'worker', script_name: data.get('worker'), dead_letter_queue: data.get('dlq'),
              settings: { batch_size: number('batch'), max_retries: number('retries'), max_concurrency: number('concurrency'), max_wait_time_ms: number('wait'), retry_delay: number('delay') } },
          });
          consumers.refresh(); setTarget(null);
        }, 'Consumer saved. The Worker configuration has a new version.')}>
          <Feedback state={action.feedback?.error ? action.feedback : null} />
          {target.consumer_id
            ? <Field label="Worker" name="worker" defaultValue={target.script || target.consumer_id} readOnly required />
            : <Result load={workers}>{() => <SelectField label="Worker" name="worker" defaultValue="" required>
              <option value="" disabled>{activeWorkers.length ? 'Select an active Worker' : 'No active Workers'}</option>
              {activeWorkers.map(worker => <option key={worker.name}>{worker.name}</option>)}
            </SelectField>}</Result>}
          <Result load={queues}>{payload => {
            const options = (payload?.resources || []).filter(item => item.id !== resource.id);
            return <SelectField label="Dead-letter queue" name="dlq" defaultValue={target.dead_letter_queue || ''}>
              <option value="">None</option>
              {target.dead_letter_queue && !options.some(item => item.id === target.dead_letter_queue) &&
                <option value={target.dead_letter_queue}>{target.dead_letter_queue}</option>}
              {options.map(item => <option key={item.id} value={item.id}>{item.name}</option>)}
            </SelectField>;
          }}</Result>
          <div className="form-row">
            <Field label="Batch size" type="number" min="1" max="100" name="batch" defaultValue={target.settings?.batch_size || ''} />
            <Field label="Retries" type="number" min="1" name="retries" defaultValue={target.settings?.max_retries || ''} />
            <Field label="Concurrency" type="number" min="0" name="concurrency" defaultValue={target.settings?.max_concurrency ?? ''} />
            <Field label="Max wait (ms)" type="number" min="0" max="60000" step="1000" name="wait" defaultValue={target.settings?.max_wait_time_ms ?? ''} />
            <Field label="Retry delay (seconds)" type="number" min="0" name="delay" defaultValue={target.settings?.retry_delay ?? ''} />
          </div>
          <div className="actions"><button className="primary" disabled={action.pending || !queues.value || (!target.consumer_id && !activeWorkers.length)}>Save consumer</button>
            <button type="button" onClick={() => setTarget(null)}>Cancel</button></div>
        </form></Drawer>}
    </>}
    {tab === 'Dead letters' && (dead.error?.code === 'no_dead_letter_queue' ? <div className="stack">
      <p className="empty">No dead-letter queue is configured. Select a dead-letter queue in the consumer settings.</p>
      <button className="fit" onClick={() => onTabChange('Consumers')}>Open consumers</button>
    </div> : <>
      <div className="actions">
        <Refresh onClick={dead.refresh} />
        <button disabled={action.pending || dead.error || !dead.value?.messages?.length} onClick={() => confirmAction(action, 'Replay up to 25 available dead letters to the main queue?', async () => {
          await api(control('queue/replay-dlq', namespace, { ...queue, limit: 25 }), { method: 'POST' });
          setCursors(['']); dead.refresh();
        }, 'Replay completed.')}>Replay up to 25</button>
      </div>
      <Result load={dead}>{payload => <>
        <DataTable headings={['Message ID', 'Attempts', 'Body (Base64)', 'Actions']} empty="No available dead-letter messages."
          rows={(payload?.messages || []).map(item => [item.id, item.attempts, <code>{item.body}</code>,
            <button className="danger quiet" disabled={action.pending} onClick={() => confirmAction(action, 'Acknowledge and delete this dead-letter message?', async () => {
              await api(control('queue/dlq/ack', namespace, { ...queue, message_id: item.id }), { method: 'POST' }); dead.refresh();
            }, 'Message acknowledged.')}>Acknowledge</button>,
          ])} />
        <Pager label={'Page ' + cursors.length} previous={cursor ? () => setCursors(current => current.slice(0, -1)) : null}
          next={payload?.next_cursor ? () => setCursors(current => [...current, payload.next_cursor]) : null} />
      </>}</Result>
    </>)}
    {tab === 'Operations' && <>
      <form className="editor stack" onSubmit={submit(action, async fields => {
        const type = fields.get('type');
        const body = type === 'json' ? JSON.stringify(JSON.parse(fields.get('body'))) : fields.get('body');
        await api(dashboard('queue/send', { ns: namespace, ...queue, delay_seconds: fields.get('delay'), idempotency_key: fields.get('idempotency') }), {
          method: 'POST', body, headers: { 'x-cellhive-queue-content-type': type },
        });
      }, 'Message sent.')}>
        <h3>Send a message</h3>
        <div className="form-row">
          <SelectField label="Content type" name="type"><option value="json">JSON</option><option value="text">Text</option></SelectField>
          <Field label="Delay (seconds)" name="delay" type="number" min="0" max="86400" />
          <Field label="Idempotency key" name="idempotency" />
        </div>
        <TextArea label="Message body" name="body" rows={4} required />
        <button className="primary fit" disabled={action.pending}>Send message</button>
      </form>
      <div className="between"><h3>Purge status</h3><Refresh onClick={status.refresh} /></div>
      <Result load={status}>{payload => <Details value={payload?.result} />}</Result>
      <button className="danger fit" disabled={action.pending} onClick={() => confirmAction(action, 'Purge all messages from “' + resource.name + '”?', async () => {
        await api(base + '/purge', { method: 'POST' }); status.refresh();
      }, 'Purge requested.')}>Purge queue</button>
    </>}
  </div>;
}

export function WorkflowPanel({ api, namespace, resource }) {
  const base = account(namespace, '/workflows/' + segment(resource.name) + '/instances');
  const [page, setPage] = useState(1);
  const [status, setStatus] = useState('');
  const [selected, setSelected] = useState('');
  const [create, setCreate] = useState(false);
  const instances = useLoad(api, url(base, { page, per_page: 25, status }));
  const detailPath = selected ? base + '/' + segment(selected) : null;
  const detail = useLoad(api, detailPath);
  const action = useAction();
  return <div className="stack">
    <div className="between">
      <SelectField label="Status" value={status} onChange={event => { setStatus(event.target.value); setPage(1); setSelected(''); }}>
        <option value="">All statuses</option>
        {['queued', 'running', 'paused', 'errored', 'terminated', 'complete', 'waiting'].map(value => <option key={value}>{value}</option>)}
      </SelectField>
      <div className="actions"><Refresh onClick={instances.refresh} /><button className="primary" onClick={() => setCreate(!create)}>Start instance</button></div>
    </div>
    <Feedback state={action.feedback} />
    {create && <Drawer title="Start workflow instance" busy={action.pending} onClose={() => setCreate(false)}>
    <form className="stack" onSubmit={submit(action, async fields => {
      await api(base, { method: 'POST', json: { instance_id: fields.get('id'), params: parseJSON(fields.get('params'), {}) } });
      setCreate(false); setPage(1); instances.refresh();
    }, 'Workflow instance started.')}>
      <Feedback state={action.feedback?.error ? action.feedback : null} />
      <Field label="Instance ID" name="id" placeholder="Optional" />
      <TextArea label="Parameters (JSON)" name="params" placeholder="{}" rows={4} />
      <button className="primary fit" disabled={action.pending}>Start workflow</button>
    </form></Drawer>}
    {selected && <div className="editor stack">
      <div className="between"><h3>{selected}</h3><button onClick={() => setSelected('')}>Close</button></div>
      <Result load={detail}>{value => <Details value={value?.result} />}</Result>
      <div className="actions">
        {['pause', 'resume', 'terminate', 'restart'].map(operation => <button key={operation} disabled={action.pending}
          onClick={() => confirmAction(action, operation + ' instance “' + selected + '”?', async () => {
            await api(detailPath + '/status', { method: 'PATCH', json: { status: operation } }); detail.refresh(); instances.refresh();
          }, 'Instance updated.')}>{operation[0].toUpperCase() + operation.slice(1)}</button>)}
        <button className="danger" disabled={action.pending} onClick={() => confirmAction(action, 'Delete instance “' + selected + '”?', async () => {
          await api(base + '/batch/delete', { method: 'POST', json: { instances: [selected] } }); setSelected(''); instances.refresh();
        }, 'Instance deleted.')}>Delete instance</button>
      </div>
      <form className="toolbar" onSubmit={submit(action, async fields => {
        await api(detailPath + '/events/' + segment(fields.get('type')), { method: 'POST', json: parseJSON(fields.get('payload'), {}) });
        detail.refresh(); instances.refresh();
      }, 'Event sent.')}>
        <Field label="Event type" name="type" required />
        <Field label="Payload (JSON)" name="payload" placeholder="{}" />
        <button disabled={action.pending}>Send event</button>
      </form>
    </div>}
    <Result load={instances}>{value => {
      const rows = value?.result || [];
      return <>
        <DataTable headings={['Instance ID', 'Status', 'Updated']} rows={rows.map(item => [
          <button className="link mono" onClick={() => setSelected(item.id)}>{item.id}</button>,
          item.status, item.modified_on ? new Date(item.modified_on).toLocaleString() : '—',
        ])} empty="No matching instances." />
        <Pager label={'Page ' + page} previous={page > 1 ? () => setPage(page - 1) : null} next={rows.length === 25 ? () => setPage(page + 1) : null} />
      </>;
    }}</Result>
  </div>;
}

export function VectorPanel({ api, namespace, resource }) {
  const selectors = { namespace, name: resource.id };
  const indexes = useLoad(api, url('/v1/vectorize/metadata-indexes', selectors));
  const action = useAction();
  const [adding, setAdding] = useState(false);
  return <div className="stack">
    <Feedback state={action.feedback} />
    <Result load={indexes}>{value => <DataTable headings={['Property', 'Type', 'Actions']}
      rows={(value?.metadata_indexes || []).map(item => [
        item.property, item.type,
        <button className="danger quiet" disabled={action.pending} onClick={() => confirmAction(action, 'Drop metadata index “' + item.property + '”?', async () => {
          await api('/v1/vectorize/metadata-index', { method: 'DELETE', json: { ...selectors, property: item.property } }); indexes.refresh();
        }, 'Metadata index removed.')}>Remove</button>,
      ])} empty="No metadata indexes." />}</Result>
    <button className="primary fit" onClick={() => setAdding(true)}>Add metadata index</button>
    {adding && <Drawer title="Add metadata index" busy={action.pending} onClose={() => setAdding(false)}>
    <form className="stack" onSubmit={submit(action, async fields => {
      await api('/v1/vectorize/metadata-index', { method: 'POST', json: { ...selectors, property: fields.get('property'), type: fields.get('type') } });
      setAdding(false); indexes.refresh();
    }, 'Metadata index created.')}>
      <Feedback state={action.feedback?.error ? action.feedback : null} />
      <Field label="Property" name="property" required />
      <SelectField label="Type" name="type"><option>string</option><option>number</option><option>boolean</option></SelectField>
      <button className="primary fit" disabled={action.pending}>Add metadata index</button>
    </form></Drawer>}
    <div className="actions">
      <button disabled={action.pending} onClick={() => confirmAction(action, 'Rebuild the approximate nearest-neighbor index?', () =>
        api('/v1/vectorize/rebuild', { method: 'POST', json: selectors }), 'Index rebuilt.')}>Rebuild ANN</button>
      <button className="danger" disabled={action.pending} onClick={() => confirmAction(action, 'Drop the ANN index and switch to exact search?', () =>
        api('/v1/vectorize/ann', { method: 'DELETE', json: selectors }), 'ANN index removed.')}>Drop ANN</button>
    </div>
  </div>;
}

export function HyperdrivePanel({ api, namespace, resource }) {
  const path = account(namespace, '/hyperdrive/configs/' + segment(resource.name));
  const config = useLoad(api, path);
  const action = useAction();
  const [editing, setEditing] = useState(false);
  return <Result load={config}>{payload => {
    const origin = payload?.result?.origin || {};
    return <div className="stack">
      <Feedback state={action.feedback} />
      <Details value={{ scheme: origin.scheme, host: origin.host, port: origin.port, database: origin.database, user: origin.user }} />
      <button className="primary fit" onClick={() => setEditing(true)}>Edit origin</button>
      {editing && <Drawer title="Edit origin" busy={action.pending} onClose={() => setEditing(false)}>
      <form className="stack" onSubmit={submit(action, async data => {
        await api(path, { method: 'PUT', json: { name: resource.name, origin: {
          scheme: data.get('scheme'), host: data.get('host'), port: Number(data.get('port')),
          database: data.get('database'), user: data.get('user'), password: data.get('password'),
        } } });
        setEditing(false); config.refresh();
      }, 'Origin updated.')}>
        <Feedback state={action.feedback?.error ? action.feedback : null} />
        <div className="form-row">
          <SelectField label="Scheme" name="scheme" defaultValue={origin.scheme}><option>postgres</option><option>mysql</option></SelectField>
          <Field label="Host" name="host" defaultValue={origin.host} required />
          <Field label="Port" name="port" type="number" min="1" max="65535" defaultValue={origin.port || ''} />
          <Field label="Database" name="database" defaultValue={origin.database} required />
          <Field label="User" name="user" defaultValue={origin.user} required />
          <Field label="Origin password" name="password" type="password" autoComplete="new-password" required />
        </div>
        <button className="primary fit" disabled={action.pending}>Update origin</button>
      </form></Drawer>}
    </div>;
  }}</Result>;
}

export function VectorDataPanel({ api, namespace, resource }) {
  const [pages, setPages] = useState(['']);
  const [operation, setOperation] = useState('');
  const [result, setResult] = useState(null);
  const route = (method, params) => dashboard('vectorize/' + method, { ns: namespace, name: resource.id, ...params });
  const vectors = useLoad(api, route('list', { count: 50, cursor: pages.at(-1) }));
  const action = useAction();
  async function run(name, json) {
    setResult(null);
    setResult(await api(route(name), { method: 'POST', json }));
    if (name === 'upsert' || name === 'delete') vectors.refresh();
  }
  return <div className="stack">
    <div className="between">
      <div className="actions">
        <button className="primary" onClick={() => setOperation(operation === 'upsert' ? '' : 'upsert')}>Upsert vectors</button>
        <button onClick={() => setOperation(operation === 'query' ? '' : 'query')}>Similarity search</button>
      </div>
      <Refresh onClick={vectors.refresh} />
    </div>
    <Feedback state={action.feedback} />
    {operation === 'upsert' && <Drawer title="Upsert vectors" busy={action.pending} onClose={() => setOperation(null)}>
    <form className="stack" onSubmit={submit(action, async data => {
      await run('upsert', { vectors: JSON.parse(data.get('vectors')) }); setOperation('');
    }, 'Vectors saved.')}>
      <Feedback state={action.feedback?.error ? action.feedback : null} />
      <TextArea label="Vectors (JSON array)" name="vectors" rows={5} placeholder='[{"id":"example","values":[0.1,0.2]}]' required />
      <button className="primary fit" disabled={action.pending}>Save vectors</button>
    </form></Drawer>}
    {operation === 'query' && <form className="editor stack" onSubmit={submit(action, data =>
      run('query', { vector: JSON.parse(data.get('vector')), topK: Number(data.get('limit')), returnMetadata: 'all' }),
    )}>
      <Field label="Query vector (JSON array)" name="vector" placeholder="[0.1,0.2]" required />
      <Field label="Matches" name="limit" type="number" min="1" max="50" defaultValue="10" required />
      <button className="primary fit" disabled={action.pending}>Find matches</button>
    </form>}
    {result != null && <div className="editor stack"><div className="between"><h3>Result</h3><button onClick={() => setResult(null)}>Close</button></div>
      <Details value={result} /></div>}
    <Result load={vectors}>{payload => <>
      <DataTable headings={['Vector ID', 'Actions']} empty="No vectors in this index." rows={(payload?.ids || []).map(id => [
        <button className="link mono" disabled={action.pending} onClick={() => action.run(() => run('get', { ids: [id] }))}>{id}</button>,
        <button className="danger quiet" disabled={action.pending} onClick={() => confirmAction(action, 'Delete vector “' + id + '”?', () => run('delete', { ids: [id] }), 'Vector deleted.')}>Delete</button>,
      ])} />
      <Pager label={'Page ' + pages.length} previous={pages.length > 1 ? () => setPages(current => current.slice(0, -1)) : null}
        next={payload?.cursor ? () => setPages(current => [...current, payload.cursor]) : null} />
    </>}</Result>
  </div>;
}
