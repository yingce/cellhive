import { useState } from 'react';
import { dashboard, account, control, segment, url, useAction, useLoad, usePagedCursor } from './api';
import { confirmAction, DataTable, Details, Drawer, Feedback, Field, Pager, parseJSON, Refresh, Result, submit, TextArea } from './ui';
import { WorkerBindingGraph, WorkerLogLines } from './worker-observability';

export function WorkerUpload({ api, namespace, resource, onDone, onClose }) {
  const action = useAction();
  return <Drawer title={resource ? 'Upload version' : 'New Worker'} busy={action.pending} onClose={onClose}>
  <form className="stack" onSubmit={submit(action, async fields => {
    const worker = resource?.name || fields.get('worker');
    const module = fields.get('module');
    const settings = parseJSON(fields.get('metadata'), {});
    const payload = new FormData();
    payload.append('metadata', new Blob([JSON.stringify({ ...settings, main_module: 'index.js' })], { type: 'application/json' }), 'metadata.json');
    payload.append('index.js', new Blob([module], { type: 'application/javascript+module' }), 'index.js');
    await api(account(namespace, '/workers/scripts/' + segment(worker) + '/versions'), { method: 'POST', body: payload });
    onDone(worker);
  }, 'Version staged.')}>
    <Feedback state={action.feedback} />
    {!resource && <Field label="Worker name" name="worker" required />}
    <Field label="Worker JavaScript module" name="module" type="file" accept=".js,.mjs" required />
    <TextArea label="Version metadata (JSON)" name="metadata" rows={4} placeholder='{"compatibility_date":"2026-09-16","bindings":[]}' />
    <button className="primary fit" disabled={action.pending}>Stage version</button>
  </form></Drawer>;
}

export function WorkerOverview({ api, namespace, resource, refresh }) {
  const workerPath = account(namespace, '/workers/scripts/' + segment(resource.name));
  const active = useLoad(api, resource.active ? workerPath + '/versions/' + resource.active : null);
  const routes = useLoad(api, account(namespace, '/workers/routes'));
  return <div className="stack">
    <div className="between">
      <h3>Deployment</h3>
      <Refresh disabled={active.loading || routes.loading} onClick={() => {
        refresh(); active.refresh(); routes.refresh();
      }} />
    </div>
    <Result load={active}>{payload => {
      const version = payload?.result;
      const runtime = version?.resources?.script_runtime;
      return <dl className="worker-overview">
        <div><dt>Active version</dt><dd>{resource.active ? 'v' + resource.active : 'No active version'}</dd></div>
        <div><dt>Previous version</dt><dd>{resource.previous ? 'v' + resource.previous : '—'}</dd></div>
        {version && <>
          <div><dt>Version created</dt><dd>{version.metadata?.created_on ? new Date(version.metadata.created_on).toLocaleString() : '—'}</dd></div>
          <div><dt>Compatibility date</dt><dd>{runtime?.compatibility_date || '—'}</dd></div>
          <div><dt>Bindings</dt><dd>{version.resources?.bindings?.length ?? 0}</dd></div>
          <div><dt>Cron schedules</dt><dd>{version.crons?.length ?? 0}</dd></div>
        </>}
      </dl>;
    }}</Result>
    <div className="stack">
      <h3>Configured routes</h3>
      <Result load={routes}>{payload => {
        const patterns = (payload?.result || []).filter(item => item.Script === resource.name).map(item => item.Pattern);
        return patterns.length ? <ul className="worker-overview-routes">{patterns.map(pattern => <li key={pattern}><code>{pattern}</code></li>)}</ul> :
          <p className="empty">No configured routes for this Worker.</p>;
      }}</Result>
    </div>
  </div>;
}

export function WorkerPanel({ api, namespace, resource, tab, refresh }) {
  const worker = resource.name;
  const base = account(namespace, '/workers/scripts/' + segment(worker));
  const versionPages = usePagedCursor();
  const logPages = usePagedCursor();
  const releases = useLoad(api, tab === 'Versions' ? dashboard('releases', { namespace, worker, before: versionPages.cursor }) : null);
  const [version, setVersion] = useState('');
  const config = useLoad(api, tab === 'Versions' && version ? base + '/versions/' + version : null);
  const schedules = useLoad(api, tab === 'Cron' ? base + '/schedules' : null);
  const secrets = useLoad(api, tab === 'Secrets' ? control('secrets', namespace, { worker }) : null);
  const logs = useLoad(api, tab === 'Logs' ? dashboard('logs', { namespace, worker, before: logPages.cursor }) : null);
  const bindings = useLoad(api, tab === 'Bindings' && resource.active ? base + '/versions/' + resource.active : null);
  const action = useAction();
  const [upload, setUpload] = useState(false);
  const [editingCron, setEditingCron] = useState(false);
  const [secretName, setSecretName] = useState(null);
  function changes() { refresh(); versionPages.reset(); releases.refresh(); config.refresh(); }
  return <div className="stack">
    <Feedback state={action.feedback} />
    {tab === 'Versions' && <>
      <div className="between"><h3>{resource.active ? 'Active version ' + resource.active : 'No active version'}</h3><div className="actions">
        <Refresh onClick={releases.refresh} />
        <button className="primary" onClick={() => setUpload(!upload)}>Upload version</button>
        {resource.previous > 0 && <button disabled={action.pending} onClick={() => confirmAction(action, 'Roll back “' + worker + '” to its previous version?', async () => {
          await api(control('rollback', namespace), { method: 'POST', json: { namespace, worker } }); changes();
        }, 'Worker rolled back.')}>Roll back</button>}
      </div></div>
      {upload && <WorkerUpload api={api} namespace={namespace} resource={resource} onClose={() => setUpload(false)} onDone={() => { setUpload(false); changes(); }} />}
      <Result load={releases}>{payload => <><DataTable headings={['Version', 'Status', 'Created', 'Actions']} rows={(payload?.releases || []).map(item => [
        <button className="link mono" onClick={() => setVersion(String(item.version))}>v{item.version}</button>,
        item.active ? 'Active' : 'Available', new Date(item.created_ms).toLocaleString(),
        item.active ? '—' : <button disabled={action.pending} onClick={() => confirmAction(action, 'Activate version ' + item.version + ' of “' + worker + '”?', async () => {
          await api(control('promote', namespace), { method: 'POST', json: { namespace, worker, version: item.version } }); changes();
        }, 'Version activated.')}>Activate</button>,
      ])} empty="No versions." />
        {(versionPages.previous || payload?.next) && <Pager label={'Page ' + versionPages.page}
          previous={versionPages.previous} next={versionPages.next(payload?.next)} />}</>}</Result>
      {version && <div className="editor stack"><div className="between"><h3>Version {version}</h3><button onClick={() => setVersion('')}>Close</button></div>
        <Result load={config}>{payload => <Details value={payload?.result} />}</Result>
      </div>}
    </>}
    {tab === 'Bindings' && (resource.active ? <Result load={bindings}>{payload =>
      <WorkerBindingGraph worker={worker} version={resource.active} bindings={payload?.result?.resources?.bindings || []} />
    }</Result> : <p className="empty">Activate a version to see its bindings.</p>)}
    {tab === 'Cron' && <Result load={schedules}>{payload => {
      const values = Array.isArray(payload?.result) ? payload.result : payload?.result?.schedules || [];
      return <>
        <button className="primary fit" onClick={() => setEditingCron(true)}>Edit schedules</button>
        <DataTable headings={['Cron expression']} rows={values.map(item => [<code>{item.cron}</code>])} empty="No cron schedules." />
        {editingCron && <Drawer title="Edit schedules" busy={action.pending} onClose={() => setEditingCron(false)}>
        <form className="stack" onSubmit={submit(action, async fields => {
        const updated = fields.get('crons').split('\n').map(value => value.trim()).filter(Boolean).map(cron => ({ cron }));
        await api(base + '/schedules', { method: 'PUT', json: updated }); setEditingCron(false); schedules.refresh(); refresh();
      }, 'Cron schedules saved.')}>
        <Feedback state={action.feedback?.error ? action.feedback : null} />
        <TextArea label="Cron expressions, one per line" name="crons" defaultValue={values.map(value => value.cron).join('\n')} rows={6} />
        <button disabled={action.pending} className="primary fit">Save schedules</button>
      </form></Drawer>}</>;
    }}</Result>}
    {tab === 'Secrets' && <>
      <button className="primary fit" onClick={() => setSecretName('')}>Add secret</button>
      <Result load={secrets}>{payload => <DataTable headings={['Name', 'Actions']} rows={(payload?.secrets || []).map(item => [
        item.key, <div className="actions"><button disabled={action.pending} onClick={() => setSecretName(item.key)}>Edit</button>
        <button className="danger quiet" disabled={action.pending} onClick={() => confirmAction(action, 'Delete secret “' + item.key + '”?', async () => {
          await api(control('secret', namespace, { worker, key: item.key }), { method: 'DELETE' }); secrets.refresh();
        }, 'Secret deleted.')}>Delete</button></div>,
      ])} empty="No secrets." />}</Result>
      {secretName !== null && <Drawer title={secretName ? 'Edit secret' : 'Add secret'} busy={action.pending} onClose={() => setSecretName(null)}>
      <form className="stack" onSubmit={submit(action, async fields => {
          await api(base + '/secrets', { method: 'PUT', json: { name: fields.get('name'), text: fields.get('value'), type: 'secret_text' } });
          setSecretName(null); secrets.refresh();
        }, 'Secret saved.')}>
        <Feedback state={action.feedback?.error ? action.feedback : null} />
        <Field label="Secret name" name="name" defaultValue={secretName} readOnly={Boolean(secretName)} required />
        <Field label="Value" name="value" type="password" autoComplete="new-password" required />
        <button className="primary fit" disabled={action.pending}>Save secret</button>
      </form></Drawer>}
    </>}
    {tab === 'Logs' && <>
      <div className="between"><h3>Worker logs</h3><button disabled={logs.loading}
        onClick={() => { if (logPages.cursor) logPages.reset(); else logs.refresh(); }}>Latest logs</button></div>
      <Result load={logs}>{payload => <>
        <p className="muted">Logs retained on {payload?.node || 'the responding node'}.</p>
        <WorkerLogLines entries={payload?.entries || []} />
        {(logPages.previous || payload?.next) && <Pager label={'Page ' + logPages.page}
          previous={logPages.previous} next={logPages.next(payload?.next)} />}
      </>}</Result>
    </>}
  </div>;
}

export function NetworkPanel({ api, namespace, kind }) {
  const isDomain = kind === 'domains';
  const [creating, setCreating] = useState(false);
  const path = isDomain ? control('domains', namespace) : account(namespace, '/workers/routes');
  const records = useLoad(api, path);
  const action = useAction();
  return <section className="panel stack">
    <div className="between"><h3>{isDomain ? 'Namespace domains' : 'Worker routes'}</h3><div className="actions">
      <Refresh onClick={records.refresh} /><button className="primary" onClick={() => setCreating(!creating)}>{isDomain ? 'Add domain' : 'Add or update route'}</button>
    </div></div>
    <Feedback state={action.feedback} />
    {creating && <Drawer title={isDomain ? 'Add domain' : 'Add or update route'} busy={action.pending} onClose={() => setCreating(false)}>
    <form className="stack" onSubmit={submit(action, async fields => {
      await api(control(isDomain ? 'domain' : 'route', namespace), {
        method: 'POST', json: { namespace, host: fields.get('host'), ...(isDomain ? {} : { path: fields.get('path'), worker: fields.get('worker') }) },
      });
      setCreating(false); records.refresh();
    }, isDomain ? 'Domain added.' : 'Route saved.')}>
      <Feedback state={action.feedback?.error ? action.feedback : null} />
      <div className="form-row">
        <Field label="Host" name="host" required placeholder="example.com" />
        {!isDomain && <><Field label="Path prefix" name="path" placeholder="/api/" /><Field label="Worker" name="worker" required /></>}
      </div>
      <button className="primary fit" disabled={action.pending}>Save</button>
    </form></Drawer>}
    <Result load={records}>{payload => {
      const values = isDomain ? payload?.domains || [] :
        (payload?.result || []).map(({ ID, Pattern, Script }) => ({ id: ID, pattern: Pattern, script: Script }));
      return <DataTable headings={isDomain ? ['Host', 'Kind', 'Worker', 'Actions'] : ['Pattern', 'Worker', 'Actions']}
        rows={values.map(item => [
          ...(isDomain ? [item.host, item.kind, item.worker || '—'] : [item.pattern, item.script]),
          <button className="danger quiet" disabled={action.pending || (isDomain && item.kind === 'builtin')} onClick={() => confirmAction(action, 'Remove “' + (item.host || item.pattern) + '”?', async () => {
            const target = isDomain ? control('domain', namespace, { host: item.host }) :
              control('route', namespace, { host: item.id }) + '&path=' + segment(String(item.pattern || '').slice(String(item.id).length));
            await api(target, { method: 'DELETE' }); records.refresh();
          }, 'Entry removed.')}>Remove</button>,
        ])} empty={isDomain ? 'No domains registered.' : 'No Worker routes.'} />;
    }}</Result>
  </section>;
}
