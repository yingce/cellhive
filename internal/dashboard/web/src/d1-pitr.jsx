import { useLayoutEffect, useRef, useState } from 'react';
import { dashboard, url, useAction, useLoad } from './api';
import { DataTable, Drawer, Feedback, Field, Pager, Refresh, Result, submit } from './ui';

const pageSize = 50;
const pointTime = new Intl.DateTimeFormat(undefined, { dateStyle: 'medium', timeStyle: 'medium', timeZone: 'UTC' });

function PointTime({ value }) {
  return <time dateTime={value} title={value}>{pointTime.format(new Date(value))} UTC</time>;
}

export function D1RestoreActions({ api, pitr, resource, namespace, point, disabled, canReplace, onRestored, openResource }) {
  const [operation, setOperation] = useState(null);
  return <div className="actions">
    <button type="button" disabled={disabled} onClick={() => setOperation('restore')}>Restore to new database</button>
    <button type="button" className="danger" disabled={disabled || canReplace !== true} onClick={() => setOperation('replace')}>Replace original database</button>
    {operation && <D1RestoreDrawer key={JSON.stringify([namespace, resource.id, point.bookmark, operation])} {...{ api, pitr, resource, namespace, point, operation, openResource }} onClose={() => setOperation(null)}
      onDone={(restored, replace) => { setOperation(null); onRestored(restored, replace); }} />}
  </div>;
}

function D1RestoreDrawer({ api, pitr, resource, namespace, point, operation, onClose, onDone, openResource }) {
  const action = useAction();
  const [confirmation, setConfirmation] = useState('');
  const [unknown, setUnknown] = useState(null);
  const verification = useAction();
  const phase = useRef('ready');
  useLayoutEffect(() => {
    phase.current = 'ready';
    return () => { phase.current = 'closed'; };
  }, []);
  const replace = operation === 'replace';
  const title = replace ? 'Replace original database' : 'Restore to new database';

  function sendRestore(event) {
    event.preventDefault();
    if (phase.current !== 'ready') return;
    const fields = new FormData(event.currentTarget);
    phase.current = 'pending';
    action.run(async () => {
      try {
        const name = fields.get('name');
        if (replace && name !== resource.name) throw new Error('Enter the original database name exactly.');
        const targetName = replace ? resource.name : name.trim();
        if (!targetName || (!replace && targetName === resource.name)) throw new Error('Enter a new database name.');
        let restored;
        try {
          restored = await api(pitr(operation), { method: 'POST', json: {
            bookmark: point.bookmark,
            ...(replace ? { confirm_name: name } : { target_name: targetName }),
          } });
          if (!restored?.id || restored.name !== targetName) throw new Error('Invalid restore receipt.');
        } catch (error) {
          if (phase.current !== 'pending') return;
          if (error.code?.endsWith('_unknown') || error.status == null || error.status === 408 || error.status >= 500) {
            phase.current = 'unknown';
            setUnknown(targetName);
            throw new Error('The restore result could not be confirmed. Check the database before attempting another restore.');
          }
          throw error;
        }
        if (phase.current !== 'pending') return;
        phase.current = 'done';
        onDone(restored, replace);
      } finally {
        if (phase.current === 'pending') phase.current = 'ready';
      }
    });
  }

  function verifyRestore() {
    if (phase.current !== 'unknown') return;
    if (replace) {
      openResource(resource.id);
      return;
    }
    verification.run(async () => {
      const found = await api(dashboard('resources/d1', { namespace, detail_name: unknown }));
      if (phase.current !== 'unknown') return;
      const database = found.resources?.find(item => item.name === unknown);
      if (!database) throw new Error('The target name is not in the current registry. Check again before restoring.');
      openResource(database.id);
    });
  }

  return <Drawer title={title} busy={action.pending} className="d1-restore-drawer" onClose={onClose}>
    <form className="stack" onSubmit={sendRestore}>
      {replace ? <p className="notice error">This overwrites all data in <strong>{resource.name}</strong> with the selected recovery point. Changes made after this point will be removed from the database.</p>
        : <p>Restore all tables in <strong>{resource.name}</strong> at this recovery point into a new D1 database.</p>}
      <PointTime value={point.time} />
      <code className="resource-id">{point.bookmark}</code>
      <Feedback state={action.feedback} />
      {replace ? <Field label={'Type ' + resource.name + ' to confirm'} name="name" required value={confirmation}
        onChange={event => setConfirmation(event.target.value)} autoComplete="off" autoCapitalize="none" spellCheck={false} disabled={action.pending} readOnly={unknown !== null} />
        : <Field label="New database name" name="name" required disabled={action.pending} readOnly={unknown !== null} />}
      {unknown ? <div className="stack">
        <button type="button" disabled={verification.pending} onClick={verifyRestore}>{replace ? 'Inspect original database' : 'Look up target database'}</button>
        <Feedback state={verification.feedback} />
      </div> : <button type="submit" className={(replace ? 'danger' : 'primary') + ' fit'}
        disabled={action.pending || (replace && confirmation !== resource.name)}>{action.pending ? 'Restoring…' : title}</button>}
    </form>
  </Drawer>;
}

export function D1TimeTravel({ api, pitr, resource, namespace, refresh, openResource }) {
  const [cursors, setCursors] = useState(['']);
  const [restored, setRestored] = useState(null);
  const [located, setLocated] = useState(null);
  const action = useAction();
  const status = useLoad(api, pitr('status'));
  const before = cursors.at(-1);
  const load = useLoad(api, status.value?.configured ? pitr('points', { before, limit: pageSize + 1 }) : null);
  const points = load.value?.points || [];
  const page = points.slice(0, pageSize);

  function reload() {
    setCursors(['']);
    load.refresh();
  }

  function completed(database, replaced) {
    setRestored({ ...database, replaced });
    if (replaced) reload();
    status.refresh();
    refresh();
  }

  const restore = point => <D1RestoreActions key={point.bookmark}
    {...{ api, pitr, resource, namespace, point, openResource }}
    canReplace={status.value?.can_replace} onRestored={completed} />;

  return <section className="stack d1-time-travel">
    <div className="between"><h3>Recovery points</h3><Refresh onClick={reload} disabled={load.loading} /></div>
    <Result load={status}>{payload => <>
      <p>PITR {payload.configured ? (payload.published ? 'has a published archive.' : 'has no published archive yet.') : 'is unavailable on this database owner.'}</p>
      {payload.latest && <p>Latest archive cut <PointTime value={payload.latest.time} /></p>}
      <p className="muted">Replacing the original database is unavailable. Restore to a new database to recover data from a bookmark.</p>
      {payload.configured && <div className="actions">
        <button type="button" disabled={!payload.can_bookmark || action.pending} onClick={() => action.run(async () => {
          setLocated(await api(pitr('bookmark'), { method: 'POST' }));
          reload(); status.refresh();
        }, 'Bookmark created.')}>Create bookmark</button>
        <form className="toolbar" onSubmit={submit(action, async fields => {
          const at = new Date(fields.get('at'));
          setLocated(await api(pitr('resolve', { at: at.toISOString() })));
        })}>
          <Field label="Recovery time (local)" name="at" type="datetime-local" step="1" required />
          <button disabled={action.pending}>Find recovery point</button>
        </form>
      </div>}
    </>}</Result>
    <Feedback state={action.feedback} />
    {located && <div className="editor stack">
      <PointTime value={located.time} />
      <code className="resource-id">{located.bookmark}</code>
      {restore(located)}
    </div>}
    {restored && <p role="status" className="notice success">
      {restored.replaced ? 'Replaced ' : 'Restored to '}<strong>{restored.name}</strong>.
      {' '}<button className="link" onClick={() => openResource(restored.id)}>Open database</button>
    </p>}
    {status.value?.configured && <Result load={load}>{() => <DataTable headings={['Recovery time', 'TXID', 'Bookmark ID', 'Actions']} empty="No published recovery points."
      rows={page.map(point => [<PointTime value={point.time} />, point.txid, <code className="resource-id">{point.bookmark}</code>,
        restore(point)])} />}</Result>}
    {(before || points.length > pageSize) && <Pager label={'Page ' + cursors.length}
      previous={before ? () => setCursors(cursors.slice(0, -1)) : undefined}
      next={points.length > pageSize ? () => setCursors([...cursors, page.at(-1).bookmark]) : undefined} />}
  </section>;
}
