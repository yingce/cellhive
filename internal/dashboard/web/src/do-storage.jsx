import { useMemo, useState } from 'react';
import { dashboard, download, useAction, useLoad, usePagedCursor } from './api';
import { DataTable, Details, Feedback, Pager, Result, Tabs } from './ui';

function ObjectHistory({ api, identity }) {
  const pages = usePagedCursor();
  const action = useAction();
  const path = (operation, params) => dashboard('do/history/' + operation, { ...identity, ...params });
  const points = useLoad(api, path('points', { before: pages.cursor, limit: 51 }));
  return <div className="stack">
    <Feedback state={action.feedback} />
    <Result load={points}>{payload => {
      const entries = payload?.points || [];
      return <>
        <DataTable headings={['Recovery time', 'Bookmark', 'Download']} empty="No published recovery points." rows={entries.slice(0, 50).map(point => [
          new Date(point.time).toLocaleString(), <code>{point.bookmark}</code>,
          <button disabled={action.pending} onClick={() => action.run(async () => {
            const response = await api(path('export'), { method: 'POST', json: { bookmark: point.bookmark }, raw: true });
            download(await response.blob(), 'do-' + point.bookmark.slice(0, 12) + '.sqlite');
          })}>Download SQLite</button>,
        ])} />
        {(pages.previous || entries.length > 50) && <Pager label={'Page ' + pages.page}
          previous={pages.previous} next={pages.next(entries.length > 50 && entries[49].bookmark)} />}
      </>;
    }}</Result>
  </div>;
}

export function DurableObjectStorage({ api, namespace, object }) {
  const [tab, setTab] = useState('KV');
  const identity = useMemo(() => ({
    namespace, worker: object.worker, id: object.id,
    class: object.class, storage_class: object.storage_class, storage_id: object.storage_id,
  }), [namespace, object.worker, object.id, object.class, object.storage_class, object.storage_id]);
  return <div className="stack">
    <Details value={{ object_id: identity.id, worker: identity.worker, class: identity.class || identity.storage_class }} />
    <Tabs options={['KV', 'SQL', 'History']} active={tab} onChange={setTab} />
    {tab === 'History' ? <ObjectHistory {...{ api, identity }} /> :
      <p className="notice">Online {tab} management is unavailable. Published snapshots are available in History.</p>}
  </div>;
}
