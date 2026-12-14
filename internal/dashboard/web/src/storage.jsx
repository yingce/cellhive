import { useEffect, useState } from 'react';
import { dashboard, account, decodePreview, download, readSample, segment, url, useAction, useLoad } from './api';
import { confirmAction, DataTable, Details, Drawer, Feedback, Field, Pager, parseJSONArray, Refresh, Result, SelectField, Size, submit, TextArea } from './ui';

function encodedJSON(value) {
  const bytes = new TextEncoder().encode(JSON.stringify(value));
  return btoa(Array.from(bytes, byte => String.fromCharCode(byte)).join(''));
}

function useCursor() {
  const [prefix, setPrefix] = useState('');
  const [cursors, setCursors] = useState(['']);
  return {
    prefix, cursor: cursors.at(-1), page: cursors.length,
    search(value) { setPrefix(value); setCursors(['']); },
    previous: cursors.length > 1 ? () => setCursors(current => current.slice(0, -1)) : null,
    next(value) { return value ? () => setCursors(current => [...current, value]) : null; },
  };
}

function Prefix({ cursor, onChange }) {
  return <form className="toolbar" onSubmit={event => {
    event.preventDefault();
    cursor.search(new FormData(event.currentTarget).get('prefix'));
    onChange?.();
  }}>
    <Field label="Key prefix" name="prefix" placeholder="Filter by prefix" defaultValue={cursor.prefix} />
    <button>Filter</button>
  </form>;
}

export function KVPanel({ api, namespace, resource, tab }) {
  const base = account(namespace, '/storage/kv/namespaces/' + segment(resource.id));
  const cursor = useCursor();
  const list = useLoad(api, tab === 'Keys' ? dashboard('kv/keys', { ns: namespace, name: resource.id, prefix: cursor.prefix, cursor: cursor.cursor }) : null);
  const action = useAction();
  const [editing, setEditing] = useState(null);
  const [operation, setOperation] = useState('PUT');
  const bulkExample = operation === 'DELETE' ? '["example"]' : '[{"key":"example","value":"hello"}]';
  const [preview, setPreview] = useState(null);
  const target = key => {
    if (!key || key === '.' || key === '..') throw new Error('Enter a valid KV key.');
    return base + '/values/' + segment(key);
  };
  const editPath = key => dashboard('kv/edit', { ns: namespace, name: resource.id, key });
  function open(item, edit = false) {
    action.run(async () => {
      if (!edit) {
        setPreview({ key: item.name, ...await readSample(await api(target(item.name), { raw: true })) });
        return;
      }
      const snapshot = await api(editPath(item.name));
      const value = decodePreview(snapshot.value, snapshot.truncated);
      if (value.text == null || value.truncated) {
        setPreview({ key: item.name, ...value });
        throw new Error('This value is binary or exceeds the 128 KiB text editor limit. Download it to inspect the full value.');
      }
      const metadata = new TextDecoder('utf-8', { ignoreBOM: true })
        .decode(Uint8Array.from(atob(snapshot.metadata), byte => byte.charCodeAt(0)));
      setEditing({ key: item.name, text: value.text, metadata, expiration: snapshot.expires_ms, revision: snapshot.revision });
    });
  }
  if (tab === 'Bulk operations') return <div className="stack">
    <Feedback state={action.feedback} />
    <form className="stack" onSubmit={event => {
      event.preventDefault();
      const data = new FormData(event.currentTarget);
      const deleting = data.get('operation') === 'DELETE';
      const task = () => {
        const items = parseJSONArray(data.get('items'), 'Bulk items', bulkExample);
        const valid = items.length > 0 && items.every(item => deleting
          ? typeof item === 'string' && item.length > 0
          : item && typeof item.key === 'string' && item.key.length > 0 && typeof item.value === 'string');
        if (!valid) throw new Error('Invalid bulk items. Example: ' + bulkExample);
        return api(base + '/bulk', { method: data.get('operation'), json: items });
      };
      if (deleting) confirmAction(action, 'Delete the keys listed in this KV namespace?', task, 'Bulk delete completed.');
      else action.run(task, 'Bulk write completed.');
    }}>
      <SelectField label="Operation" name="operation" value={operation} onChange={event => setOperation(event.target.value)}><option value="PUT">Put keys</option><option value="DELETE">Delete keys</option></SelectField>
      <p>Example <code className="kv-example">{bulkExample}</code></p>
      <TextArea label="JSON items" name="items" required rows={8} placeholder={bulkExample} />
      <button className="primary fit" disabled={action.pending}>Run bulk operation</button>
    </form>
  </div>;
  return <div className="stack">
    <div className="between"><Prefix cursor={cursor} onChange={() => setPreview(null)} /><div className="actions">
      <Refresh onClick={list.refresh} disabled={list.loading} />
      <button className="primary" onClick={() => setEditing({ key: '', text: '' })}>Add key</button>
    </div></div>
    <Feedback state={action.feedback} />
    {editing && <Drawer title={editing.key ? 'Edit key' : 'Add key'} busy={action.pending} onClose={() => setEditing(null)}>
    <form key={editing.key} className="stack" onSubmit={submit(action, async data => {
      const key = data.get('key');
      const value = data.get('value');
      const metadata = data.get('metadata');
      const ttl = data.get('ttl');
      if (editing.revision) {
        const update = { revision: editing.revision };
        const normalizeNewlines = text => text.replace(/\r\n?/g, '\n');
        if (normalizeNewlines(value) !== normalizeNewlines(editing.text)) update.value = value;
        if (data.has('clearMetadata')) update.metadata = '';
        else if (normalizeNewlines(metadata) !== normalizeNewlines(editing.metadata)) update.metadata = metadata;
        if (data.has('clearExpiry')) update.ttl_seconds = 0;
        else if (ttl) update.ttl_seconds = Number(ttl);
        if (update.metadata) JSON.parse(update.metadata);
        if (Object.keys(update).length === 1) throw new Error('Change at least one field.');
        await api(editPath(key), { method: 'PATCH', json: update });
      } else {
        const body = new FormData();
        body.set('value', value);
        if (metadata.trim()) { JSON.parse(metadata); body.set('metadata', metadata); }
        await api(url(target(key), { expiration_ttl: ttl }), { method: 'PUT', body });
      }
      setEditing(null); setPreview(null); list.refresh();
    }, 'Key saved.')}>
      <Feedback state={action.feedback?.error ? action.feedback : null} />
      <Field label="Key" name="key" className="kv-key-locked" defaultValue={editing.key} readOnly={Boolean(editing.key)} required />
      <TextArea label="Value" name="value" defaultValue={editing.text} rows={5} />
      <div className="form-row">
        <Field label="Expiration in seconds" name="ttl" type="number" min="60" placeholder="Optional" />
        <Field label="Metadata JSON" name="metadata" defaultValue={editing.metadata ?? ''} />
      </div>
      {editing.revision && <>
        <p className="muted">{editing.expiration === '0' ? 'No current expiration.' :
          'Expires ' + new Date(Number(editing.expiration)).toLocaleString()}</p>
        <label className="check"><input type="checkbox" name="clearExpiry" /> Clear expiration</label>
        <label className="check"><input type="checkbox" name="clearMetadata" /> Clear metadata</label>
      </>}
      <div className="actions"><button className="primary" disabled={action.pending}>Save key</button>
        <button type="button" onClick={() => setEditing(null)}>Cancel</button></div>
    </form></Drawer>}
    {preview && <div className="editor stack">
      <div className="between"><h3>{preview.key}</h3><div className="actions">
        <button disabled={action.pending} onClick={() => action.run(async () => download(await (await api(target(preview.key), { raw: true })).blob(), preview.key.split('/').at(-1)))}>Download</button>
        <button disabled={action.pending || preview.text == null || preview.truncated} onClick={() => open({ name: preview.key }, true)}>Edit</button>
        <button onClick={() => setPreview(null)}>Close</button>
      </div></div>
      <pre className="output">{preview.text ?? 'Binary value. Download to inspect.'}{preview.truncated ? '\n… Preview truncated' : ''}</pre>
    </div>}
    <Result load={list}>{payload => {
      const keys = payload?.result || [];
      return <>
        <DataTable headings={['Key', 'Value', 'Expires', 'Actions']} empty="No keys match this prefix."
          rows={keys.map(item => {
            const sample = typeof item.value_preview === 'string' ? decodePreview(item.value_preview, item.value_truncated) : null;
            const firstLine = sample?.text?.split(/\r?\n/, 1)[0];
            const shortened = sample?.truncated || (sample?.text != null && (firstLine.length > 100 || firstLine !== sample.text));
            return [
              <code>{item.name}</code>,
              <div className="kv-value">
                <code>{sample ? (firstLine?.slice(0, 100) ?? 'Binary value') || '(empty)' : '—'}{shortened && '…'}</code>
                {(!sample || shortened || sample.text == null) && <button className="link" disabled={action.pending} onClick={() => open(item)}>Expand</button>}
              </div>,
              item.expiration ? new Date(item.expiration * 1000).toLocaleString() : '—',
              <div className="actions">
                <button disabled={action.pending} onClick={() => open(item, true)}>Edit</button>
                <button className="danger quiet" disabled={action.pending} onClick={() => confirmAction(action, 'Delete key “' + item.name + '”?', async () => {
                  await api(target(item.name), { method: 'DELETE' }); setPreview(null); list.refresh();
                }, 'Key deleted.')}>Delete</button>
              </div>,
            ];
          })} />
        <Pager label={'Page ' + cursor.page} previous={cursor.previous} next={cursor.next(payload?.result_info?.cursor)} />
      </>;
    }}</Result>
  </div>;
}

function RasterPreview({ image, name }) {
  const [source, setSource] = useState('');
  useEffect(() => {
    const path = URL.createObjectURL(image);
    setSource(path);
    return () => URL.revokeObjectURL(path);
  }, [image]);
  return source && <img className="object-image" src={source} alt={name} />;
}

export function R2Panel({ api, namespace, resource }) {
  const cursor = useCursor();
  const args = { ns: namespace, bucket: resource.id };
  const list = useLoad(api, dashboard('r2/list', { ...args, prefix: cursor.prefix, cursor: cursor.cursor, limit: 50, include: 'httpMetadata,customMetadata' }));
  const action = useAction();
  const [upload, setUpload] = useState(false);
  const [preview, setPreview] = useState(null);
  const object = key => dashboard('r2/object', { ...args, key });
  return <div className="stack">
    <div className="between"><Prefix cursor={cursor} onChange={() => setPreview(null)} /><div className="actions">
      <Refresh onClick={list.refresh} disabled={list.loading} />
      <button className="primary" onClick={() => setUpload(value => !value)}>Upload</button>
    </div></div>
    <Feedback state={action.feedback} />
    {upload && <Drawer title="Upload object" busy={action.pending} onClose={() => setUpload(false)}>
    <form className="stack" onSubmit={submit(action, async data => {
      const file = data.get('file');
      const key = data.get('key') || file.name;
      const headers = { 'x-cellhive-r2-http-metadata': encodedJSON({ contentType: file.type || 'application/octet-stream' }) };
      if (!data.has('overwrite')) headers['x-cellhive-r2-only-if'] = encodedJSON({ exists: false });
      const metadata = data.get('metadata');
      if (metadata.trim()) {
        const value = JSON.parse(metadata);
        if (!value || typeof value !== 'object' || Array.isArray(value) || Object.values(value).some(entry => typeof entry !== 'string')) {
          throw new Error('Custom metadata must be a JSON object with string values.');
        }
        headers['x-cellhive-r2-custom-metadata'] = encodedJSON(value);
      }
      await api(object(key), { body: file, method: 'PUT', headers });
      list.refresh(); setUpload(false); setPreview(null);
    }, 'Object uploaded.')}>
      <Feedback state={action.feedback?.error ? action.feedback : null} />
      <Field label="File" name="file" type="file" required />
      <div className="form-row">
        <Field label="Object key" name="key" placeholder="Defaults to the file name" />
        <Field label="Custom metadata JSON" name="metadata" placeholder="Optional" />
      </div>
      <label className="check"><input type="checkbox" name="overwrite" /> Replace an existing object with the same key</label>
      <div className="actions"><button className="primary" disabled={action.pending}>Upload file</button>
        <button type="button" onClick={() => setUpload(false)}>Cancel</button></div>
    </form></Drawer>}
    {preview && <div className="editor stack">
      <div className="between"><h3>{preview.key}</h3><button onClick={() => setPreview(null)}>Close</button></div>
      {preview.image ? <RasterPreview image={preview.image} name={preview.key} /> :
        <pre className="output">{preview.text ?? 'Binary object. Download to inspect.'}{preview.truncated ? '\n… Preview truncated' : ''}</pre>}
      <Details sizes value={{ content_type: preview.httpMetadata?.contentType, size: preview.size, etag: preview.etag, custom_metadata: preview.customMetadata }} />
    </div>}
    <Result load={list}>{payload => <>
      <DataTable headings={['Object key', 'Size', 'Actions']} empty="No objects match this prefix."
        rows={(payload?.objects || []).map(item => [
          <button className="link mono" disabled={action.pending} onClick={() => action.run(async () => {
            const type = item.httpMetadata?.contentType;
            const raster = ['image/png', 'image/jpeg', 'image/webp', 'image/gif', 'image/avif'].includes(type) && item.size <= 8 * 1024 * 1024;
            const headers = item.size === 0 ? {} : { Range: raster ? 'bytes=0-8388607' : 'bytes=0-131072' };
            if (item.etag) headers['x-cellhive-r2-only-if'] = encodedJSON({ etagMatches: [item.etag] });
            const response = await api(object(item.key), { raw: true, headers });
            const previewInfo = { ...item, etag: response.headers.get('etag') || item.etag };
            const range = response.headers.get('content-range')?.match(/^bytes 0-(\d+)\/(\d+)$/);
            if (raster && range && Number(range[1]) + 1 === Number(range[2]) && Number(range[2]) <= 8 * 1024 * 1024) {
              setPreview({ ...previewInfo, image: new Blob([await response.blob()], { type }) });
            } else {
              setPreview({ ...previewInfo, ...await readSample(response) });
            }
          })}>{item.key}</button>,
          <Size bytes={item.size} />,
          <div className="actions">
            <button disabled={action.pending} onClick={() => action.run(async () => {
              download(await (await api(object(item.key), { raw: true })).blob(), item.key.split('/').at(-1));
            })}>Download</button>
            <button className="danger quiet" disabled={action.pending} onClick={() => confirmAction(action, 'Delete object “' + item.key + '”?', async () => {
              await api(object(item.key), { method: 'DELETE' }); list.refresh(); setPreview(null);
            }, 'Object deleted.')}>Delete</button>
          </div>,
        ])} />
      <Pager label={'Page ' + cursor.page} previous={cursor.previous} next={cursor.next(payload?.cursor)} />
    </>}</Result>
  </div>;
}
