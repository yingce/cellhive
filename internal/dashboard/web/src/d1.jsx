import { useEffect, useMemo, useState } from 'react';
import { account, dashboard, download, segment, url, useAction, useLoad } from './api';
import { isSQLCommand, resultCSV, sqlCommands } from './d1-sql';
import { D1RestoreActions, D1TimeTravel } from './d1-pitr';
import { CreateTable, D1Grid, EditRow, RowDraft } from './d1-table';
import { rowDraft, rowIdentity, rowStatement, tableMetadata, tableMetadataSQL, tablePageSQL } from './d1-data';
import { confirmAction, DataTable, Details, Drawer, Feedback, Field, Pager, Refresh, Result, SelectField, submit, TextArea } from './ui';

const pageSize = 25;
function resultRows(value) {
  return value?.results?.[0]?.rows || [];
}

function useD1Catalog(api, path) {
  const load = useLoad(api, path);
  const catalog = useMemo(() => {
    const objects = new Map();
    const functions = [];
    for (const [kind, name, type, column, columnType, required, primary] of load.value?.rows || []) {
      if (kind === 1) {
        functions.push([name, required]);
        continue;
      }
      if (!objects.has(name)) objects.set(name, { type, columns: [] });
      if (column != null) objects.get(name).columns.push([column, columnType, required, primary]);
    }
    const tables = [...objects].map(([name, { columns }]) => [name, columns.map(([column]) => column)]);
    return { objects, tables, functions };
  }, [load.value]);
  return { ...catalog, load };
}

function D1Result({ part, index, database }) {
  const columns = part.columns || [];
  const rows = part.rows || [];
  return <section className="stack d1-result">
    <div className="between">
      <div className="actions">
        <h3>Query results{index > 0 ? ' · ' + (index + 1) : ''}</h3>
        {columns.length > 0 && <span className="muted">{rows.length.toLocaleString()} {rows.length === 1 ? 'row' : 'rows'}</span>}
      </div>
      {columns.length > 0 && <div className="actions">
          <button type="button" onClick={() => download(new Blob([resultCSV(columns, rows)], { type: 'text/csv;charset=utf-8' }), database + '-result-' + (index + 1) + '.csv')}>Export CSV</button>
          <button type="button" onClick={() => download(new Blob([JSON.stringify({ columns, rows, meta: part.meta }, null, 2)], { type: 'application/json' }), database + '-result-' + (index + 1) + '.json')}>Export JSON</button>
      </div>}
    </div>
    {columns.length > 0 && <D1Grid columns={columns} rows={rows} scroll />}
    {part.meta && <div className="d1-result-meta">
      <span>Changes {part.meta.changes ?? '—'}</span>
      <span>Duration {part.meta.duration == null ? '—' : Number(part.meta.duration).toLocaleString(undefined, { maximumFractionDigits: 2 }) + ' ms'}</span>
      <span>Last row ID {part.meta.last_row_id ?? '—'}</span>
    </div>}
  </section>;
}

export function SQLInput({ catalog, value, onChange, onRun, slashCommands = true }) {
  const [Editor, setEditor] = useState(null);
  const [typing, setTyping] = useState(false);
  useEffect(() => {
    let active = true;
    import('./d1-editor').then(module => {
      if (active) setEditor(() => module.default);
    }).catch(() => {
      // The plain input remains usable if the enhancement cannot load.
    });
    return () => { active = false; };
  }, []);
  if (Editor && !typing) return <Editor tables={catalog.tables} functions={catalog.functions} {...{ value, onChange, onRun, slashCommands }} />;
  return <textarea aria-label="SQL" className="d1-command-input" rows={1} spellCheck={false}
    placeholder={slashCommands ? 'Enter SQL or /?' : 'Enter SQL'} value={value} onChange={event => onChange(event.target.value)}
    onFocus={() => setTyping(true)} onBlur={() => setTyping(false)} onKeyDown={event => {
      if (event.key !== 'Enter' || event.nativeEvent.isComposing) return;
      if (event.metaKey || event.ctrlKey) {
        event.preventDefault();
        const { selectionStart, selectionEnd } = event.currentTarget;
        if (selectionStart !== selectionEnd) onRun(value.slice(selectionStart, selectionEnd), true);
      } else if (slashCommands && !event.shiftKey && isSQLCommand(value)) {
        event.preventDefault();
        onRun(value, false);
      }
    }} />;
}

function loadHistory(key, legacyKey) {
  try {
    const items = JSON.parse(localStorage.getItem(key) ?? localStorage.getItem(legacyKey) ?? '[]');
    return Array.isArray(items) ? items.filter(item => typeof item?.name === 'string' && typeof item?.sql === 'string') : [];
  } catch { return []; }
}

function CatalogResult({ catalog, view }) {
  return <Result load={catalog.load}>{() => {
    if (view.kind === 'tables') {
      return <DataTable headings={['Name', 'Type']} rows={[...catalog.objects].map(([name, object]) => [name, object.type])}
        empty="No tables or views." />;
    }
    const entry = catalog.objects.get(view.name) ||
      [...catalog.objects].find(([name]) => name.toLowerCase() === view.name.toLowerCase())?.[1];
    if (!entry) return <p className="empty">No table or view named {view.name}.</p>;
    return <DataTable headings={['Column', 'Type', 'Not null', 'Primary key']}
      rows={entry.columns.map(([name, type, required, primary]) => [name, type || '—', required ? 'Yes' : '—', primary || '—'])} />;
  }}</Result>;
}

function D1SQL({ api, catalogPath, pitr, consolePath, historyPath, resource, namespace, refresh, onTabChange, openResource }) {
  const catalog = useD1Catalog(api, catalogPath);
  const pitrStatus = useLoad(api, pitr('status'));
  const [sql, setSQL] = useState('');
  const [result, setResult] = useState(null);
  const [view, setView] = useState(null);
  const [lastSQL, setLastSQL] = useState('');
  const [showHistory, setShowHistory] = useState(false);
  const historyKey = 'cellhive.sql-history:' + historyPath;
  const [history, setHistory] = useState(() => loadHistory(historyKey, 'cellhive.sql-bookmarks:' + historyPath));
  const action = useAction();

  function storeHistory(items) {
    localStorage.setItem(historyKey, JSON.stringify(items));
    setHistory(items);
  }

  function run(value, selectedOnly) {
    const statement = value.trim();
    if (!statement || action.pending) return;
    if (!selectedOnly && isSQLCommand(statement)) {
      const [token, argument = ''] = statement.split(/\s+(.+)/s, 2);
      const command = token.toLowerCase();
      const name = argument.trim();
      if (command === '/history') {
        if (!name) { setShowHistory(true); return; }
        const entry = history.find(item => item.name === name);
        if (entry) { setSQL(entry.sql); return; }
        action.run(async () => {
          if (!lastSQL) throw new Error('Run the SQL you want to save first.');
          if (name.length > 60) throw new Error('Use a query name of 60 characters or fewer.');
          storeHistory([...history, { name, sql: lastSQL }]);
          setShowHistory(true);
        }, 'Query saved.');
        return;
      }
      if (command === '/bookmark') {
        action.run(async () => {
          if (name && !/^[a-f0-9]{64}$/i.test(name)) throw new Error('Use /bookmark to create a bookmark or enter its generated ID.');
          const point = name ? await api(pitr('bookmark', { bookmark: name.toLowerCase() })) :
            await api(pitr('bookmark'), { method: 'POST' });
          setResult(null);
          setView({ kind: 'bookmark', point });
        });
        return;
      }
      if (!name && command === '/pitrlist') {
        onTabChange('Time Travel');
        return;
      }
      if (command === '/describe' && name) {
        setResult(null); setView({ kind: 'describe', name }); return;
      }
      if (!name && (command === '/tables' || command === '/refresh')) {
        if (command === '/refresh') catalog.load.refresh();
        setResult(null); setView({ kind: 'tables' }); return;
      }
      if (!name && command === '/?') {
        setResult(null); setView({ kind: 'help' }); return;
      }
      if (!name && command === '/clear') {
        setResult(null); setView(null); setSQL('');
        action.run(async () => {});
        return;
      }
      action.run(async () => { throw new Error('Type /? for command syntax.'); });
      return;
    }
    action.run(async () => {
      setResult(null); setView(null);
      const payload = await api(consolePath, { method: 'POST', json: { sql: statement } });
      if (payload.format !== 'lossless') throw new Error('The SQL outcome could not be confirmed. Check the database before retrying.');
      setResult(payload.results.map(part => ({
        ...part, meta: { duration: part.duration_ms, changes: part.rows_affected, last_row_id: part.last_row_id },
      })));
      setLastSQL(statement);
      if (/\b(?:CREATE|ALTER|DROP|ATTACH|DETACH|VACUUM)\b/i.test(statement)) catalog.load.refresh();
    }, 'SQL completed.');
  }

  return <div className="stack">
    <Feedback state={action.feedback} />
    {result?.map((part, index) => <D1Result key={index} part={part} index={index} database={resource.name} />)}
    {view?.kind === 'help' && <DataTable headings={['Command', 'Description']}
      rows={sqlCommands.map(([command, argument, detail]) => [<code>{[command, argument].filter(Boolean).join(' ')}</code>, detail])} />}
    {view?.kind === 'bookmark' && <section className="stack">
      <div className="between"><h3>PITR bookmark</h3>
        <D1RestoreActions key={view.point.bookmark} {...{ api, pitr, resource, namespace, openResource }} point={view.point} disabled={action.pending} canReplace={pitrStatus.value?.can_replace}
          onRestored={(database, replaced) => {
            setView({ kind: 'restored', ...database, replaced });
            if (replaced) catalog.load.refresh();
            refresh();
          }} />
      </div>
      <Details value={view.point} />
    </section>}
    {view?.kind === 'restored' && <p role="status" className="notice success">
      {view.replaced ? 'Replaced database ' : 'Restored to database '}<strong>{view.name}</strong>.{' '}<button className="link" onClick={() => openResource(view.id)}>Open database</button>
    </p>}
    {['tables', 'describe'].includes(view?.kind) && <CatalogResult catalog={catalog} view={view} />}
    {catalog.load.error && !['tables', 'describe'].includes(view?.kind) && <div className="actions">
      <p className="muted">Could not load SQL suggestions.</p><button type="button" onClick={catalog.load.refresh}>Retry suggestions</button>
    </div>}
    <form className="stack" onSubmit={event => { event.preventDefault(); run(sql, false); }}>
      <div className="d1-command">
        <SQLInput catalog={catalog} value={sql} onChange={setSQL} onRun={run} />
        <button type="submit" disabled={action.pending || !sql.trim()} className="primary">{action.pending ? 'Running…' : 'Run SQL'}</button>
      </div>
      <p className="muted"><code>/?</code> lists commands. Select SQL and press <kbd>⌘</kbd>/<kbd>Ctrl</kbd> + <kbd>Enter</kbd> to run the selection.</p>
    </form>
    {showHistory && <Drawer title="SQL history" onClose={() => setShowHistory(false)}>
      {history.length ? <DataTable headings={['Name', 'SQL', 'Actions']} rows={history.map(item => [
        item.name, <code>{item.sql.slice(0, 120)}{item.sql.length > 120 ? '…' : ''}</code>,
        <div className="actions">
          <button onClick={() => { setSQL(item.sql); setShowHistory(false); }}>Open</button>
          <button onClick={() => action.run(async () => storeHistory(history.filter(entry => entry.name !== item.name)))}>Remove</button>
        </div>,
      ])} /> : <p className="empty">No saved queries.</p>}
      <Feedback state={action.feedback?.error ? action.feedback : null} />
    </Drawer>}
  </div>;
}

function D1Data({ api, namespace, native, consolePath, resource }) {
  const stats = useLoad(api, url('/v1/d1/stats', { namespace, resource_id: resource.id }));
  const [table, setTable] = useState('');
  const [page, setPage] = useState(0);
  const [rows, setRows] = useState(null);
  const [schema, setSchema] = useState(null);
  const [order, setOrder] = useState(null);
  const [creating, setCreating] = useState(false);
  const [selection, setSelection] = useState({ rows: [], anchor: null, column: null });
  const [multiSelect, setMultiSelect] = useState(false);
  const [editingColumn, setEditingColumn] = useState(null);
  const [draft, setDraft] = useState(null);
  const [deleting, setDeleting] = useState(false);
  const [writeUnknown, setWriteUnknown] = useState(false);
  const action = useAction();
  const query = (sql, params) => api(native('query'), { method: 'POST', json: { sql, params } }).then(result => {
    if (result.format !== 'lossless') throw new Error('Lossless row editing is unavailable on this owner. Refresh and try again.');
    return result;
  });

  async function showTable(name, pageIndex, sorting, refreshSchema = false) {
    setTable(name);
    setPage(pageIndex);
    setOrder(sorting);
    setRows(null);
    clearSelection();
    setDraft(null);
    setDeleting(false);
    if (!name) { setSchema(null); return; }
    const metadata = refreshSchema || !schema ? tableMetadata(resultRows(await query(tableMetadataSQL, [name]))) : schema;
    const sort = sorting && metadata.columns.some(column => column.name === sorting.column &&
      (column.primary === 1 || column.indexed)) ? sorting : null;
    const sql = tablePageSQL(name, metadata, sort);
    const loadPage = async index => {
      const page = resultRows(await query(sql, [pageSize + 1, index * pageSize]));
      if (page.some(row => row.at(-1)?.value !== metadata.version.value)) {
        throw new Error('The table schema changed. Refresh the table and try again.');
      }
      return page;
    };
    let values = await loadPage(pageIndex);
    if (pageIndex > 0 && !values.length) {
      pageIndex -= 1;
      values = await loadPage(pageIndex);
    }
    setPage(pageIndex);
    setSchema(metadata);
    setOrder(sort);
    setRows(values);
  }

  const selected = selection.rows;
  const row = selected.length === 1 ? rows?.[selected[0]] : null;
  const canMutate = selected.length > 0 && selected.every(index => rowIdentity(schema, rows[index]));
  const cellEditable = row && selection.column !== null && !schema.columns[selection.column].hidden;

  function clearSelection() {
    setSelection({ rows: [], anchor: null, column: null });
  }

  function selectRow(index, event, column) {
    setSelection(previous => {
      if (event.shiftKey && previous.anchor !== null) {
        const start = Math.min(previous.anchor, index);
        const end = Math.max(previous.anchor, index);
        return { rows: Array.from({ length: end - start + 1 }, (_, i) => start + i), anchor: previous.anchor, column };
      }
      const includes = previous.rows.includes(index);
      if (event.ctrlKey || event.metaKey || multiSelect) {
        return { rows: includes ? previous.rows.filter(item => item !== index) : [...previous.rows, index], anchor: index, column: includes ? null : column };
      }
      // Clicking a different field of the same row moves the active cell.
      if (previous.rows.length === 1 && includes && (column === null || previous.column === column)) {
        return { rows: [], anchor: null, column: null };
      }
      return { rows: [index], anchor: index, column };
    });
  }

  function openEdit(index, column = null) {
    const target = rows[index];
    if (!rowIdentity(schema, target) || (column !== null && schema.columns[column].hidden)) return;
    action.clear();
    setSelection({ rows: [index], anchor: index, column: column ?? selection.column });
    setEditingColumn(column);
    setDraft(rowDraft(schema, target));
  }

  async function submitRowWrite(path, payload, expectedRows) {
    if (writeUnknown) return;
    try {
      const result = await api(native(path), { method: 'POST', json: payload });
      if (result?.success !== true || result.results?.length !== expectedRows ||
          result.results.some(item => item.rows_affected !== 1)) {
        throw new Error('Missing write acknowledgement.');
      }
    } catch (error) {
      if (error.status === undefined || error.status === 408 || error.status >= 500) {
        setWriteUnknown(true);
        throw new Error('The write result is unknown. Check the current rows before trying again.');
      }
      throw error;
    }
    await showTable(table, page, order);
  }

  async function deleteRows() {
    const statements = selected.map(index => {
      const target = rows[index];
      return rowStatement(table, schema, null, target, rowIdentity(schema, target));
    });
    if (statements.length === 1) {
      await submitRowWrite('row-edit', statements[0], 1);
    } else {
      await submitRowWrite('row-batch', { statements }, statements.length);
    }
  }

  async function mutate(fields, target) {
    const statement = rowStatement(table, schema, fields, target, target ? rowIdentity(schema, target) : null);
    await submitRowWrite(target ? 'row-edit' : 'query', statement, 1);
  }

  function checkRows() {
    action.run(async () => {
      await showTable(table, page, order, true);
      setWriteUnknown(false);
    });
  }

  const inserting = draft !== null && selected.length === 0;
  const rowNumber = row ? page * pageSize + selected[0] + 1 : null;
  const deleteLabel = selected.length === 1 ? 'Delete row' : 'Delete rows';
  function closeEdit() { if (!writeUnknown) { setDraft(null); action.clear(); } }
  function closeDelete() { if (!writeUnknown) { setDeleting(false); action.clear(); } }

  return <div className="stack">
    <Feedback state={draft || deleting ? null : action.feedback} />
    {writeUnknown && !deleting && !draft && <button type="button" disabled={action.pending} onClick={checkRows}>Check current rows</button>}
    {writeUnknown && inserting && <button type="button" disabled={action.pending} onClick={checkRows}>Check current rows</button>}
    <Result load={stats}>{payload => {
      const tables = payload?.stats?.table_names || [];
      return <>
        <div className="between">
          <SelectField label="Table" value={table} disabled={action.pending || writeUnknown || draft !== null} onChange={event => {
            const name = event.target.value;
            action.run(() => showTable(name, 0, null, true));
          }}>
            <option value="">Select a table</option>
            {table && !tables.includes(table) && <option>{table}</option>}
            {tables.map(name => <option key={name}>{name}</option>)}
          </SelectField>
          <div className="actions">
            <button className="primary" disabled={action.pending || writeUnknown || creating || draft !== null} onClick={() => setCreating(true)}>Create table</button>
            <button disabled={action.pending || writeUnknown || !rows || !schema?.writable || draft !== null} onClick={() => {
              clearSelection();
              setDraft(rowDraft(schema));
            }}>Insert row</button>
            <button disabled={action.pending || !table} onClick={() => action.run(async () => {
              const response = await api(native('export', { table }), { raw: true });
              download(await response.blob(), resource.name + '-' + table + '.sql');
            }, 'Table exported.')}>Export table SQL</button>
            <Refresh disabled={action.pending || writeUnknown || draft !== null} onClick={() => {
              stats.refresh();
              if (table) action.run(() => showTable(table, page, order, true));
            }} />
          </div>
        </div>
        {creating && <Drawer title="Create table" className="d1-create-drawer" busy={action.pending} onClose={() => setCreating(false)}>
          <CreateTable busy={action.pending} feedback={action.feedback} onClose={() => setCreating(false)} onCreate={(name, sql) => action.run(async () => {
            await api(consolePath, { method: 'POST', json: { sql } });
            setCreating(false);
            stats.refresh();
            await showTable(name, 0, null, true);
          }, 'Table created.')} />
        </Drawer>}
        {!table && <p className="empty">{tables.length ? 'Select a table to browse its rows.' : 'This database has no tables.'}</p>}
        {rows && <>
          {schema.writable && rows.length > 0 && <div className="d1-selection-bar">
            <span aria-live="polite">{rowNumber !== null ? 'Row ' + rowNumber + ' selected' :
              selected.length ? selected.length + ' rows selected' : 'Select a row'}
              {selected.length > 0 && !canMutate && <span className="muted"> · No unique key</span>}
            </span>
            <div className="actions" role="group" aria-label="Row actions">
              <button type="button" aria-pressed={multiSelect} disabled={action.pending || writeUnknown || Boolean(draft)}
                title="Toggle click-to-select multiple rows. Ctrl/Cmd-click and Shift-click also work."
                onClick={() => setMultiSelect(value => !value)}>Multi-select</button>
              <button type="button" disabled={!selected.length || action.pending || writeUnknown || Boolean(draft)} onClick={clearSelection}>Clear selection</button>
              <button type="button" disabled={!row || !canMutate || action.pending || writeUnknown || Boolean(draft)}
                onClick={() => openEdit(selected[0])}>Edit row</button>
              <button type="button" disabled={!cellEditable || !canMutate || action.pending || writeUnknown || Boolean(draft)}
                onClick={() => openEdit(selected[0], selection.column)}>Edit cell</button>
              <button type="button" className="danger" disabled={!canMutate || action.pending || writeUnknown || Boolean(draft)} onClick={() => {
                action.clear();
                setDeleting(true);
              }}>{deleteLabel}</button>
            </div>
          </div>}
          <form onSubmit={event => {
            event.preventDefault();
            if (inserting && !writeUnknown) action.run(() => mutate(draft, null), 'Row inserted.');
          }}>
            <D1Grid columns={schema.columns.map(column => column.name)}
              rows={rows.slice(0, pageSize).map(values => values.slice(0, schema.columns.length))}
              busy={action.pending || writeUnknown || draft !== null}
              sortable={schema.columns.filter(column => column.primary === 1 || column.indexed).map(column => column.name)}
              order={order} onSort={column => action.run(() => showTable(table, 0, { column,
                direction: order?.column === column && order.direction === 'ASC' ? 'DESC' : 'ASC' }))}
              rowOffset={page * pageSize} selectedRows={selected} activeCell={row && selection.column !== null ? { row: selected[0], column: selection.column } : null}
              onSelectRow={schema.writable ? selectRow : undefined}
              onEditCell={schema.writable ? openEdit : undefined} onClearSelection={clearSelection}
              insertRow={inserting ? <RowDraft {...{ schema, draft, setDraft }} busy={action.pending || writeUnknown}
                feedback={action.feedback} onCancel={closeEdit} /> : null} />
          </form>
          {draft && !inserting && <Drawer title={editingColumn === null ? 'Edit row' : 'Edit cell'} className="d1-edit-drawer" busy={action.pending || writeUnknown} onClose={closeEdit}>
            {writeUnknown ? <>
              <Feedback state={action.feedback} />
              <button type="button" disabled={action.pending} onClick={checkRows}>Check current rows</button>
            </> : <EditRow {...{ schema, draft, setDraft }} columnIndex={editingColumn} busy={action.pending} feedback={action.feedback} onCancel={closeEdit}
              onSave={() => action.run(() => mutate(draft, row), 'Row updated.')} />}
          </Drawer>}
          {deleting && <Drawer title={deleteLabel} hideClose className="d1-delete-dialog" busy={action.pending || writeUnknown} onClose={closeDelete}>
            <p>Delete {rowNumber !== null ? 'row ' + rowNumber : selected.length + ' selected rows'} from <strong>{table}</strong>? This cannot be undone.</p>
            <Feedback state={action.feedback} />
            <div className="actions">
              {writeUnknown ? <button type="button" disabled={action.pending} onClick={checkRows}>Check current rows</button> : <>
              <button type="button" disabled={action.pending} onClick={closeDelete}>Cancel</button>
              <button type="button" className="danger" disabled={action.pending}
                onClick={() => action.run(deleteRows, selected.length === 1 ? 'Row deleted.' : selected.length + ' rows deleted.')}>{action.pending ? 'Deleting…' : deleteLabel}</button></>}
            </div>
          </Drawer>}
          <Pager label={rows.length ? 'Rows ' + (page * pageSize + 1) + '–' + (page * pageSize + Math.min(rows.length, pageSize)) : 'Page ' + (page + 1)}
            previous={page > 0 && !action.pending && !writeUnknown && !draft ? () => action.run(() => showTable(table, page - 1, order)) : null}
            next={rows.length > pageSize && !action.pending && !writeUnknown && !draft ? () => action.run(() => showTable(table, page + 1, order)) : null} />
        </>}
      </>;
    }}</Result>
  </div>;
}

function D1Transfer({ api, native, resource }) {
  const action = useAction();
  const [format, setFormat] = useState('sql');
  return <div className="stack">
    <Feedback state={action.feedback} />
    <div className="editor stack">
      <h3>Export database</h3>
      <form className="toolbar" onSubmit={event => {
        event.preventDefault();
        const mode = new FormData(event.currentTarget).get('mode');
        action.run(async () => {
          const path = format === 'sqlite' ? native('dump') : native('export', {
            no_schema: mode === 'data' ? 1 : null, no_data: mode === 'schema' ? 1 : null,
          });
          download(await (await api(path, { raw: true })).blob(), resource.name + '.' + format);
        }, 'Database exported.');
      }}>
        <SelectField label="Format" value={format} onChange={e => setFormat(e.target.value)}>
          <option value="sql">SQL script</option><option value="sqlite">SQLite database (.sqlite)</option>
        </SelectField>
        {format === 'sql' && <SelectField label="Contents" name="mode">
          <option value="all">Schema and data</option><option value="schema">Schema only</option><option value="data">Data only</option>
        </SelectField>}
        <button className="primary" disabled={action.pending}>Export database</button>
      </form>
    </div>
    <form className="editor stack" onSubmit={event => {
      event.preventDefault();
      const file = new FormData(event.currentTarget).get('sql');
      confirmAction(action, 'Import this SQL script into “' + resource.name + '”?', async () => {
        if (!crypto.subtle) throw new Error('Open the admin console over HTTPS to import SQL.');
        const bytes = await file.arrayBuffer();
        const digest = Array.from(new Uint8Array(await crypto.subtle.digest('SHA-256', bytes)), byte => byte.toString(16).padStart(2, '0')).join('');
        await api(native('import'), { method: 'POST', json: { digest, sql: new TextDecoder('utf-8', { fatal: true, ignoreBOM: true }).decode(bytes) } });
      }, 'Import completed.');
    }}>
      <Field label="SQL file" name="sql" type="file" accept=".sql,text/plain" required />
      <button disabled={action.pending} className="primary fit">Import SQL</button>
    </form>
  </div>;
}

function D1Migrations({ api, native, resource }) {
  const action = useAction();
  const migrations = useLoad(api, native('migrations'));
  return <div className="stack">
    <Feedback state={action.feedback} />
    <Result load={migrations}>{payload => {
      const values = payload?.migrations || [];
      return <DataTable headings={['Migration', 'Applied at']} rows={values.map(item => [
        item.name, item.applied_at ? new Date(item.applied_at * 1000).toLocaleString() : '—',
      ])} empty="No migrations applied." />;
    }}</Result>
    <form className="editor stack" onSubmit={event => {
      event.preventDefault();
      const fields = new FormData(event.currentTarget);
      confirmAction(action, 'Apply this migration to “' + resource.name + '”?', async () => {
        await api(native('migrations'), { method: 'POST', json: { name: fields.get('name'), sql: fields.get('sql') } });
        migrations.refresh();
      }, 'Migration completed.');
    }}>
      <Field label="Migration filename" name="name" placeholder="0001_create_table.sql" pattern=".+[.]sql" required />
      <TextArea label="Migration SQL" name="sql" required rows={5} />
      <button disabled={action.pending} className="primary fit">Apply migration</button>
    </form>
  </div>;
}

export function D1Panel({ api, namespace, resource, tab, refresh, onTabChange, openResource }) {
  const native = (operation, params) => dashboard('d1/' + operation, { ns: namespace, db: resource.id, ...params });
  const consolePath = native('console');
  const historyPath = url(account(namespace, '/d1/database/' + segment(resource.id) + '/query'), { format: 'lossless' });
  const pitr = (operation, params) => {
    const query = { scope: namespace + '/__d1__/' + resource.id, ...params };
    return operation === 'status' ? dashboard('d1/pitr/status', { ...query, namespace }) : url('/v1/control/d1/pitr/' + operation, query);
  };
  if (tab === 'SQL') return <D1SQL {...{ api, resource, namespace, consolePath, historyPath, refresh, pitr, onTabChange, openResource }} catalogPath={native('catalog')} />;
  if (tab === 'Time Travel') return <D1TimeTravel {...{ api, pitr, resource, namespace, refresh, openResource }} />;
  if (tab === 'Data') return <D1Data {...{ api, namespace, native, consolePath, resource }} />;
  if (tab === 'Import and export') return <D1Transfer {...{ api, native, resource }} />;
  if (tab === 'Migrations') return <D1Migrations {...{ api, native, resource }} />;
  return null;
}
