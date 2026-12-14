import { useEffect, useMemo, useRef, useState } from 'react';
import { createPortal } from 'react-dom';
import { ArrowDown, ArrowUp, ArrowUpDown, Clipboard, Plus, X } from 'lucide-react';
import { columnTypes, createTableSQL, cellText, quoteIdentifier } from './d1-sql';
import { Feedback, Field, SelectField } from './ui';

const blankColumn = id => ({ id, name: '', type: 'TEXT', primary: false, required: false, unique: false, defaultKind: '', defaultValue: '' });

function SQLPreview({ sql }) {
  const [highlight, setHighlight] = useState(null);
  useEffect(() => {
    let mounted = true;
    import('./d1-editor').then(module => {
      if (mounted) setHighlight(() => module.renderSQLPreview);
    }).catch(() => {});
    return () => { mounted = false; };
  }, []);
  return <pre className="output d1-create-preview" aria-label="SQL preview" tabIndex={0}>
    {sql ? (highlight ? highlight(sql) : sql) : 'Complete the table definition to preview the SQL.'}
  </pre>;
}

export function CreateTable({ busy, feedback, onCreate, onClose }) {
  const ids = useRef(1);
  const [name, setName] = useState('');
  const [columns, setColumns] = useState(() => [blankColumn(0)]);
  const [indexes, setIndexes] = useState([]);
  const [error, setError] = useState('');
  const updateColumn = (id, change) => setColumns(all => all.map(item => item.id === id ? { ...item, ...change } : item));
  const updateIndex = (id, change) => setIndexes(all => all.map(item => item.id === id ? { ...item, ...change } : item));
  let preview;
  let validation;
  try { preview = createTableSQL(name, columns, indexes); }
  catch (error) { validation = error.message; }
  return <form className="d1-create-form" onSubmit={event => {
    event.preventDefault();
    setError(validation || '');
    if (preview) onCreate(name.trim(), preview);
  }}>
    <div className="d1-create-fields stack">
      <Field label="Table name" value={name} onChange={e => setName(e.target.value)} required />
      {columns.map((column, i) => <fieldset key={column.id} className="d1-column-row">
        <legend className="sr-only">Column {i + 1}</legend>
          <Field label="Column name" placeholder="Column name" value={column.name} onChange={e => updateColumn(column.id, { name: e.target.value })} required />
          <SelectField label="Type" value={column.type} onChange={e => updateColumn(column.id, { type: e.target.value })}>
            {columnTypes.map(type => <option key={type}>{type}</option>)}
          </SelectField>
          <div className="d1-column-default">
            <SelectField label="Default" value={column.defaultKind} onChange={e => updateColumn(column.id, { defaultKind: e.target.value, defaultValue: '' })}>
              <option value="">No default</option><option value="text">Text default</option><option value="number">Number default</option>
              {['NULL', 'CURRENT_DATE', 'CURRENT_TIME', 'CURRENT_TIMESTAMP'].map(kind => <option key={kind}>{kind}</option>)}
            </SelectField>
            {['text', 'number'].includes(column.defaultKind) && <Field label="Default value" placeholder="Value" value={column.defaultValue}
              onChange={e => updateColumn(column.id, { defaultValue: e.target.value })} />}
          </div>
        <div className="d1-checks">
          {[['primary', 'Primary key'], ['required', 'Not null'], ['unique', 'Unique']].map(([key, label]) =>
            <label key={key}><input type="checkbox" checked={column[key]} onChange={e => updateColumn(column.id, { [key]: e.target.checked })} /> {label}</label>)}
          {columns.length > 1 && <button type="button" aria-label={'Remove column ' + (i + 1)} onClick={() => {
            setColumns(all => all.filter(item => item.id !== column.id));
            setIndexes(all => all.map(index => ({ ...index, columns: index.columns.filter(id => id !== column.id) })));
          }}><X size={15} /></button>}
        </div>
      </fieldset>)}
      <button type="button" className="fit" onClick={() => setColumns(all => [...all, blankColumn(ids.current++)])}><Plus size={15} /> Add column</button>
      {indexes.map((index, i) => <fieldset key={index.id} className="d1-schema-row">
        <legend>Index {i + 1}</legend>
        <Field label="Index name" value={index.name} onChange={e => updateIndex(index.id, { name: e.target.value })} required />
        <div className="d1-checks">
          <label><input type="checkbox" checked={index.unique} onChange={e => updateIndex(index.id, { unique: e.target.checked })} /> Unique index</label>
          <button type="button" aria-label={'Remove index ' + (i + 1)} onClick={() => setIndexes(all => all.filter(item => item.id !== index.id))}><X size={15} /></button>
        </div>
        <div className="d1-checks" aria-label="Index columns">{columns.map(column => column.name.trim() &&
          <label key={column.id}><input type="checkbox" checked={index.columns.includes(column.id)} onChange={e => updateIndex(index.id, {
            columns: e.target.checked ? [...index.columns, column.id] : index.columns.filter(id => id !== column.id),
          })} /> {column.name}</label>)}</div>
        {index.columns.length > 0 && <p className="muted">Index order: {index.columns.map(id => columns.find(column => column.id === id)?.name).join(', ')}</p>}
      </fieldset>)}
      <button type="button" className="fit" onClick={() => setIndexes(all => [...all, { id: ids.current++, name: '', unique: false, columns: [] }])}><Plus size={15} /> Add index</button>
    </div>
    <div className="d1-create-footer stack">
      <h3>SQL preview</h3>
      <SQLPreview sql={preview} />
      <Feedback state={error ? { error: true, message: error } : feedback?.error ? feedback : null} />
      <div className="actions">
        <button className="primary" disabled={busy}>Create table</button>
        <button type="button" disabled={busy} onClick={onClose}>Cancel</button>
      </div>
    </div>
  </form>;
}

function RowValue({ column, field, change, busy, inserting, focus }) {
  const { name, required, defaultValue, hidden } = column;
  const { mode, value, type, selectable, opaque } = field;
  if (hidden) return <span className="muted">Generated</span>;
  return <>
    {inserting && defaultValue != null ? <select aria-label={'Input for ' + name}
      disabled={busy} value={mode} onChange={event => change({ mode: event.target.value })}>
      <option value="value">Enter value</option>
      <option value="default">Use default</option>
      {!required && <option value="null">NULL</option>}
    </select> : (!required || mode === 'null') && <label className="d1-null">
      <input type="checkbox" aria-label={'NULL for ' + name} checked={mode === 'null'} disabled={busy}
        onChange={event => change({ mode: event.target.checked ? 'null' : 'value' })} /> NULL
    </label>}
    {mode === 'value' && selectable && <select aria-label={'Storage class for ' + name} value={type} disabled={busy}
      onChange={event => change({ type: event.target.value })}>
      <option value="text">Text</option><option value="integer">Integer</option>
      <option value="real">Real</option><option value="blob">BLOB</option>
    </select>}
    {mode === 'value' && opaque && <span className="muted">Text bytes (base64) · preserved</span>}
    {mode === 'value' && <textarea rows={inserting ? 1 : 2} cols={12} ref={focus} aria-label={name + ' value'}
      disabled={busy || opaque} spellCheck={false} placeholder={type === 'blob' ? 'Hex bytes, e.g. 0102' : undefined}
      value={value} onChange={event => change({ value: event.target.value })} />}
    {mode === 'default' && <code title={defaultValue}>{defaultValue}</code>}
  </>;
}

export function RowDraft({ schema, draft, setDraft, busy, onCancel, feedback }) {
  const focus = useRef(null);
  useEffect(() => {
    focus.current?.focus({ preventScroll: true });
    focus.current?.scrollIntoView({ block: 'nearest', inline: 'nearest' });
  }, []);
  const firstEditable = schema.columns.findIndex((column, i) => !column.hidden && draft[i].mode === 'value');
  return <tr className="d1-draft-row">
    <th scope="row">
      <div className="d1-draft-cell">
        New row
        <div className="actions">
          <button type="submit" className="primary" disabled={busy}>Add row</button>
          <button type="button" disabled={busy} onClick={onCancel}>Cancel</button>
        </div>
        <Feedback state={feedback?.error ? feedback : null} />
      </div>
    </th>
    {schema.columns.map((column, i) => <td key={column.name}>
      <div className="d1-draft-cell">
        <RowValue {...{ column, busy }} field={draft[i]} inserting focus={i === firstEditable ? focus : undefined}
          change={patch => setDraft(all => all.map((field, index) => index === i ? { ...field, ...patch } : field))} />
      </div>
    </td>)}
  </tr>;
}

export function EditRow({ schema, draft, setDraft, busy, feedback, onSave, onCancel, columnIndex }) {
  return <form className="d1-edit-form" onSubmit={event => { event.preventDefault(); onSave(); }}>
    <div className="d1-edit-fields stack">
      {schema.columns.map((column, i) => (columnIndex === null || columnIndex === i) && <fieldset className="d1-edit-field" key={column.name}>
        <legend>{column.name}{column.type && <span>{column.type}</span>}</legend>
        <RowValue {...{ column, busy }} field={draft[i]}
          change={patch => setDraft(all => all.map((field, index) => index === i ? { ...field, ...patch } : field))} />
      </fieldset>)}
    </div>
    <div className="d1-edit-footer stack">
      <Feedback state={feedback?.error ? feedback : null} />
      <div className="actions">
        <button type="submit" className="primary" disabled={busy}>{busy ? 'Saving…' : 'Save row'}</button>
        <button type="button" disabled={busy} onClick={onCancel}>Cancel</button>
      </div>
    </div>
  </form>;
}

const resultRowHeight = 36;
const resultScrollStep = 20;

export function D1Grid({ columns, rows, sortable = [], order, onSort, busy, scroll,
  rowOffset = 0, selectedRows = [], activeCell, onSelectRow, onEditCell, onClearSelection, insertRow }) {
  const [preview, setPreview] = useState(null);
  const [copyState, setCopyState] = useState('');
  const [firstRow, setFirstRow] = useState(0);
  const leave = useRef(null);
  const virtual = scroll && rows.length > 200;
  const start = virtual ? Math.max(0, firstRow - resultScrollStep) : 0;
  const end = virtual ? Math.min(rows.length, start + 80) : rows.length;
  const columnWidths = useMemo(() => {
    if (!virtual) return [];
    const sample = rows.slice(0, 25);
    return columns.map((name, i) => {
      const lengths = sample.map(row => Math.min(36, cellText(row[i]).length));
      return Math.min(42, Math.max(12, name.length + 2, ...lengths) + 4);
    });
  }, [columns, rows, virtual]);
  useEffect(() => () => clearTimeout(leave.current), []);
  useEffect(() => { setPreview(null); setCopyState(''); }, [rows]);

  function show(text, element, cell) {
    clearTimeout(leave.current);
    const rect = element.getBoundingClientRect();
    const top = Math.min(rect.bottom + 3, Math.max(8, window.innerHeight - 180));
    const left = Math.max(8, Math.min(rect.left, window.innerWidth - 470));
    setPreview({ text, top, left, cell });
  }
  function hide() {
    clearTimeout(leave.current);
    leave.current = setTimeout(() => setPreview(null), 140);
  }
  async function copy(text) {
    try {
      await navigator.clipboard.writeText(text);
      setCopyState('Copied to clipboard.');
    } catch {
      setCopyState('Clipboard is unavailable in this browser.');
    }
  }

  if (rows.length === 0 && !insertRow) return <p className="empty">No rows returned.</p>;
  return <>
    <div className={'table-scroll' + (scroll ? ' d1-results-scroll' : '')} tabIndex={0} aria-label="D1 results"
      onKeyDown={onSelectRow ? event => {
        if (!busy && event.key === 'Escape') onClearSelection();
      } : undefined}
      onScroll={event => {
        setPreview(null);
        if (virtual) setFirstRow(Math.floor(event.currentTarget.scrollTop / (resultRowHeight * resultScrollStep)) * resultScrollStep);
      }}>
      <table className={'d1-grid' + (virtual ? ' d1-grid-virtual' : '')} aria-rowcount={virtual ? rows.length + 1 : undefined}>
        {virtual && <colgroup>{columnWidths.map((width, i) => <col key={i} style={{ width: width + 'ch' }} />)}</colgroup>}
        <thead><tr>{onSelectRow && <th scope="col" className="d1-row-select">#</th>}
          {columns.map((name, i) => {
            const direction = order?.column === name ? order.direction : null;
            return <th key={i} scope="col" aria-sort={direction ? (direction === 'ASC' ? 'ascending' : 'descending') : undefined}>
              {onSort && sortable.includes(name) ? <button type="button" className="d1-sort quiet" disabled={busy} aria-label={'Sort by ' + name}
                onClick={() => onSort(name)}>
                {name}{direction === 'ASC' ? <ArrowUp size={15} /> : direction === 'DESC' ? <ArrowDown size={15} /> : <ArrowUpDown size={15} />}
              </button> : name}
            </th>;
          })}</tr></thead>
        <tbody>
        {start > 0 && <tr aria-hidden="true" className="d1-grid-spacer"><td colSpan={columns.length} style={{ height: start * resultRowHeight }} /></tr>}
        {rows.slice(start, end).map((row, i) => {
          const index = start + i;
          const selected = selectedRows.includes(index);
          return <tr key={index} aria-rowindex={virtual ? index + 2 : undefined} data-selected={selected || undefined}
            onClick={onSelectRow ? event => {
              if (busy || event.target.closest('button') || (event.detail === 1 && !event.shiftKey && window.getSelection()?.type === 'Range')) return;
              const cell = event.target.closest('td');
              onSelectRow(index, event, cell ? cell.cellIndex - 1 : null);
            } : undefined}>
            {onSelectRow && <th scope="row" className="d1-row-select">
              <button type="button" className="quiet d1-row-number" aria-label={'Select row ' + (rowOffset + index + 1)}
                aria-pressed={selected} disabled={busy} onClick={event => onSelectRow(index, event, null)}>{rowOffset + index + 1}</button>
            </th>}
            {row.map((value, j) => {
              const text = cellText(value);
              const sample = text.slice(0, 70);
              const chars = Array.from(sample.split(/[\r\n]/, 1)[0]);
              const long = chars.length > 34 || /[\r\n]/.test(sample);
              const cell = index + ':' + j;
              return <td key={j} data-active={activeCell?.row === index && activeCell.column === j || undefined}
                onDoubleClick={onEditCell ? event => {
                  if (busy || event.target.closest('button')) return;
                  window.getSelection()?.removeAllRanges();
                  setPreview(null);
                  onEditCell(index, j);
                } : undefined}><div className="d1-cell"
                onMouseEnter={event => {
                  const code = event.currentTarget.querySelector('code');
                  if (long || code.scrollWidth > code.clientWidth) show(text, event.currentTarget, cell);
                }} onMouseLeave={hide}>
                <code className={value == null ? 'muted' : undefined} onFocus={long ? event => show(text, event.currentTarget, cell) : undefined}
                  onBlur={long ? hide : undefined} tabIndex={long ? 0 : undefined}>{long ? chars.slice(0, 34).join('') + '…' : text}</code>
                {(long || preview?.cell === cell) && <button type="button" className="d1-copy quiet" aria-label={'Copy ' + columns[j]} title="Copy value" onClick={() => copy(text)}>
                  <Clipboard size={14} />
                </button>}
              </div></td>;
            })}
          </tr>;
        })}
        {end < rows.length && <tr aria-hidden="true" className="d1-grid-spacer"><td colSpan={columns.length} style={{ height: (rows.length - end) * resultRowHeight }} /></tr>}
        {insertRow}
        </tbody>
      </table>
    </div>
    {copyState && <p className="muted" role="status">{copyState}</p>}
    {preview && createPortal(<pre className="d1-value-tooltip" role="tooltip"
      style={{ top: preview.top, left: preview.left }} onMouseEnter={() => clearTimeout(leave.current)} onMouseLeave={hide}>
      {preview.text}
    </pre>, document.body)}
  </>;
}
