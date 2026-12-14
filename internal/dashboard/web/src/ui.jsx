import { ChevronLeft, ChevronRight, RefreshCw } from 'lucide-react';
import { useEffect, useId, useRef } from 'react';

export function Drawer({ title, onClose, busy, className = '', hideClose = false, children }) {
  const ref = useRef(null);
  const label = useId();
  useEffect(() => {
    const dialog = ref.current;
    dialog.showModal();
    return () => dialog.close();
  }, []);
  return <dialog ref={ref} className={'form-drawer ' + className} aria-labelledby={label} onCancel={event => {
    event.preventDefault();
    if (!busy) onClose();
  }}>
    <div className="drawer-heading"><h2 id={label}>{title}</h2>{!hideClose && <button type="button" disabled={busy} onClick={onClose}>Close</button>}</div>
    <div className="drawer-content stack">{children}</div>
  </dialog>;
}

export function Feedback({ state }) {
  if (!state?.message) return null;
  return <p className={state.error ? 'notice error' : 'notice success'} role={state.error ? 'alert' : 'status'}>{state.message}</p>;
}

export function Result({ load, children }) {
  if (load.loading) return <div className="loading" role="status">Loading…</div>;
  if (load.error) return <div className="stack">
    <Feedback state={{ message: load.error.message, error: true }} />
    <button className="fit" onClick={load.refresh}>Retry</button>
  </div>;
  return children(load.value);
}

export function Refresh({ onClick, disabled }) {
  return <button onClick={onClick} disabled={disabled}><RefreshCw size={15} /> Refresh</button>;
}

export function Tabs({ options, active, onChange }) {
  return <nav className="tabs" aria-label="Resource sections">
    {options.map(option => <button key={option} type="button" aria-current={active === option ? 'page' : undefined}
      onClick={() => onChange(option)}>{option}</button>)}
  </nav>;
}

export function Field({ label, ...props }) {
  return <label className="field"><span>{label}</span><input {...props} /></label>;
}

export function TextArea({ label, ...props }) {
  return <label className="field"><span>{label}</span><textarea aria-label={label} spellCheck="false" {...props} /></label>;
}

export function SelectField({ label, children, ...props }) {
  return <label className="field"><span>{label}</span><select aria-label={label} {...props}>{children}</select></label>;
}

export function Pager({ previous, next, label }) {
  return <div className="pager">
    <span>{label}</span>
    <div className="actions">
      <button disabled={!previous} onClick={previous}><ChevronLeft size={15} /> Previous</button>
      <button disabled={!next} onClick={next}>Next <ChevronRight size={15} /></button>
    </div>
  </div>;
}

export function DataTable({ headings, rows, empty = 'No results.' }) {
  if (!rows.length) return <p className="empty">{empty}</p>;
  return <div className="table-scroll" tabIndex={0} aria-label="Results table">
    <table><thead><tr>{headings.map((heading, index) => <th key={index} scope="col">{heading}</th>)}</tr></thead>
      <tbody>{rows.map((row, index) => <tr key={index}>{row.map((cell, column) => <td key={column}>{cell}</td>)}</tr>)}</tbody>
    </table>
  </div>;
}

export function formatBytes(value) {
  if (!Number.isFinite(value)) return '—';
  const units = ['B', 'KiB', 'MiB', 'GiB', 'TiB', 'PiB'];
  let unit = 0;
  let scaled = value;
  while (Math.abs(scaled) >= 1024 && unit < units.length - 1) {
    scaled /= 1024;
    unit += 1;
  }
  return new Intl.NumberFormat(undefined, { maximumFractionDigits: unit ? 2 : 0 }).format(scaled) + ' ' + units[unit];
}

export function Size({ bytes }) {
  return <span title={Number.isFinite(bytes) ? bytes.toLocaleString() + ' bytes' : undefined}>{formatBytes(bytes)}</span>;
}

const isSize = name => /(^|_)bytes(?:_|$)|Bytes$|^(size|page_size|codesize)$/.test(name);

function formatSizes(value, name = '') {
  if (Number.isFinite(value) && isSize(name)) return formatBytes(value);
  if (Array.isArray(value)) return value.map(item => formatSizes(item));
  if (value && typeof value === 'object') return Object.fromEntries(Object.entries(value).map(([key, item]) => [key, formatSizes(item, key)]));
  return value;
}

export function Attributes({ values, sizes = false }) {
  return <dl className="attributes">{Object.entries(values).map(([name, value]) =>
    <div key={name}><dt>{name.replaceAll('_', ' ')}</dt><dd>{typeof value === 'object' && value !== null
      ? <pre>{JSON.stringify(sizes ? formatSizes(value) : value, null, 2)}</pre> : sizes && Number.isFinite(value) && isSize(name) ? <Size bytes={value} /> : String(value ?? '—')}</dd></div>)}</dl>;
}

export function Details({ value, sizes = false }) {
  if (value == null) return <p className="empty">No data returned.</p>;
  return Array.isArray(value) ? <pre className="output">{JSON.stringify(value, null, 2)}</pre> : <Attributes values={value} sizes={sizes} />;
}

export function parseJSON(text, fallback) {
  return text.trim() ? JSON.parse(text) : fallback;
}

export function parseJSONArray(text, label, example) {
  const value = parseJSON(text, []);
  if (!Array.isArray(value)) throw new Error(label + ' must be a JSON array. Example: ' + example);
  return value;
}

export function submit(action, task, success) {
  return event => {
    event.preventDefault();
    const values = new FormData(event.currentTarget);
    action.run(() => task(values), success);
  };
}

export function confirmAction(action, message, task, success) {
  if (window.confirm(message)) action.run(task, success);
}
