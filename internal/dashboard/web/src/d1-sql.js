export const quoteIdentifier = name => '"' + name.replaceAll('"', '""') + '"';

export const sqlCommands = [
  ['/?', '', 'Show command help'],
  ['/tables', '', 'List tables and views'],
  ['/describe', '<table>', 'Show columns and types'],
  ['/refresh', '', 'Reload the database catalog'],
  ['/history', '[name]', 'List saved queries or save/open a named query on this browser'],
  ['/bookmark', '[id]', 'Create a PITR bookmark or look up its generated ID'],
  ['/pitrlist', '', 'Open the Time Travel recovery points'],
  ['/clear', '', 'Clear query results and command input'],
];

export const isSQLCommand = text => /^\s*\/[a-z?][^\n]*$/i.test(text);
const quoteString = text => "'" + text.replaceAll("'", "''") + "'";

export const columnTypes = ['INTEGER', 'TEXT', 'REAL', 'BLOB', 'NUMERIC'];
const defaultKeywords = new Set(['NULL', 'CURRENT_DATE', 'CURRENT_TIME', 'CURRENT_TIMESTAMP']);
const numericLiteral = /^[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?$/i;

function checkedName(name, label) {
  const trimmed = name.trim();
  if (!trimmed || trimmed.includes('\0')) throw new Error(label + ' is required and cannot contain a NUL character.');
  return trimmed;
}

function identifierKey(name) {
  return name.replace(/[A-Z]/g, char => char.toLowerCase());
}

export function createTableSQL(name, draft, indexes) {
  const table = quoteIdentifier(checkedName(name, 'Table name'));
  const names = new Set();
  const columns = draft.map(column => {
    const name = checkedName(column.name, 'Column name');
    const key = identifierKey(name);
    if (names.has(key)) throw new Error('Duplicate column: ' + name);
    names.add(key);
    if (!columnTypes.includes(column.type)) throw new Error('Select a valid column type.');
    return { ...column, name };
  });
  const primary = columns.filter(column => column.primary);
  const definitions = columns.map(column => {
    const flags = [
      column.required ? ' NOT NULL' : '',
      primary.length === 1 && column.primary ? ' PRIMARY KEY' : '',
      column.unique ? ' UNIQUE' : '',
    ].join('');
    let value = '';
    if (column.defaultKind === 'text') {
      if (column.defaultValue.includes('\0')) throw new Error('Text defaults cannot contain a NUL character.');
      value = quoteString(column.defaultValue);
    } else if (column.defaultKind === 'number') {
      const input = column.defaultValue.trim();
      if (!numericLiteral.test(input)) throw new Error('Enter a numeric default for ' + column.name + '.');
      value = input;
    } else if (defaultKeywords.has(column.defaultKind)) {
      if (column.required && column.defaultKind === 'NULL') throw new Error('A required column cannot default to NULL.');
      value = column.defaultKind;
    }
    return quoteIdentifier(column.name) + ' ' + column.type + flags + (value ? ' DEFAULT ' + value : '');
  });
  if (primary.length > 1) definitions.push('PRIMARY KEY (' + primary.map(column => quoteIdentifier(column.name)).join(', ') + ')');
  const ddl = ['CREATE TABLE ' + table + ' (\n  ' + definitions.join(',\n  ') + '\n);'];
  for (const index of indexes) {
    const name = quoteIdentifier(checkedName(index.name, 'Index name'));
    const fields = index.columns.map(id => columns.find(column => column.id === id)).filter(Boolean);
    if (!fields.length) throw new Error('Select at least one column for ' + index.name + '.');
    ddl.push('CREATE ' + (index.unique ? 'UNIQUE ' : '') + 'INDEX ' + name + ' ON ' + table + ' (' +
      fields.map(column => quoteIdentifier(column.name)).join(', ') + ');');
  }
  return ddl.join('\n');
}

export function cellText(value) {
  if (value == null) return 'NULL';
  if (value.type === 'integer' || value.type === 'real') return value.value;
  if (value.type === 'text_bytes') return 'Base64: ' + value.value;
  return typeof value === 'object' ? JSON.stringify(value) : String(value);
}

export function resultCSV(columns, rows) {
  const escape = value => {
    if (value == null) return '';
    let text = cellText(value);
    if (typeof value === 'string' && /^[+-]?\d+$/.test(text)) return '"' + text + '"';
    if (typeof value === 'string' && /^(?:[\r\n\t]|\s*[=+\-@])/.test(text)) text = "'" + text;
    return /[",\r\n]/.test(text) ? '"' + text.replaceAll('"', '""') + '"' : text;
  };
  return [columns, ...rows].map(row => row.map(escape).join(',')).join('\r\n') + '\r\n';
}
