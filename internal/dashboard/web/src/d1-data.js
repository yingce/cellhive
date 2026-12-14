import { quoteIdentifier } from './d1-sql';

export const tableMetadataSQL = `SELECT c.name, c.type, c."notnull", c.dflt_value, c.pk, c.hidden,
  t.type, t.wr, s.schema_version,
  EXISTS (SELECT 1 FROM pragma_index_list(t.name, 'main') i JOIN pragma_index_xinfo(i.name, 'main') x
    WHERE i.partial=0 AND x.seqno=0 AND x.cid=c.cid AND x.key=1)
  FROM pragma_table_list t JOIN pragma_table_xinfo(t.name, 'main') c CROSS JOIN pragma_schema_version s
  WHERE t.schema='main' AND t.name=? ORDER BY c.cid`;

const source = name => 'main.' + quoteIdentifier(name);
const columnRef = name => 'd.' + quoteIdentifier(name);
const sqlType = column => column.type.toUpperCase();
const versionCheck = '(SELECT schema_version FROM pragma_schema_version) = ?';

function allPredicates(terms) {
  if (terms.length === 1) return terms[0];
  const middle = Math.floor(terms.length / 2);
  return '(' + allPredicates(terms.slice(0, middle)) + ') AND (' + allPredicates(terms.slice(middle)) + ')';
}

export function tableMetadata(rows) {
  if (!rows.length) throw new Error('The table is unavailable.');
  const [, , , , , , kind, withoutRowid, version] = rows[0];
  const columns = rows.map(([name, type, required, defaultValue, primary, hidden, , , , indexed]) =>
    ({ name, type, required: Number(required.value), defaultValue, primary: Number(primary.value), hidden: Number(hidden.value), indexed: Number(indexed.value) }));
  const primary = columns.filter(column => column.primary).sort((a, b) => a.primary - b.primary);
  const writable = kind === 'table';
  const rowid = writable && withoutRowid.value === '0' ? ['rowid', '_rowid_', 'oid']
    .find(candidate => !columns.some(column => column.name.toLowerCase() === candidate)) : undefined;
  return { columns: columns.filter(column => column.hidden !== 1), primary, writable, rowid, version };
}

export function tablePageSQL(table, schema, order) {
  const terms = order ? [columnRef(order.column) + ' ' + order.direction] : [];
  terms.push(...schema.primary.filter(column => column.name !== order?.column).map(column => columnRef(column.name)));
  if (schema.rowid) terms.push(columnRef(schema.rowid));
  const fields = schema.columns.map(({ name }) => '+' + columnRef(name));
  if (schema.rowid) fields.push(columnRef(schema.rowid));
  fields.push('(SELECT schema_version FROM pragma_schema_version)');
  return 'SELECT ' + fields.join(', ') + ' FROM ' + source(table) + ' AS d' +
    (terms.length ? ' ORDER BY ' + terms.join(', ') : '') + ' LIMIT ? OFFSET ?';
}

function storageClass(value) {
  if (value === null) return 'null';
  if (Array.isArray(value)) return 'blob';
  if (typeof value === 'string') return 'text';
  return value.type === 'text_bytes' ? 'text' : value.type;
}

function matchesColumn(name, value, indexed = false) {
  const ref = columnRef(name);
  const type = storageClass(value);
  if (type === 'null') return { where: ref + ' IS NULL', params: [] };
  if (type === 'text') {
    return { where: indexed ? ref + ' IS ?' : `typeof(${ref}) = 'text' AND +${ref} COLLATE BINARY IS ?`, params: [value] };
  }
  let where = indexed ? ref + ' IS ?' : `typeof(${ref}) = '${type}' AND +${ref} IS ?`;
  if (!indexed && type === 'real' && (value.value === '0' || value.value === '-0')) {
    // SQLite numeric equality equates signed zero. atan2 preserves its sign.
    where += ` AND atan2(${ref}, -1) ${value.value === '-0' ? '<' : '>'} 0`;
  }
  return { where, params: [value] };
}

export function rowIdentity(schema, values) {
  if (!schema.writable) return null;
  if (schema.rowid) return matchesColumn(schema.rowid, values[schema.columns.length], true);
  const keys = schema.primary.map(column => [column.name, values[schema.columns.indexOf(column)]]);
  // A nullable primary key on a rowid table is not necessarily unique.
  if (!keys.length || keys.some(([, value]) => value === null)) return null;
  const matches = keys.map(([name, value]) => matchesColumn(name, value, true));
  return { where: matches.map(match => match.where).join(' AND '), params: matches.flatMap(match => match.params) };
}

function hexBytes(value) {
  return (value.match(/../g) || []).map(pair => parseInt(pair, 16));
}

function initialType(column) {
  const type = sqlType(column);
  if (type.includes('INT')) return 'integer';
  if (/CHAR|CLOB|TEXT/.test(type)) return 'text';
  if (type.includes('BLOB')) return 'blob';
  if (/REAL|FLOA|DOUB/.test(type)) return 'real';
  return 'text';
}

export function rowDraft(schema, row) {

  return schema.columns.map((column, i) => {
    const value = row?.[i];
    const mode = row && value === null ? 'null' : 'value';
    const type = value == null ? initialType(column) : storageClass(value);
    return {
      mode,
      type,
      opaque: value?.type === 'text_bytes',
      selectable: value == null,
      value: type === 'blob' ? (value ?? []).map(byte => byte.toString(16).padStart(2, '0')).join('') :
        value?.value ?? String(value ?? ''),
    };
  });
}

function draftValue(column, mode, type, value) {
  if (mode === 'null') return null;
  if (type === 'blob') {
    if (!/^(?:[0-9a-f]{2})*$/i.test(value)) throw new Error('Enter hexadecimal byte pairs for ' + column.name + '.');
    return hexBytes(value);
  }
  if (type === 'integer') {
    const integer = value.trim();
    if (!/^[+-]?\d+$/.test(integer) || BigInt(integer) < -(1n << 63n) || BigInt(integer) >= (1n << 63n)) {
      throw new Error('Enter a signed 64-bit integer for ' + column.name + '.');
    }
    return { type, value: integer };
  }
  if (type === 'real') {
    const real = value.trim();
    if (!/^(?:[+-]?(?:\d+(?:\.\d*)?|\.\d+)(?:e[+-]?\d+)?|[+-]Inf)$/i.test(real)) {
      throw new Error('Enter a SQLite real number for ' + column.name + '.');
    }
    return { type, value: real };
  }
  return value;
}

export function rowStatement(table, schema, draft, row, identity) {
  const params = [];
  const fields = [];
  const original = row ? rowDraft(schema, row) : null;
  if (draft) schema.columns.forEach((column, i) => {
    if (column.hidden) return;
    const { mode, value, type } = draft[i];
    if (mode === 'default' || (original && mode === original[i].mode &&
        (mode === 'null' || (value === original[i].value && type === original[i].type)))) return;
    fields.push(quoteIdentifier(column.name));
    params.push(draftValue(column, mode, type, value));
  });
  const target = source(table);
  if (!row) {
    const sql = fields.length ? 'INSERT INTO ' + target + ' (' + fields.join(', ') + ') VALUES (' + fields.map(() => '?').join(', ') + ')' :
      'INSERT INTO ' + target + ' DEFAULT VALUES';
    return { sql, params };
  }
  if (!identity) throw new Error('This row has no unique key.');
  if (draft && !fields.length) throw new Error('Change at least one value.');
  const statement = draft ? 'UPDATE ' + target + ' AS d SET ' + fields.map(field => field + ' = ?').join(', ') :
    'DELETE FROM ' + target + ' AS d';
  const snapshot = schema.columns.map(({ name }, i) => matchesColumn(name, row[i]));
  const predicates = [identity.where, versionCheck, ...snapshot.map(match => match.where)];
  return {
    sql: statement + ' WHERE ' + allPredicates(predicates),
    params: [...params, ...identity.params, schema.version, ...snapshot.flatMap(match => match.params)],
  };
}
