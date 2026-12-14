import { useEffect, useRef } from 'react';
import { autocompletion, ifNotIn } from '@codemirror/autocomplete';
import { defaultKeymap, history, historyKeymap } from '@codemirror/commands';
import { SQLite, sql } from '@codemirror/lang-sql';
import { HighlightStyle, syntaxHighlighting } from '@codemirror/language';
import { Compartment, EditorState } from '@codemirror/state';
import { EditorView, keymap, placeholder } from '@codemirror/view';
import { classHighlighter, highlightTree, tags } from '@lezer/highlight';
import { isSQLCommand, quoteIdentifier, sqlCommands } from './d1-sql';

const highlight = HighlightStyle.define([
  { tag: tags.keyword, color: '#6635a9', fontWeight: '650' },
  { tag: tags.string, color: '#9d3b20' },
  { tag: [tags.number, tags.bool], color: '#14578f' },
  { tag: tags.comment, color: '#51666f', fontStyle: 'italic' },
  { tag: tags.operator, color: '#625271' },
  { tag: tags.typeName, color: '#096858' },
]);

export function renderSQLPreview(text) {
  const parts = [];
  let end = 0;
  highlightTree(SQLite.language.parser.parse(text), classHighlighter, (from, to, classes) => {
    if (end < from) parts.push(text.slice(end, from));
    parts.push(<span key={from} className={classes}>{text.slice(from, to)}</span>);
    end = to;
  });
  if (end < text.length) parts.push(text.slice(end));
  return parts;
}

function editorLanguage(tables, functions, slashCommands) {
  const schema = Object.fromEntries(tables);
  const columns = [...new Set(tables.flatMap(([, names]) => names))];
  const options = [
    ...columns.map(name => ({ label: name, type: 'property', apply: /^[a-z_][\w$]*$/i.test(name) ? name : quoteIdentifier(name), detail: 'column' })),
    ...functions.map(([name, builtin]) => ({ label: name, type: 'function',
      detail: builtin ? 'SQLite function' : 'Registered function',
      apply(view, _completion, from, to) {
        view.dispatch({ changes: { from, to, insert: name + '()' }, selection: { anchor: from + name.length + 1 } });
      },
    })),
  ];
  const complete = ifNotIn(['String', 'LineComment', 'BlockComment'], context => {
    const slash = context.matchBefore(/^\s*\/[a-z?]*$/i);
    if (slashCommands && slash && slash.from === 0) {
      if (!context.explicit && sqlCommands.some(([label]) => label === slash.text.trim().toLowerCase())) return null;
      return { from: slash.from + slash.text.indexOf('/'), options: sqlCommands.map(([label, arg, detail]) => ({
        label, type: 'keyword', detail, apply: label + (arg ? ' ' : ''),
      })) };
    }
    const describe = context.matchBefore(/^\s*\/describe\s+(.*)$/i);
    if (slashCommands && describe && describe.from === 0) {
      const argument = describe.text.replace(/^\s*\/describe\s+/i, '');
      if (!context.explicit && tables.some(([name]) => name === argument)) return null;
      return { from: context.pos - argument.length, options: tables.map(([label]) => ({ label, type: 'class' })) };
    }
    const before = context.matchBefore(/[\p{L}\p{N}_$]+/u);
    const from = before?.from ?? context.pos;
    if ((!before && !context.explicit) || context.state.sliceDoc(Math.max(0, from - 1), from) === '.') return null;
    return { from, options, validFor: /^[\p{L}\p{N}_$]*$/u };
  });
  return [sql({ dialect: SQLite, schema: { main: schema }, defaultSchema: 'main', upperCaseKeywords: true }),
    SQLite.language.data.of({ autocomplete: complete })];
}

export default function D1Editor({ tables, functions, value, onChange, onRun, slashCommands }) {
  const container = useRef(null);
  const view = useRef(null);
  const language = useRef(new Compartment());
  const callbacks = useRef({ onChange, onRun });
  const initial = useRef(value);
  useEffect(() => { callbacks.current = { onChange, onRun }; }, [onChange, onRun]);
  useEffect(() => {
    const nonce = document.querySelector('meta[name="editor-style-nonce"]')?.content;
    const editor = new EditorView({
      parent: container.current,
      state: EditorState.create({ doc: initial.current, extensions: [
        language.current.of([]),
        ...(nonce ? [EditorView.cspNonce.of(nonce)] : []),
        EditorView.contentAttributes.of({ 'aria-label': 'SQL', 'aria-multiline': 'true', role: 'textbox', spellcheck: 'false' }),
        EditorView.updateListener.of(update => { if (update.docChanged) callbacks.current.onChange(update.state.doc.toString()); }),
        EditorView.lineWrapping, placeholder(slashCommands ? 'Enter SQL or /?' : 'Enter SQL'), history(), keymap.of([
          { key: 'Mod-Enter', run(editor) {
            const { from, to } = editor.state.selection.main;
            if (from !== to) callbacks.current.onRun(editor.state.sliceDoc(from, to), true);
            return true;
          } },
          { key: 'Enter', run(editor) {
            const command = editor.state.doc.toString();
            if (!slashCommands || !isSQLCommand(command)) return false;
            callbacks.current.onRun(command, false);
            return true;
          } },
          ...defaultKeymap, ...historyKeymap,
        ]),
        autocompletion(), syntaxHighlighting(highlight),
      ] }),
    });
    view.current = editor;
    return () => { editor.destroy(); view.current = null; };
  }, [slashCommands]);
  useEffect(() => {
    const editor = view.current;
    if (editor && editor.state.doc.toString() !== value) {
      editor.dispatch({ changes: { from: 0, to: editor.state.doc.length, insert: value } });
    }
  }, [value]);
  useEffect(() => {
    view.current?.dispatch({ effects: language.current.reconfigure(editorLanguage(tables, functions, slashCommands)) });
  }, [tables, functions, slashCommands]);
  return <div className="d1-code-editor" ref={container} />;
}
