import { useEffect, useMemo, useRef, useState } from 'react';
import { createRoot } from 'react-dom/client';
import { ArrowLeft, Box, ChevronDown, ChevronRight, Database, GitFork, Globe2, Hexagon, KeyRound, Layers3, ListOrdered, Menu, Network, PanelLeftClose, PanelLeftOpen, Plus, Search, Server, Settings, Workflow } from 'lucide-react';
import { dashboard, client, control, segment, url, useAction, useLoad, usePagedCursor, useScopedAPI } from './api';
import { KVPanel, R2Panel } from './storage';
import { forgetIssuer, importIssuer, issuerTokenSource, readIssuer, rememberIssuer } from './issuer';
import { D1Panel } from './d1';
import { DurableObjectStorage } from './do-storage';
import { HyperdrivePanel, QueuePanel, VectorPanel, VectorDataPanel, WorkflowPanel } from './management';
import { NetworkPanel, WorkerOverview, WorkerPanel, WorkerUpload } from './workers';
import { confirmAction, DataTable, Details, Drawer, Feedback, Field, Pager, Refresh, Result, SelectField, submit, Tabs } from './ui';
import './styles.css';

const groups = [
  ['Compute', [['workers', 'Workers', Network], ['do', 'Durable Objects', Box]]],
  ['Storage', [['d1', 'D1 Databases', Database], ['kv', 'KV', Layers3], ['r2', 'R2 Buckets', Box]]],
  ['Messaging', [['queue', 'Queues', ListOrdered], ['workflow', 'Workflows', Workflow]]],
  ['Services', [['vectorize', 'Vectorize', GitFork], ['hyperdrive', 'Hyperdrive', Server]]],
  ['Network', [['domains', 'Domains', Globe2], ['routes', 'Routes', Network]]],
];

const registry = {
  d1: { name: 'database', tabs: ['Overview', 'Data', 'SQL', 'Time Travel', 'Migrations', 'Import and export'], primary: 'Data', component: D1Panel },
  kv: { name: 'namespace', tabs: ['Overview', 'Keys', 'Bulk operations'], primary: 'Keys', component: KVPanel },
  r2: { name: 'bucket', tabs: ['Overview', 'Objects'], primary: 'Objects', component: R2Panel },
  queue: { name: 'queue', tabs: ['Overview', 'Consumers', 'Dead letters', 'Operations'], primary: 'Overview', component: QueuePanel },
  workflow: { name: 'workflow', tabs: ['Overview', 'Instances'], primary: 'Instances', component: WorkflowPanel },
  vectorize: { name: 'index', tabs: ['Overview', 'Vectors', 'Indexes'], primary: 'Overview', component: VectorPanel },
  hyperdrive: { name: 'connection', tabs: ['Overview', 'Origin'], primary: 'Overview', component: HyperdrivePanel },
};

const navigation = Object.fromEntries(groups.flatMap(([, items]) => items.map(([key, label, icon]) => [key, { label, icon }])));
navigation.settings = { label: 'Namespace settings', icon: Settings };

function readLocation() {
  const parts = location.pathname.split('/').slice(3);
  try {
    const [namespace = '', kind = '', id = '', tab = ''] = parts.map(decodeURIComponent);
    return { namespace, kind: navigation[kind] ? kind : 'workers', id, tab };
  } catch {
    return { namespace: '', kind: 'workers', id: '' };
  }
}

const tabSlug = name => name.toLowerCase().replaceAll(/[^a-z0-9]+/g, '-');

function pathFor(namespace, kind, id, tab) {
  return '/admin/namespaces/' + [namespace, kind, id, tab].filter(Boolean).map(segment).join('/');
}

function useNavigation() {
  const [route, setRoute] = useState(readLocation);
  useEffect(() => {
    function update() { setRoute(readLocation()); }
    window.addEventListener('popstate', update);
    return () => window.removeEventListener('popstate', update);
  }, []);
  function navigate(namespace, kind, id, tab) {
    const path = namespace ? pathFor(namespace, kind, id, tab) : '/admin/';
    if (path !== location.pathname) history.pushState(null, '', path);
    setRoute(readLocation());
  }
  return [route, navigate];
}

function Brand() {
  return <div className="brand"><Hexagon size={28} strokeWidth={2.6} /><span>CellHive</span></div>;
}

function Login({ onConnect, onForget, remembered, restoring, message }) {
  const action = useAction();
  const [signInMethod, setMethod] = useState(null);
  const method = signInMethod || (remembered ? 'issuer' : 'jwt');
  return <div className="login">
    <header className="topbar"><Brand /></header>
    <main className="login-body">
      <div className="login-panel panel stack">
        <h1>Connect to CellHive</h1>
        <Feedback state={action.feedback || (message ? { error: true, message } : null)} />
        {restoring ? <p role="status">Checking for a saved sign-in…</p> : <form className="stack" onSubmit={submit(action, async fields => {
          const issuer = method === 'issuer' ? await importIssuer(fields.get('pattern').trim(), fields.get('key').trim()) : null;
          const token = issuer ? issuerTokenSource(issuer) : fields.get('token').trim();
          await client(token)(control('apps'));
          const remember = issuer !== null && fields.has('remember');
          if (remember) {
            try { await rememberIssuer(issuer); }
            catch { throw new Error('Could not save this issuer key. Uncheck Remember issuer key to connect without saving.'); }
          } else if (remembered) {
            await onForget();
          }
          onConnect(token, remember);
        })}>
          <SelectField label="Sign-in method" value={method} disabled={action.pending} onChange={event => setMethod(event.target.value)}>
            <option value="jwt">Namespace JWT</option>
            <option value="issuer">Issuer key</option>
          </SelectField>
          {method === 'issuer' ? <>
            <Field label="Issuer namespace pattern" name="pattern" placeholder="platform or team-*" required autoComplete="off" spellCheck={false} />
            <Field type="password" label="Issuer key" name="key" required autoComplete="off" spellCheck={false} />
            <label><input type="checkbox" name="remember" /> Remember issuer key in this browser</label>
          </> : <Field type="password" label="Namespace JWT" name="token" required autoComplete="off" />}
          <div className="actions">
            <button type="submit" className="primary fit" disabled={action.pending}><KeyRound size={16} /> {action.pending ? 'Connecting…' : 'Connect'}</button>
            {remembered && <button type="button" disabled={action.pending} onClick={() => action.run(onForget)}>Forget saved key</button>}
          </div>
        </form>}
      </div>
    </main>
  </div>;
}

function NavigationLink({ namespace, kind, id, tab, navigate, children, ...props }) {
  return <a href={pathFor(namespace, kind, id, tab)} {...props} onClick={event => {
    if (event.button === 0 && !event.metaKey && !event.ctrlKey && !event.shiftKey && !event.altKey) {
      event.preventDefault(); navigate(namespace, kind, id, tab);
    }
  }}>{children}</a>;
}

function NamespaceSettings({ api, namespace, refresh, navigate }) {
  const action = useAction();
  const [creating, setCreating] = useState(false);
  return <section className="panel stack">
    <Feedback state={action.feedback} />
    <button className="primary fit" onClick={() => setCreating(true)}><Plus size={16} /> Create namespace</button>
    {creating && <Drawer title="Create namespace" busy={action.pending} onClose={() => setCreating(false)}>
    <form className="stack" onSubmit={submit(action, async fields => {
      const name = fields.get('namespace').trim();
      await api(control('app', name), { method: 'POST', json: { namespace: name } });
      setCreating(false); navigate(name, 'workers'); refresh();
    }, 'Namespace created.')}>
      <Feedback state={action.feedback?.error ? action.feedback : null} />
      <Field label="Namespace name" name="namespace" required />
      <button disabled={action.pending} className="primary fit">Create namespace</button>
    </form></Drawer>}
    {namespace && <div className="danger-zone stack">
      <h3>Delete {namespace}</h3>
      <p>Deleting a namespace retires its Workers and resources.</p>
      <button disabled={action.pending} className="danger fit" onClick={() => {
        if (window.prompt('Type “' + namespace + '” to delete the namespace and its resources.') !== namespace) return;
        action.run(async () => { await api(control('app', namespace), { method: 'DELETE' }); navigate(''); refresh(); }, 'Namespace deleted.');
      }}>Delete namespace</button>
    </div>}
  </section>;
}

function ResourceCreate({ api, namespace, kind, onDone, onClose }) {
  const action = useAction();
  const descriptor = registry[kind];
  return <Drawer title={'Create ' + descriptor.name} busy={action.pending} onClose={onClose}><form className="stack" onSubmit={submit(action, async fields => {
    const body = { namespace, name: fields.get('name').trim() };
    if (kind === 'vectorize') body.config = { dimensions: Number(fields.get('dimensions')), metric: fields.get('metric') };
    if (kind === 'hyperdrive') body.connection_string = fields.get('connection');
    const resource = await api('/v1/' + kind + '/resources', { method: 'POST', json: body });
    onDone(resource.id || resource.name);
  })}>
    <Feedback state={action.feedback} />
    <Field label="Name" name="name" required />
    {kind === 'vectorize' && <div className="form-row">
      <Field label="Dimensions" name="dimensions" type="number" min="1" required />
      <SelectField label="Metric" name="metric"><option>cosine</option><option>euclidean</option></SelectField>
    </div>}
    {kind === 'hyperdrive' && <Field label="Origin connection URL" type="text" autoComplete="off" autoCapitalize="none" spellCheck={false} name="connection" required />}
    <button className="primary fit" disabled={action.pending}>Create {descriptor.name}</button>
  </form></Drawer>;
}

function Overview({ api, namespace, kind, resource }) {
  const selector = kind === 'hyperdrive' ? { name: resource.name } : { resource_id: resource.id };
  const stats = useLoad(api, url('/v1/' + kind + '/stats', { namespace, ...selector }));
  return <div className="stack">
    <div className="between"><h3>Resource statistics</h3><Refresh onClick={stats.refresh} disabled={stats.loading} /></div>
    <Result load={stats}>{payload => <Details sizes value={payload?.stats || payload} />}</Result>
  </div>;
}

function ResourceDetail({ api, namespace, kind, resource, tabPath, onDelete, refresh, navigate }) {
  const descriptor = registry[kind];
  const worker = kind === 'workers';
  const options = worker ? ['Overview', 'Versions', 'Bindings', 'Cron', 'Secrets', 'Logs', 'Settings'] : [...descriptor.tabs, 'Settings'];
  const tab = options.find(name => tabSlug(name) === tabPath) || (worker ? 'Overview' : descriptor.primary);
  const setTab = name => navigate(namespace, kind, resource.id || resource.name, tabSlug(name));
  const openResource = id => navigate(namespace, kind, id, 'data');
  const action = useAction();
  const Component = worker ? WorkerPanel : tab === 'Vectors' ? VectorDataPanel : descriptor.component;
  return <section className="panel detail">
    <div className="detail-heading">
      <NavigationLink className="mobile-back link" namespace={namespace} kind={kind} navigate={navigate}><ArrowLeft size={15} /> Back to list</NavigationLink>
      <h2>{resource.name}</h2>
      {resource.id && <code className="muted resource-id">{resource.id}</code>}
    </div>
    <Tabs options={options} active={tab} onChange={setTab} />
    <div className="detail-content">
      {tab === 'Settings' ? <div className="stack danger-zone">
        <h3>Delete {worker ? 'Worker' : descriptor.name}</h3>
        <Feedback state={action.feedback} />
        <p>{worker ? 'Deletes the Worker and its associated runtime resources.' : 'Revokes this resource registration. CellHive applies its resource lifecycle rules.'}</p>
        <button className="danger fit" disabled={action.pending} onClick={() => confirmAction(action, 'Delete “' + resource.name + '” in “' + namespace + '”?', async () => {
          if (worker) await api(control('worker', namespace, { worker: resource.name }), { method: 'DELETE' });
          else await api(url('/v1/' + kind + '/resources', { namespace, ...(kind === 'hyperdrive' ? { name: resource.name } : { resource_id: resource.id }) }), { method: 'DELETE' });
          onDelete();
        })}>Delete {worker ? 'Worker' : descriptor.name}</button>
      </div> : tab === 'Overview' ? (worker ? <WorkerOverview {...{ api, namespace, resource, refresh }} /> :
        <Overview api={api} namespace={namespace} kind={kind} resource={resource} />) :
        <Component key={tab} api={api} namespace={namespace} kind={kind} resource={resource} tab={tab} refresh={refresh} onTabChange={setTab} openResource={openResource} />}
    </div>
  </section>;
}

function ResourcePage({ api, namespace, kind, id, tab, navigate }) {
  const descriptor = registry[kind];
  const worker = kind === 'workers';
  const cursor = usePagedCursor();
  const [search, setSearch] = useState('');
  const [creating, setCreating] = useState(false);
  const path = args => dashboard(worker ? 'workers' : 'resources/' + kind, { namespace, ...args });
  const load = useLoad(api, path({ after: cursor.cursor, search: search.trim() }));
  const detail = useLoad(api, id ? path({ detail: id }) : null);
  const entries = payload => (worker ? payload?.workers : payload?.resources) || [];
  const Icon = navigation[kind].icon;
  function refresh() { load.refresh(); detail.refresh(); }
  function created(newID) { setCreating(false); navigate(namespace, kind, newID); refresh(); }
  return <div className={'workspace' + (id ? ' has-detail' : '')}>
    <div className="page-title"><h1>{navigation[kind].label}</h1>
      <button className="primary new-resource" onClick={() => setCreating(true)}><Plus size={16} />
        {worker ? 'New Worker' : 'Create ' + descriptor.name}
      </button>
    </div>
    {creating && (worker ? <WorkerUpload api={api} namespace={namespace} onDone={created} onClose={() => setCreating(false)} /> :
      <ResourceCreate api={api} namespace={namespace} kind={kind} onDone={created} onClose={() => setCreating(false)} />)}
    <div className="resource-grid">
      <div className="catalog">
        <label className="search"><Search size={17} /><input type="search" aria-label="Search resources" placeholder="Search resources…" value={search}
          onChange={event => { setSearch(event.target.value); cursor.reset(); }} /></label>
        <Result load={load}>{payload => <>
          <nav className="resource-list" aria-label={navigation[kind].label}>
            {entries(payload).map(item => {
              const target = item.id || item.name;
              return <NavigationLink key={target} namespace={namespace} kind={kind} id={target} navigate={navigate}
                aria-current={id === target ? 'page' : undefined}>
                <Icon size={17} /><span>{item.name}</span>
              </NavigationLink>;
            })}
            {!entries(payload).length && <p className="empty">{search ? 'No matching resources.' : 'No resources on this page.'}</p>}
          </nav>
          {(cursor.previous || payload?.next) && <Pager label={'Page ' + cursor.page} previous={cursor.previous} next={cursor.next(payload?.next)} />}
        </>}</Result>
      </div>
      {id ? <Result load={detail.loading && detail.staleValue ? { ...detail, loading: false, value: detail.staleValue } : detail}>{payload => {
        const match = entries(payload)[0];
        return match ? <ResourceDetail key={id} api={api} namespace={namespace} kind={kind}
          resource={{ ...match, id: match.id || (worker ? '' : match.name) }} tabPath={tab}
          refresh={refresh} navigate={navigate} onDelete={() => { navigate(namespace, kind); refresh(); }} /> :
          <section className="panel detail-empty"><Icon size={24} /><p>This resource is no longer present.</p>
            <NavigationLink namespace={namespace} kind={kind} navigate={navigate}>Back to list</NavigationLink></section>;
      }}</Result> : <section className="panel detail-empty"><Icon size={24} /><p>Select a resource to view and manage it.</p></section>}
    </div>
  </div>;
}

const doObjectLink = item => JSON.stringify({
  worker: item.worker, id: item.id || item.name,
  ...(item.source === 'index' ? { storage_class: item.storage_class || item.class } :
    { class: item.class, storage_class: item.storage_class }),
  storage_id: item.storage_id,
});

function DurableObjects({ api, namespace, id, navigate }) {
  const [worker, setWorker] = useState('');
  const [search, setSearch] = useState('');
  const [page, setPage] = useState(0);
  const [lookingUp, setLookingUp] = useState(false);
  const [objectClass, setObjectClass] = useState('');
  let object;
  try { object = id && JSON.parse(id); } catch {}
  const close = () => navigate(namespace, 'do');
  const pageSize = 50;
  const classes = useLoad(api, dashboard('do/classes', { namespace }));
  const objects = useLoad(api, dashboard('do/objects', { namespace }));
  const workers = [...new Set([...(classes.value?.classes || []), ...(objects.value?.objects || [])].map(item => item.worker))].sort();
  const includes = (...values) => values.some(value => value?.toLowerCase().includes(search.trim().toLowerCase()));
  const workerLink = name => <NavigationLink namespace={namespace} kind="workers" id={name} navigate={navigate}>{name}</NavigationLink>;
  return <div className="stack">
    <div className="between">
      <div className="toolbar">
        <SelectField label="Worker" value={worker} onChange={event => { setWorker(event.target.value); setPage(0); }}>
          <option value="">All workers</option>
          {workers.map(name => <option key={name}>{name}</option>)}
          {worker && !workers.includes(worker) && <option>{worker}</option>}
        </SelectField>
        <Field label="Search" type="search" value={search} onChange={event => { setSearch(event.target.value); setPage(0); }} placeholder="Class or object ID" />
      </div>
      <div className="actions">
        <button type="button" onClick={() => setLookingUp(true)}>Open by identity</button>
        <Refresh onClick={() => { classes.refresh(); objects.refresh(); setPage(0); }} />
      </div>
    </div>
    <section className="panel stack">
      <h3>Registered classes</h3>
      <Result load={classes}>{payload => {
        const entries = (payload?.classes || []).filter(item => (!worker || item.worker === worker) && includes(item.class, item.storage_class));
        return <DataTable headings={['Class', 'Worker', 'Storage class']}
          rows={entries.map(item => [<code>{item.class}</code>, workerLink(item.worker), item.storage_class])}
          empty="No registered Durable Object classes match." />;
      }}</Result>
    </section>
    <section className="panel stack">
      <h3>Discovered instances</h3>
      <Result load={objects}>{payload => {
        const entries = (payload?.objects || []).filter(item => (!worker || item.worker === worker) &&
          includes(item.class, item.storage_class, item.id || item.name)).sort((a, b) =>
          a.worker.localeCompare(b.worker) ||
          (a.storage_class || a.class).localeCompare(b.storage_class || b.class) ||
          (a.id || a.name).localeCompare(b.id || b.name) || a.shard - b.shard);
        const lastPage = Math.max(0, Math.ceil(entries.length / pageSize) - 1);
        const current = Math.min(lastPage, page);
        return <>
          {payload?.index_status === 'unavailable' && <p className="notice error">The persistent index could not be read. The list may be incomplete.</p>}
          {payload?.index_status === 'partial' && <p className="notice error">Some persistent index records could not be read. Available records are shown.</p>}
          {!payload?.index_enabled && <p className="muted">The persistent index is disabled. This list shows instances reported by running DO runtimes.</p>}
          {payload?.runtimes_responded < payload?.runtimes_configured && <p className="muted">
            {payload.runtimes_responded} of {payload.runtimes_configured} DO runtimes responded.
          </p>}
          <DataTable headings={['Object ID', 'Class', 'Worker', 'Shard', 'Source']} rows={entries.slice(current * pageSize, (current + 1) * pageSize).map(item =>
            [<NavigationLink className="link mono" namespace={namespace} kind="do" id={doObjectLink(item)} navigate={navigate}>
              {item.id || item.name}</NavigationLink>,
              item.class, workerLink(item.worker), item.shard, item.source === 'index' ? 'Persistent index' : 'Runtime'],
          )} empty={['unavailable', 'partial'].includes(payload?.index_status) ||
            payload?.runtimes_responded < payload?.runtimes_configured ? 'No matching records were available from the responding sources.' :
            'No discovered Durable Object instances match.'} />
          {lastPage > 0 && <Pager label={entries.length.toLocaleString() + ' instances'}
            previous={current > 0 ? () => setPage(current - 1) : null} next={current < lastPage ? () => setPage(current + 1) : null} />}
        </>;
      }}</Result>
    </section>
    {lookingUp && <Drawer title="Open Durable Object by identity" onClose={() => setLookingUp(false)}>
      <form className="stack" onSubmit={event => {
        event.preventDefault();
        const fields = new FormData(event.currentTarget);
        const entry = classes.value?.classes?.[Number(objectClass)];
        if (!entry || objectClass === '') return;
        setLookingUp(false);
        navigate(namespace, 'do', doObjectLink({ ...entry, id: fields.get('id') }));
      }}>
        <SelectField label="Worker and class" value={objectClass} onChange={event => setObjectClass(event.target.value)} required>
          <option value="">Select an authorized class</option>
          {(classes.value?.classes || []).map((item, i) => <option key={i} value={i}>{item.worker} / {item.class}</option>)}
        </SelectField>
        <Field label="Object ID" name="id" required maxLength={2048} />
        <button className="primary">Open</button>
      </form>
    </Drawer>}
    {object?.worker && object?.id && (object.class || object.storage_class) && <Drawer title="Durable Object instance"
      className="do-storage-drawer" onClose={close}>
      <DurableObjectStorage key={id} {...{ api, namespace, object }} />
    </Drawer>}
    {id && !object && <p className="notice error">Invalid Durable Object identity. <button onClick={close}>Back to list</button></p>}
  </div>;
}

function Console({ api, onDisconnect, disconnecting }) {
  const [route, navigate] = useNavigation();
  const [menu, setMenu] = useState(false);
  const [rail, setRail] = useState(false);
  const [collapsedGroups, setCollapsedGroups] = useState({});
  const [namespaceSearch, setNamespaceSearch] = useState('');
  const apps = useLoad(api, control('apps'));
  const namespaces = (apps.value?.apps || []).map(item => item.namespace);
  const namespace = route.namespace || namespaces[0] || '';
  const selected = namespaces.includes(namespace);
  const { kind, id, tab } = route;
  const namespaceAPI = useScopedAPI(api, namespace);
  function go(...args) { setMenu(false); navigate(...args); }
  return <div className={rail ? "shell compact-rail" : "shell"}>
    <header className="topbar">
      <button className="menu" aria-label="Toggle navigation" aria-expanded={menu} onClick={() => setMenu(value => !value)}><Menu size={20} /></button>
      <Brand />
      <button className="rail-toggle" aria-label={rail ? 'Expand sidebar' : 'Collapse sidebar'}
        aria-expanded={!rail} aria-controls="dashboard-sidebar" title={rail ? 'Expand sidebar' : 'Collapse sidebar'}
        onClick={() => setRail(value => !value)}>{rail ? <PanelLeftOpen size={17} /> : <PanelLeftClose size={17} />}</button>
      <label className="namespace">
        {namespaces.length > 1 && <input aria-label="Search namespaces" type="search" placeholder="Find namespace" value={namespaceSearch}
          onChange={event => setNamespaceSearch(event.target.value)} />}
        <span className="sr-only">Namespace</span>
        <select aria-label="Namespace" value={selected ? namespace : ''} onChange={event => go(event.target.value, kind)}>
          <option value="" disabled>{apps.loading ? 'Loading…' : 'Select namespace'}</option>
          {namespaces.filter(item => item === namespace || item.toLowerCase().includes(namespaceSearch.trim().toLowerCase())).map(item => <option key={item}>{item}</option>)}
        </select><ChevronDown size={16} aria-hidden="true" />
      </label>
      <button className="logout" disabled={disconnecting} onClick={onDisconnect}><KeyRound size={16} /> Disconnect</button>
    </header>
    <aside id="dashboard-sidebar" className={'sidebar' + (menu ? ' open' : '')}>
      <nav aria-label="Dashboard navigation">
        {groups.map(([group, items]) => {
          const closed = Boolean(collapsedGroups[group]);
          const id = 'navigation-' + group.toLowerCase();
          return <section key={group}>
            <h2 className="nav-group-title"><button type="button" aria-expanded={!closed} aria-controls={id}
              onClick={() => setCollapsedGroups(previous => ({ ...previous, [group]: !closed }))}>
              {group}{closed ? <ChevronRight size={14} /> : <ChevronDown size={14} />}
            </button></h2>
            <div id={id} className={closed ? 'nav-links group-closed' : 'nav-links'}>
              {items.map(([key, label, Icon]) => <NavigationLink key={key} namespace={namespace} kind={key} navigate={go}
                aria-label={label} title={label} aria-current={kind === key && selected ? 'page' : undefined}>
                <Icon size={17} /><span>{label}</span>
              </NavigationLink>)}
            </div>
          </section>;
        })}
        <button className="nav-settings" aria-label="Namespace settings" title="Namespace settings" aria-current={kind === 'settings' ? 'page' : undefined} onClick={() => {
          if (namespace) go(namespace, 'settings');
        }} disabled={!namespace}><Settings size={17} /><span>Namespace settings</span></button>
      </nav>
    </aside>
    <main className="main" id="main">
      <Result load={apps}>{() => {
        if (!namespace) return <div className="workspace"><h1>Namespaces</h1><p>No namespaces are registered for this credential.</p>
          <NamespaceSettings api={api} namespace="" refresh={apps.refresh} navigate={go} /></div>;
        if (!selected) return <div className="workspace"><h1>Namespace unavailable</h1><p>Select an authorized namespace to continue.</p>
          {namespaces[0] && <button className="fit" onClick={() => go(namespaces[0], kind)}>Open {namespaces[0]}</button>}
          <NamespaceSettings api={api} namespace="" refresh={apps.refresh} navigate={go} /></div>;
        if (registry[kind] || kind === 'workers') return <ResourcePage key={namespace + ':' + kind} api={namespaceAPI} {...{ namespace, kind, id, tab }} navigate={go} />;
        return <div className="workspace"><h1>{navigation[kind].label}</h1>
          {kind === 'settings' ? <NamespaceSettings key={namespace} api={namespaceAPI} namespace={namespace} refresh={apps.refresh} navigate={go} /> :
            kind === 'do' ? <DurableObjects key={namespace} api={namespaceAPI} {...{ namespace, id }} navigate={go} /> : <NetworkPanel key={namespace + ':' + kind} api={namespaceAPI} {...{ namespace, kind }} />}
        </div>;
      }}</Result>
    </main>
  </div>;
}

function App() {
  const [token, setToken] = useState('');
  const [remembered, setRemembered] = useState(false);
  const [restoring, setRestoring] = useState(true);
  const [disconnecting, setDisconnecting] = useState(false);
  const [message, setMessage] = useState('');
  const currentToken = useRef(token);
  currentToken.current = token;

  useEffect(() => {
    const abort = new AbortController();
    async function restore() {
      const issuer = await readIssuer().catch(() => null);
      if (!issuer || abort.signal.aborted) return;
      setRemembered(true);
      const source = issuerTokenSource(issuer);
      await client(source)(control('apps'), { signal: abort.signal });
      if (!abort.signal.aborted) setToken(() => source);
    }
    restore().catch(error => {
      if (!abort.signal.aborted) setMessage('Could not connect with the saved issuer key. ' + error.message);
    }).finally(() => {
      if (!abort.signal.aborted) setRestoring(false);
    });
    return () => abort.abort();
  }, []);

  const sessionAPI = useMemo(() => client(token, () => {
    if (currentToken.current !== token) return;
    setMessage('Your session is no longer authorized. Sign in again.');
    setToken('');
  }), [token]);
  const api = useScopedAPI(sessionAPI, token);

  async function clearSavedIssuer() {
    await forgetIssuer();
    setRemembered(false);
    setMessage('');
  }

  async function disconnect() {
    setDisconnecting(true);
    currentToken.current = '';
    setToken('');
    try {
      if (remembered) await clearSavedIssuer();
      else setMessage('');
    } catch {
      setMessage('Disconnected, but the saved issuer key could not be removed. Use Forget saved key or clear this site’s browser data.');
    } finally {
      setToken('');
      setDisconnecting(false);
    }
  }

  if (disconnecting) return <p role="status">Disconnecting…</p>;
  if (token) return <Console api={api} onDisconnect={disconnect} disconnecting={disconnecting} />;
  return <Login {...{ remembered, restoring, message }} onForget={clearSavedIssuer} onConnect={(value, remember) => {
    setMessage('');
    setRemembered(remember);
    setToken(() => value);
  }} />;
}

createRoot(document.getElementById('root')).render(<App />);
