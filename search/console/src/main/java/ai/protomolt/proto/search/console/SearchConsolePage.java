package ai.protomolt.proto.search.console;

/**
 * The page: no build step, no framework. Four tabs over the same two bridges.
 *
 * <p>Search and Operations drive {@code /subjects}, {@code /search} and the named actions the
 * page has always driven. Metrics and Catalog drive the actions proxy alone, so they need no
 * route the console did not already serve.
 *
 * <p>The two newer tabs sit at opposite ends of one idea. Metrics is purpose-built because
 * {@code describe-mapping} returns a subject's members with their roles, which is enough to
 * offer exactly the measures and dimensions that exist and refuse the rest before a query is
 * sent. Catalog is generic because every action publishes a JSON Schema for its input, so one
 * renderer reaches every verb the caller holds a scope for, including the ones contributed at
 * wire time that never reach the typed HTTP surface.
 *
 * <p>What the page offers is what the server serves: subjects and lanes come from
 * {@code /subjects}, actions and their fields come from {@code /actions}, and refusals render
 * verbatim because the services write them for humans.
 */
final class SearchConsolePage {

    private SearchConsolePage() {
    }

    private static final String HEAD = """
            <!doctype html>
            <html lang="en">
            <meta charset="utf-8">
            <meta name="viewport" content="width=device-width, initial-scale=1">
            <title>Search Console</title>
            """;

    private static final String SESSION_SCRIPT = """
            <script>
            const el = id => document.getElementById(id);
            const hits = el('hits');
            let subjects = [];
            let actionsReachable = false;

            function setStatus(node, message, state) {
              node.textContent = message || '';
              node.className = 'status' + (state ? ' ' + state : '');
            }
            const say = (message, state) => setStatus(el('status'), message, state);
            function text(node, value) { node.textContent = value == null ? '' : String(value); }
            function empty(message) {
              const box = document.createElement('div');
              box.className = 'empty';
              box.textContent = message;
              return box;
            }
            /** Keeps a submit button honest while its request is in flight. */
            async function busy(form, run) {
              const button = form.querySelector('button:not([type=button])');
              if (button) button.disabled = true;
              try { return await run(); } finally { if (button) button.disabled = false; }
            }

            // ---------------------------------------------------------------- tabs
            const TABS = ['search', 'metrics', 'catalog', 'operations'];
            // Metrics, Catalog and Operations reach the server only through the actions proxy,
            // so a console mounted without one disables them by name rather than failing on
            // the first click.
            const NEEDS_ACTIONS = { metrics: true, catalog: true, operations: true };
            function showTab(name) {
              for (const tab of TABS) el('panel-' + tab).hidden = tab !== name;
              for (const button of el('tabs').querySelectorAll('button')) {
                button.setAttribute('aria-selected', String(button.dataset.tab === name));
              }
              if (name === 'catalog' && actionsReachable) loadActions();
            }
            el('tabs').onclick = e => {
              const button = e.target.closest('button');
              if (button && !button.disabled) showTab(button.dataset.tab);
            };

            // ---------------------------------------------------------------- session
            async function load() {
              let session = {};
              try { session = await (await fetch('/session')).json(); } catch {}
              if (session.loginRequired && !session.authenticated) {
                el('loginPanel').hidden = false;
                el('app').hidden = true;
                return;
              }
              el('loginPanel').hidden = true;
              el('app').hidden = false;
              el('signout').hidden = !session.loginRequired;
              el('who').textContent = session.loginRequired ? 'signed in' : 'open console';

              const resp = await fetch('/subjects');
              if (!resp.ok) {
                say((await resp.json()).error || 'subjects unavailable', 'error');
              } else {
                subjects = (await resp.json()).subjects || [];
                el('subject').innerHTML = subjects.map(s =>
                    `<option value="${s.subject}">${s.subject}</option>`).join('');
                laneOptions();
                if (subjects.length && !el('metricSubject').value) {
                  el('metricSubject').value = subjects[0].subject;
                }
                if (!subjects.length) {
                  hits.appendChild(empty('This node serves no mapping subjects yet.'));
                }
              }
              const ops = await fetch('/actions');
              actionsReachable = ops.ok;
              if (ops.ok) el('ops').style.display = 'block';
              for (const button of el('tabs').querySelectorAll('button')) {
                if (NEEDS_ACTIONS[button.dataset.tab] && !actionsReachable) {
                  button.disabled = true;
                  button.title = 'this console has no actions route configured';
                }
              }
            }
            function current() {
              return subjects.find(s => s.subject === el('subject').value);
            }
            function laneOptions() {
              const vector = !!(current() && current().hasVectorLane);
              for (const option of el('lane').options) {
                if (option.value !== 'SEARCH_LANE_LEXICAL') {
                  option.disabled = !vector;
                  option.textContent = option.value.split('_').pop().toLowerCase()
                      + (vector ? '' : ' (no chunk lane)');
                }
              }
              if (!vector) el('lane').value = 'SEARCH_LANE_LEXICAL';
            }
            el('loginForm').onsubmit = e => {
              e.preventDefault();
              return busy(e.target, async () => {
                const resp = await fetch('/session',
                    { method: 'POST', body: el('credential').value });
                if (!resp.ok) {
                  el('loginStatus').textContent =
                      (await resp.json()).error || 'sign-in failed';
                  return;
                }
                el('credential').value = '';
                el('loginStatus').textContent = '';
                load();
              });
            };
            el('signout').onclick = async () => {
              await fetch('/session', { method: 'DELETE' });
              location.reload();
            };
            """;

    private static final String METRICS_SCRIPT = """
            // ---------------------------------------------------------------- metrics
            // describe-mapping answers a subject's members with their roles, so the query
            // builder offers exactly the measures and dimensions the mapping declares. A
            // member the subject does not carry is never offerable, so it is never sent.
            const GRAINS = ['TIME_GRAIN_UNSPECIFIED', 'TIME_GRAIN_DAY', 'TIME_GRAIN_WEEK',
                            'TIME_GRAIN_MONTH', 'TIME_GRAIN_QUARTER', 'TIME_GRAIN_YEAR'];
            let mapping = null;
            const metricSay = (message, state) =>
                setStatus(el('metricStatus'), message, state);

            el('describeForm').onsubmit = e => {
              e.preventDefault();
              return busy(e.target, async () => {
                el('metricMapping').hidden = true;
                el('metricOut').innerHTML = '';
                metricSay('Describing', 'working');
                try {
                  mapping = await action('describe-mapping',
                      { mappingSubject: el('metricSubject').value });
                } catch (err) { metricSay(err.message, 'error'); return; }
                const count = (mapping.members || []).length;
                metricSay(`${mapping.messageType || mapping.mappingSubject}, `
                    + `${count} member${count === 1 ? '' : 's'}`);
                renderMembers();
                el('metricMapping').hidden = false;
              });
            };
            function renderMembers() {
              const members = mapping.members || [];
              fillMembers(el('measures'),
                  members.filter(m => m.role === 'MEMBER_ROLE_MEASURE'), 'measure');
              fillMembers(el('dimensions'),
                  members.filter(m => m.role === 'MEMBER_ROLE_DIMENSION'), 'dimension');
              const backends = mapping.backends || [];
              el('metricBackend').innerHTML = backends.length
                  ? backends.map(b =>
                      `<option value="${b}">${shortEnum(b)}</option>`).join('')
                  : '<option value="">mount default</option>';
            }
            function fillMembers(host, members, kind) {
              host.innerHTML = '';
              if (!members.length) {
                const none = document.createElement('span');
                none.className = 'none';
                none.textContent = 'This mapping declares no ' + kind + 's.';
                host.appendChild(none);
                return;
              }
              for (const m of members) {
                const label = document.createElement('label');
                const box = document.createElement('input');
                box.type = 'checkbox'; box.value = m.name; box.className = kind;
                label.append(box, document.createTextNode(m.name));
                if (kind === 'measure' && m.aggregate) {
                  const agg = document.createElement('span');
                  agg.className = 'agg';
                  agg.textContent = shortEnum(m.aggregate);
                  label.appendChild(agg);
                }
                // A grain only means something on a member that declares one.
                if (kind === 'dimension' && m.defaultGrain) {
                  const grain = document.createElement('select');
                  grain.className = 'grain';
                  grain.dataset.member = m.name;
                  grain.onclick = e => e.preventDefault();
                  for (const g of GRAINS) {
                    grain.appendChild(new Option(
                        g === 'TIME_GRAIN_UNSPECIFIED'
                            ? shortEnum(m.defaultGrain) + ' (default)' : shortEnum(g), g));
                  }
                  label.appendChild(grain);
                }
                if (m.description) label.title = m.description;
                host.appendChild(label);
              }
            }
            function shortEnum(value) {
              if (!value) return '';
              const parts = String(value).split('_');
              return parts[parts.length - 1].toLowerCase();
            }
            function checkedValues(className) {
              return Array.from(document.querySelectorAll('input.' + className + ':checked'))
                  .map(box => box.value);
            }
            function chosenDimensions() {
              return checkedValues('dimension').map(name => {
                const grain = document.querySelector('select.grain[data-member="' + name + '"]');
                const ref = { name };
                if (grain && grain.value && grain.value !== 'TIME_GRAIN_UNSPECIFIED') {
                  ref.grain = grain.value;
                }
                return ref;
              });
            }
            function metricRequest() {
              const request = {
                mappingSubject: el('metricSubject').value,
                measures: checkedValues('measure'),
                dimensions: chosenDimensions(),
              };
              const backend = el('metricBackend').value;
              if (backend) request.backend = backend;
              return request;
            }
            el('queryForm').onsubmit = e => {
              e.preventDefault();
              return busy(e.target, async () => {
                const request = metricRequest();
                if (!request.measures.length) {
                  metricSay('Pick at least one measure.', 'error'); return;
                }
                request.limit = Number(el('metricLimit').value);
                metricSay('Querying', 'working');
                el('metricOut').innerHTML = '';
                let answer;
                try { answer = await action('query-metrics', request); }
                catch (err) { metricSay(err.message, 'error'); return; }
                const rows = answer.rowCount || 0;
                metricSay(`${rows} row${rows === 1 ? '' : 's'} via `
                    + `${shortEnum(answer.backend) || 'mount default'}`);
                renderRows(answer, request);
              });
            };
            function renderRows(answer, request) {
              const out = el('metricOut');
              const rows = answer.rows || [];
              if (!rows.length) {
                out.appendChild(empty('No rows for those members.'));
              } else {
                const names = request.dimensions.map(d => d.name);
                const wrap = document.createElement('div');
                wrap.className = 'tablewrap';
                const table = document.createElement('table');
                const head = document.createElement('tr');
                for (const name of names) {
                  const th = document.createElement('th');
                  th.textContent = name;
                  head.appendChild(th);
                }
                for (const name of request.measures) {
                  const th = document.createElement('th');
                  th.className = 'num';
                  th.textContent = name;
                  head.appendChild(th);
                }
                table.createTHead().appendChild(head);
                const body = table.createTBody();
                for (const row of rows) {
                  const tr = document.createElement('tr');
                  for (const name of names) {
                    const td = document.createElement('td');
                    text(td, (row.dimensions || {})[name]);
                    tr.appendChild(td);
                  }
                  for (const name of request.measures) {
                    const td = document.createElement('td');
                    td.className = 'num';
                    const value = (row.measures || {})[name];
                    text(td, value == null ? '' : value);
                    tr.appendChild(td);
                  }
                  body.appendChild(tr);
                }
                wrap.appendChild(table);
                out.appendChild(wrap);
              }
              showPlan(out, answer.physicalPlan);
            }
            /** The executor's plan is evidence for a human, never input to a later query. */
            function showPlan(host, plan) {
              if (!plan) return;
              const node = document.createElement('div');
              node.className = 'plan';
              node.textContent = plan;
              host.appendChild(node);
            }
            el('rebuildToggle').onclick = () => {
              el('rebuildForm').hidden = !el('rebuildForm').hidden;
            };
            el('rebuildForm').onsubmit = e => {
              e.preventDefault();
              return busy(e.target, async () => {
                const request = metricRequest();
                request.table = el('rollupTable').value;
                if (!request.table) { metricSay('Name the rollup table.', 'error'); return; }
                if (!request.measures.length) {
                  metricSay('Pick at least one measure.', 'error'); return;
                }
                metricSay('Rebuilding', 'working');
                try {
                  const answer = await action('rebuild-rollup', request);
                  metricSay(`Rebuilt ${answer.table} via `
                      + `${shortEnum(answer.backend) || 'mount default'}`);
                  el('metricOut').innerHTML = '';
                  showPlan(el('metricOut'), answer.physicalPlan);
                } catch (err) { metricSay(err.message, 'error'); }
              });
            };
            """;

    private static final String CATALOG_SCRIPT = """
            // ---------------------------------------------------------------- catalog
            // Every action publishes a JSON Schema for its input, and the manifest the server
            // returns is already filtered to the scopes this principal holds. So one renderer
            // reaches every verb the caller may run, including the ones contributed at wire
            // time that never appear on the typed HTTP surface.
            let catalog = null;
            let chosen = null;
            async function loadActions() {
              if (catalog) return;
              try {
                const resp = await fetch('/actions');
                if (!resp.ok) throw new Error((await resp.json()).error || resp.statusText);
                catalog = await resp.json();
              } catch (err) {
                const detail = el('actionDetail');
                detail.innerHTML = '';
                const problem = document.createElement('div');
                problem.className = 'out error';
                problem.textContent = err.message;
                detail.appendChild(problem);
                return;
              }
              renderActionList();
              el('actionDetail').appendChild(
                  empty(`${catalog.length} action${catalog.length === 1 ? '' : 's'} `
                      + 'you hold a scope for. Pick one.'));
            }
            function renderActionList() {
              const filter = el('actionFilter').value.trim().toLowerCase();
              const list = el('actionList');
              list.innerHTML = '';
              for (const entry of catalog) {
                if (filter && !entry.name.toLowerCase().includes(filter)
                    && !(entry.description || '').toLowerCase().includes(filter)) continue;
                const button = document.createElement('button');
                button.type = 'button';
                button.textContent = entry.name;
                button.setAttribute('aria-current', String(chosen === entry.name));
                button.onclick = () => {
                  chosen = entry.name;
                  renderActionList();
                  renderActionForm(entry);
                };
                list.appendChild(button);
              }
              if (!list.childNodes.length) {
                const none = document.createElement('div');
                none.className = 'none';
                none.textContent = 'No actions match.';
                list.appendChild(none);
              }
            }
            el('actionFilter').oninput = () => { if (catalog) renderActionList(); };

            function renderActionForm(entry) {
              const detail = el('actionDetail');
              detail.innerHTML = '';
              const title = document.createElement('p');
              title.className = 'verb';
              title.textContent = entry.name;
              detail.appendChild(title);
              if (entry.description) {
                const about = document.createElement('p');
                about.className = 'about';
                about.textContent = entry.description;
                detail.appendChild(about);
              }
              const schema = entry.inputSchema || {};
              const properties = schema.properties || {};
              const required = new Set(schema.required || []);
              const form = document.createElement('form');
              const inputs = [];
              for (const [name, spec] of Object.entries(properties)) {
                const built = buildField(name, spec, required.has(name));
                form.appendChild(built.node);
                inputs.push(built);
              }
              if (!inputs.length) {
                const none = document.createElement('p');
                none.className = 'about';
                none.textContent = 'This action takes no declared input.';
                form.appendChild(none);
              }
              const run = document.createElement('button');
              run.className = 'btn primary';
              run.textContent = 'Run';
              form.appendChild(run);
              const output = document.createElement('div');
              output.className = 'out';
              form.onsubmit = e => {
                e.preventDefault();
                return busy(form, async () => {
                  output.className = 'out';
                  output.textContent = 'Running';
                  const input = {};
                  for (const field of inputs) {
                    let value;
                    try { value = field.read(); }
                    catch (err) {
                      output.className = 'out error';
                      output.textContent = field.name + ': ' + err.message;
                      return;
                    }
                    if (value !== undefined) input[field.name] = value;
                  }
                  try {
                    const answer = await action(entry.name, input);
                    output.textContent = JSON.stringify(answer, null, 2);
                  } catch (err) {
                    output.className = 'out error';
                    output.textContent = err.message;
                  }
                });
              };
              detail.appendChild(form);
              detail.appendChild(output);
            }

            /** One input built from its declared JSON Schema fragment. */
            function buildField(name, spec, isRequired) {
              const wrap = document.createElement('div');
              wrap.className = 'field';
              const label = document.createElement('label');
              label.textContent = name;
              if (isRequired) {
                const star = document.createElement('span');
                star.className = 'req';
                star.textContent = ' *';
                label.appendChild(star);
              }
              wrap.appendChild(label);
              if (spec.description) {
                const hint = document.createElement('p');
                hint.className = 'hint';
                hint.textContent = spec.description;
                wrap.appendChild(hint);
              }
              const type = spec.type || (spec.enum ? 'string' : 'object');
              let control;
              let read;
              if (spec.enum) {
                control = document.createElement('select');
                // An optional enum keeps an unset arm so the field can stay absent, rather
                // than the form silently choosing the first value on the caller's behalf.
                if (!isRequired) control.appendChild(new Option('unset', ''));
                for (const value of spec.enum) control.appendChild(new Option(value, value));
                read = () => control.value === '' ? undefined : control.value;
              } else if (type === 'boolean') {
                wrap.className = 'field check';
                control = document.createElement('input');
                control.type = 'checkbox';
                label.prepend(control);
                read = () => control.checked ? true : undefined;
              } else if (type === 'integer' || type === 'number') {
                control = document.createElement('input');
                control.type = 'number';
                if (spec.minimum !== undefined) control.min = spec.minimum;
                if (spec.maximum !== undefined) control.max = spec.maximum;
                if (type === 'integer') control.step = '1';
                read = () => {
                  if (control.value === '') return undefined;
                  const parsed = Number(control.value);
                  if (Number.isNaN(parsed)) throw new Error('not a number');
                  return parsed;
                };
              } else if (type === 'array') {
                control = document.createElement('textarea');
                control.placeholder = 'One value per line';
                read = () => {
                  const lines = control.value.split('\\n')
                      .map(line => line.trim()).filter(line => line.length);
                  return lines.length ? lines : undefined;
                };
              } else if (type === 'object') {
                control = document.createElement('textarea');
                control.placeholder = '{ }';
                read = () => {
                  if (!control.value.trim()) return undefined;
                  try { return JSON.parse(control.value); }
                  catch (err) { throw new Error('not valid JSON'); }
                };
              } else {
                control = document.createElement('input');
                control.type = 'text';
                read = () => control.value === '' ? undefined : control.value;
              }
              if (control.type !== 'checkbox') wrap.appendChild(control);
              return { name, node: wrap, read };
            }
            """;

    static final String PAGE = HEAD
            + SearchConsoleStyles.STYLES + "\n"
            + SearchConsoleMarkup.SHELL + "\n"
            + SESSION_SCRIPT + "\n"
            + SearchConsolePanelScripts.SEARCH_AND_ACTIONS + "\n"
            + METRICS_SCRIPT + "\n"
            + CATALOG_SCRIPT + "\n"
            + SearchConsolePanelScripts.OPERATIONS;
}
