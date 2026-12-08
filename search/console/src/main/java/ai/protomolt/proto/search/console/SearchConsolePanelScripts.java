package ai.protomolt.proto.search.console;

/**
 * Client-side script sections for the Search panel, the shared actions POST helper,
 * and the Operations replay and job-inspection panel.
 */
final class SearchConsolePanelScripts {

    private SearchConsolePanelScripts() {
    }

    static final String SEARCH_AND_ACTIONS = """
            // ---------------------------------------------------------------- search
            el('subject').onchange = laneOptions;
            el('searchForm').onsubmit = e => {
              e.preventDefault();
              return busy(e.target, async () => {
                hits.innerHTML = '';
                say('Searching', 'working');
                const resp = await fetch('/search', { method: 'POST',
                    headers: { 'Content-Type': 'application/json' },
                    body: JSON.stringify({ mappingSubject: el('subject').value,
                        query: el('query').value, k: Number(el('k').value),
                        lane: el('lane').value }) });
                const body = await resp.json();
                if (!resp.ok) { say(body.error || resp.statusText, 'error'); return; }
                const found = body.hits || [];
                say(found.length
                    ? `${found.length} hit${found.length > 1 ? 's' : ''}` : 'No hits');
                if (!found.length) {
                  hits.appendChild(empty('Nothing matched this query on this lane.'));
                  return;
                }
                for (const hit of found) hits.appendChild(render(hit));
              });
            };
            function render(hit) {
              const card = document.createElement('div');
              card.className = 'hit';
              const head = document.createElement('div');
              head.className = 'head';
              const id = document.createElement('span');
              id.className = 'id';
              id.textContent = hit.chunkId || hit.docId || '';
              const score = document.createElement('span');
              score.className = 'score';
              score.textContent = (hit.score ?? 0).toFixed(4);
              head.append(id, score);
              card.appendChild(head);
              // Stored values are typed cells (search.v1 StoredValue); the proto3 JSON form
              // carries exactly one populated arm.
              const stored = hit.stored || {};
              if (stored.chunk_text) {
                const body = document.createElement('p');
                body.className = 'text';
                body.textContent = cell(stored.chunk_text);
                card.appendChild(body);
              }
              const fields = document.createElement('dl');
              for (const [key, value] of Object.entries(stored)) {
                if (key === 'chunk_text') continue;
                const dt = document.createElement('dt'); dt.textContent = key;
                const dd = document.createElement('dd'); dd.textContent = cell(value);
                fields.append(dt, dd);
              }
              if (fields.childNodes.length) card.appendChild(fields);
              return card;
            }
            function cell(v) {
              if (v == null || typeof v !== 'object') return String(v);
              if ('stringValue' in v) return v.stringValue;
              if ('int64Value' in v) return String(v.int64Value);
              if ('doubleValue' in v) return String(v.doubleValue);
              if ('boolValue' in v) return String(v.boolValue);
              if ('timestampValue' in v) return v.timestampValue;
              if ('bytesValue' in v) return '(bytes)';
              return JSON.stringify(v);
            }

            // ---------------------------------------------------------------- actions
            async function action(name, input) {
              const resp = await fetch('/actions/' + name, { method: 'POST',
                  headers: { 'Content-Type': 'application/json' },
                  body: JSON.stringify(input) });
              const body = await resp.json();
              if (!resp.ok) throw new Error(body.error || body.message || resp.statusText);
              return body;
            }
            """;

    static final String OPERATIONS = """
            // ---------------------------------------------------------------- operations
            el('replayForm').onsubmit = e => {
              e.preventDefault();
              return busy(e.target, async () => {
                setStatus(el('opsOut'), 'Replaying', 'working');
                try {
                  const input = { workflowName: el('replayWorkflow').value,
                      mappingSubject: el('subject').value, drive: el('replayDrive').value };
                  if (el('replayAccount').value) input.accountId = el('replayAccount').value;
                  const out = await action('replay-documents', input);
                  setStatus(el('opsOut'),
                      `Submitted ${out.submitted} run${out.submitted === 1 ? '' : 's'}`);
                } catch (err) { setStatus(el('opsOut'), err.message, 'error'); }
              });
            };
            el('jobsForm').onsubmit = e => {
              e.preventDefault();
              return busy(e.target, async () => {
                setStatus(el('opsOut'), 'Loading jobs', 'working');
                try {
                  const out = await action('list-jobs', {});
                  const rows = out.jobs || [];
                  const body = el('jobs').querySelector('tbody');
                  body.innerHTML = '';
                  for (const job of rows) {
                    const tr = document.createElement('tr');
                    const cells = [job.jobId, job.workflowName, job.status, job.attempt];
                    cells.forEach((value, index) => {
                      const td = document.createElement('td');
                      if (index === 3) td.className = 'num';
                      text(td, value);
                      tr.appendChild(td);
                    });
                    body.appendChild(tr);
                  }
                  el('jobsWrap').hidden = rows.length === 0;
                  setStatus(el('opsOut'), rows.length
                      ? `${rows.length} job${rows.length === 1 ? '' : 's'}` : 'No jobs yet');
                } catch (err) { setStatus(el('opsOut'), err.message, 'error'); }
              });
            };

            load();
            </script>
            """;
}
