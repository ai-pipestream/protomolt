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
            const UTF8_ENC = new TextEncoder();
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
              const scores = document.createElement('span');
              scores.className = 'scores';
              if (hit.engineScore !== undefined) {
                const eng = document.createElement('span');
                eng.className = 'subscore';
                eng.textContent = `engine ${Number(hit.engineScore).toFixed(4)}`;
                scores.appendChild(eng);
              }
              if (hit.rerankScore !== undefined) {
                const rer = document.createElement('span');
                rer.className = 'subscore';
                rer.textContent = `rerank ${Number(hit.rerankScore).toFixed(4)}`;
                scores.appendChild(rer);
              }
              const score = document.createElement('span');
              score.className = 'score';
              score.textContent = (hit.score ?? 0).toFixed(4);
              scores.appendChild(score);
              head.append(id, scores);
              card.appendChild(head);
              const stored = hit.stored || {};
              if (hit.chunkEvidence) renderEvidence(card, hit, stored);
              else if (stored.chunk_text) {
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
            function renderEvidence(card, hit, stored) {
              const ev = hit.chunkEvidence;
              const bar = document.createElement('div');
              bar.className = 'evidence';
              addChip(bar, `[${ev.startOffset ?? 0}..${ev.endOffset ?? 0}) ${unitName(ev.offsetUnit)}`);
              if (ev.sourceFieldPath) addChip(bar, ev.sourceFieldPath);
              else if (ev.derivedTextId) addChip(bar, `derived:${ev.derivedTextId}`);
              else if (ev.sourceField) addChip(bar, ev.sourceField);
              if (ev.revision !== undefined) addChip(bar, `rev ${ev.revision}`);
              if (ev.schemaVersion) addChip(bar, `schema ${String(ev.schemaVersion).slice(0, 12)}`);
              if (ev.lineage && ev.lineage.producerId) {
                const ver = ev.lineage.producerVersion ? `@${ev.lineage.producerVersion}` : '';
                addChip(bar, `${ev.lineage.producerId}${ver}`);
              }
              if (ev.sourceUri) addChip(bar, ev.sourceUri);
              const href = deepLinkHref(hit, ev);
              if (href) {
                const link = document.createElement('a');
                link.className = 'deeplink';
                link.href = href;
                link.textContent = 'Inspect bound source';
                bar.appendChild(link);
              }
              card.appendChild(bar);
              const srcCell = (ev.sourceField && stored[ev.sourceField])
                  || (ev.sourceFieldPath && stored[ev.sourceFieldPath]) || null;
              if (srcCell && 'stringValue' in srcCell) {
                // Nothing is highlighted until the whole stored text has matched
                // the binding's UTF-8 length and SHA-256.
                if (!ev.sourceTextBinding || !ev.sourceTextBinding.resolvedTextSha256) {
                  spanWarn(card, 'No SourceTextBinding on this chunk; the span cannot be'
                      + ' verified and is not highlighted.');
                  return;
                }
                if (!globalThis.crypto?.subtle) {
                  spanWarn(card, 'This page cannot compute SHA-256 (Web Crypto needs HTTPS'
                      + ' or localhost); refusing an unverified highlight.');
                  return;
                }
                const sliced = sliceBoundSpan(srcCell.stringValue, ev);
                if (!sliced.ok) {
                  spanWarn(card, sliced.reason);
                  return;
                }
                const pending = document.createElement('p');
                pending.className = 'span-pending';
                pending.textContent = 'Verifying SHA-256 before highlighting...';
                card.appendChild(pending);
                verifyShaAsync(srcCell.stringValue, ev, sliced, pending);
                return;
              } else if (stored.chunk_text) {
                const body = document.createElement('p');
                body.className = 'text';
                body.textContent = cell(stored.chunk_text);
                card.appendChild(body);
              }
            }
            function spanWarn(parent, text) {
              const warn = document.createElement('p');
              warn.className = 'span-warn';
              warn.textContent = text;
              parent.appendChild(warn);
            }
            function addChip(parent, label) {
              const s = document.createElement('span');
              s.className = 'chip';
              s.textContent = label;
              parent.appendChild(s);
            }
            function unitName(u) {
              if (u === 'OFFSET_UNIT_UTF8_BYTE' || u === 1) return 'UTF-8 B';
              if (u === 'OFFSET_UNIT_UTF16_CODE_UNIT' || u === 2) return 'UTF-16';
              if (u === 'OFFSET_UNIT_CODE_POINT' || u === 3) return 'code pt';
              return String(u || 'unspecified');
            }
            function deepLinkHref(hit, ev) {
              const a = ev.address;
              if (!a || !a.accountId || !a.graphId || !a.graphAddressId || !a.docId) return '';
              const q = new URLSearchParams({ account: a.accountId, graph: a.graphId,
                  node: a.graphAddressId, doc: a.docId,
                  hlStart: String(ev.startOffset ?? 0), hlEnd: String(ev.endOffset ?? 0),
                  hlUnit: String(ev.offsetUnit || '') });
              if (ev.sourceTextBinding) {
                q.set('hlSha256', ev.sourceTextBinding.resolvedTextSha256 || '');
                q.set('hlUtf8Len', String(ev.sourceTextBinding.utf8Length ?? 0));
              }
              if (ev.revision !== undefined) {
                q.set('revision', String(ev.revision));
                q.set('hlRevision', String(ev.revision));
              }
              if (ev.sourceFieldPath) q.set('hlPath', ev.sourceFieldPath);
              if (ev.segmentationId) q.set('hlSegmentation', ev.segmentationId);
              if (ev.derivedTextId) q.set('hlDerived', ev.derivedTextId);
              if (hit.chunkId) q.set('hlChunk', hit.chunkId);
              return '/console/repository/document?' + q.toString();
            }
            function sliceBoundSpan(sourceText, ev) {
              const start = Number(ev.startOffset ?? 0);
              const end = Number(ev.endOffset ?? 0);
              if (!Number.isInteger(start) || !Number.isInteger(end) || start < 0 || end < start) {
                return { ok: false, reason: 'Invalid chunk offset range.' };
              }
              const utf8 = UTF8_ENC.encode(sourceText);
              const expectedLen = Number(ev.sourceTextBinding?.utf8Length);
              if (!Number.isInteger(expectedLen) || utf8.length !== expectedLen) {
                return { ok: false, reason: 'Stored source length disagrees with SourceTextBinding.' };
              }
              const u = ev.offsetUnit;
              let u16Start = -1, u16End = -1;
              if (u === 'OFFSET_UNIT_UTF8_BYTE' || u === 1) {
                if (end > utf8.length) return { ok: false, reason: 'UTF-8 offset exceeds source length.' };
                let b = 0, i = 0;
                while (i <= sourceText.length) {
                  if (b === start) u16Start = i;
                  if (b === end) { u16End = i; break; }
                  if (i === sourceText.length) break;
                  const cp = sourceText.codePointAt(i);
                  b += cp <= 0x7f ? 1 : cp <= 0x7ff ? 2 : cp <= 0xffff ? 3 : 4;
                  i += cp > 0xffff ? 2 : 1;
                }
                if (u16Start < 0 || u16End < 0) {
                  return { ok: false, reason: 'UTF-8 offset splits a multi-byte character.' };
                }
              } else if (u === 'OFFSET_UNIT_UTF16_CODE_UNIT' || u === 2) {
                if (end > sourceText.length) return { ok: false, reason: 'UTF-16 offset exceeds source length.' };
                if (splitsPair(sourceText, start) || splitsPair(sourceText, end)) {
                  return { ok: false, reason: 'UTF-16 offset splits a surrogate pair.' };
                }
                u16Start = start; u16End = end;
              } else if (u === 'OFFSET_UNIT_CODE_POINT' || u === 3) {
                let cpIdx = 0, i = 0;
                while (i <= sourceText.length) {
                  if (cpIdx === start) u16Start = i;
                  if (cpIdx === end) { u16End = i; break; }
                  if (i === sourceText.length) break;
                  const cp = sourceText.codePointAt(i);
                  i += cp > 0xffff ? 2 : 1;
                  cpIdx++;
                }
                if (u16Start < 0 || u16End < 0) return { ok: false, reason: 'Code-point offset exceeds source length.' };
              } else {
                return { ok: false, reason: 'Unsupported offset unit.' };
              }
              return windowSlice(sourceText, u16Start, u16End);
            }
            function splitsPair(s, idx) {
              if (idx <= 0 || idx >= s.length) return false;
              const hi = s.charCodeAt(idx - 1), lo = s.charCodeAt(idx);
              return hi >= 0xd800 && hi <= 0xdbff && lo >= 0xdc00 && lo <= 0xdfff;
            }
            function windowSlice(s, start, end) {
              const ctx = 96;
              let from = Math.max(0, start - ctx);
              if (splitsPair(s, from)) from--;
              let to = Math.min(s.length, end + ctx);
              if (splitsPair(s, to)) to++;
              return { ok: true,
                  before: (from > 0 ? '...' : '') + s.slice(from, start),
                  match: s.slice(start, end),
                  after: s.slice(end, to) + (to < s.length ? '...' : '') };
            }
            async function verifyShaAsync(text, ev, sliced, pendingNode) {
              const expected = ev.sourceTextBinding.resolvedTextSha256.toLowerCase();
              let hex;
              try {
                const buf = await crypto.subtle.digest('SHA-256', UTF8_ENC.encode(text));
                hex = Array.from(new Uint8Array(buf), b => b.toString(16).padStart(2, '0')).join('');
              } catch (err) {
                pendingNode.className = 'span-warn';
                pendingNode.textContent = 'SHA-256 could not be computed ('
                    + (err && err.message ? err.message : String(err)) + '); refusing an unverified highlight.';
                return;
              }
              if (hex !== expected) {
                pendingNode.className = 'span-warn';
                pendingNode.textContent =
                    'Source SHA-256 disagrees with SourceTextBinding; refusing stale highlight.';
                return;
              }
              const p = document.createElement('p');
              p.className = 'span-preview';
              p.append(document.createTextNode(sliced.before));
              const mark = document.createElement('mark');
              mark.className = 'span-mark';
              mark.textContent = sliced.match;
              p.append(mark, document.createTextNode(sliced.after));
              pendingNode.replaceWith(p);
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
