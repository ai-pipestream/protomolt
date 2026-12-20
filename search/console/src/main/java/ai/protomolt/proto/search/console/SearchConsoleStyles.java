package ai.protomolt.proto.search.console;

/**
 * Inline stylesheet for the search console document, covering theme tokens,
 * layout chrome, form controls, result cards, metric tables, action picker,
 * and the sign-in panel.
 */
final class SearchConsoleStyles {

    private SearchConsoleStyles() {
    }

    static final String STYLES = """
            <style>
              :root {
                --ground: #F7F8F8;
                --surface: #FFFFFF;
                --sunken: #F0F2F3;
                --ink: #16191C;
                --muted: #5F6E77;
                --faint: #8B99A2;
                --line: #E1E5E7;
                --line-strong: #CBD2D6;
                --accent: #0B6A6A;
                --accent-ink: #FFFFFF;
                --accent-soft: #E2EFEE;
                --danger: #A3342A;
                --danger-soft: #F8E9E7;
                --radius: 8px;
                --mono: ui-monospace, SFMono-Regular, "SF Mono", Menlo, Consolas, monospace;
                --sans: -apple-system, BlinkMacSystemFont, "Segoe UI", system-ui, sans-serif;
              }
              @media (prefers-color-scheme: dark) {
                :root:not([data-theme="light"]) {
                  --ground: #0E1215;
                  --surface: #161B1F;
                  --sunken: #12171A;
                  --ink: #E3E9EB;
                  --muted: #93A1A9;
                  --faint: #6B7A82;
                  --line: #242C32;
                  --line-strong: #344047;
                  --accent: #4CB5AC;
                  --accent-ink: #08201F;
                  --accent-soft: #16302E;
                  --danger: #E08376;
                  --danger-soft: #2B1815;
                }
              }
              :root[data-theme="dark"] {
                --ground: #0E1215;
                --surface: #161B1F;
                --sunken: #12171A;
                --ink: #E3E9EB;
                --muted: #93A1A9;
                --faint: #6B7A82;
                --line: #242C32;
                --line-strong: #344047;
                --accent: #4CB5AC;
                --accent-ink: #08201F;
                --accent-soft: #16302E;
                --danger: #E08376;
                --danger-soft: #2B1815;
              }

              * { box-sizing: border-box; }

              body {
                margin: 0;
                background: var(--ground);
                color: var(--ink);
                font-family: var(--sans);
                font-size: 14px;
                line-height: 1.55;
                -webkit-font-smoothing: antialiased;
              }

              .shell { max-width: 68rem; margin: 0 auto; padding: 0 1.5rem 5rem; }

              /* ---------------------------------------------------------- masthead */
              header.top {
                display: flex; align-items: center; gap: 1rem;
                padding: 1.25rem 0 1rem;
              }
              header.top .mark {
                width: 1.6rem; height: 1.6rem; border-radius: 5px;
                background: var(--accent); flex: none;
                display: grid; place-items: center;
                color: var(--accent-ink); font-family: var(--mono);
                font-size: .8rem; font-weight: 700;
              }
              header.top h1 {
                font-size: .98rem; font-weight: 600; letter-spacing: -.01em;
                margin: 0; margin-right: auto;
              }
              header.top .who {
                font-family: var(--mono); font-size: .75rem; color: var(--muted);
              }

              /* ---------------------------------------------------------- controls */
              button, input, select, textarea { font: inherit; color: inherit; }

              .btn {
                background: var(--surface); color: var(--ink);
                border: 1px solid var(--line-strong); border-radius: 6px;
                padding: .38rem .8rem; cursor: pointer;
                transition: background .12s ease, border-color .12s ease;
              }
              .btn:hover:not(:disabled) { background: var(--sunken); }
              .btn.primary {
                background: var(--accent); color: var(--accent-ink);
                border-color: var(--accent); font-weight: 550;
              }
              .btn.primary:hover:not(:disabled) { filter: brightness(1.08); }
              .btn:disabled { opacity: .5; cursor: not-allowed; }
              .btn.quiet { border-color: transparent; background: none; color: var(--muted); }
              .btn.quiet:hover:not(:disabled) { background: var(--sunken); color: var(--ink); }

              input[type=text], input[type=password], input[type=number],
              input[type=search], select, textarea {
                background: var(--surface);
                border: 1px solid var(--line-strong);
                border-radius: 6px; padding: .38rem .55rem;
              }
              textarea {
                width: 100%; min-height: 5.5rem; resize: vertical;
                font-family: var(--mono); font-size: .82rem; line-height: 1.5;
              }
              :focus-visible {
                outline: 2px solid var(--accent); outline-offset: 1px;
              }
              input::placeholder, textarea::placeholder { color: var(--faint); }

              /* ---------------------------------------------------------- tabs */
              nav.tabs {
                display: flex; gap: .15rem; flex-wrap: wrap;
                border-bottom: 1px solid var(--line);
                margin-bottom: 1.5rem;
              }
              nav.tabs button {
                background: none; border: none; cursor: pointer;
                padding: .55rem .9rem; margin-bottom: -1px;
                border-bottom: 2px solid transparent;
                color: var(--muted); font-size: .875rem;
                transition: color .12s ease;
              }
              nav.tabs button:hover:not(:disabled) { color: var(--ink); }
              nav.tabs button[aria-selected="true"] {
                color: var(--ink); font-weight: 600;
                border-bottom-color: var(--accent);
              }
              nav.tabs button:disabled { opacity: .38; cursor: not-allowed; }

              .panel[hidden] { display: none; }

              /* ---------------------------------------------------------- surfaces */
              .card {
                background: var(--surface); border: 1px solid var(--line);
                border-radius: var(--radius); padding: 1rem 1.15rem;
              }
              .card + .card { margin-top: 1rem; }

              .bar { display: flex; flex-wrap: wrap; gap: .5rem; align-items: center; }
              .bar > label {
                font-size: .75rem; color: var(--muted); text-transform: uppercase;
                letter-spacing: .06em; margin-right: -.2rem;
              }
              .grow { flex: 1 1 14rem; min-width: 0; }

              h2.sec {
                font-size: .72rem; text-transform: uppercase; letter-spacing: .09em;
                color: var(--muted); font-weight: 600; margin: 1.4rem 0 .5rem;
              }

              /* ---------------------------------------------------------- status */
              .status { font-size: .84rem; color: var(--muted); min-height: 1.4em;
                        margin: .8rem 0; display: flex; align-items: center; gap: .45rem; }
              .status::before {
                content: ""; width: .4rem; height: .4rem; border-radius: 50%;
                background: currentColor; opacity: .55; flex: none;
              }
              .status:empty { display: none; }
              .status.error { color: var(--danger); }
              .status.working::before { animation: pulse 1s ease-in-out infinite; }
              @keyframes pulse { 0%, 100% { opacity: .25; } 50% { opacity: 1; } }

              .empty {
                color: var(--faint); font-size: .875rem; text-align: center;
                padding: 2.5rem 1rem; border: 1px dashed var(--line-strong);
                border-radius: var(--radius);
              }

              /* ---------------------------------------------------------- hits */
              .hit {
                background: var(--surface); border: 1px solid var(--line);
                border-radius: var(--radius); padding: .8rem 1rem; margin-bottom: .6rem;
                animation: arrive .3s ease-out;
              }
              @keyframes arrive { from { opacity: 0; transform: translateY(3px); } }
              .hit .head { display: flex; align-items: baseline; gap: .75rem; }
              .hit .id {
                font-family: var(--mono); font-size: .78rem; color: var(--muted);
                overflow-wrap: anywhere; margin-right: auto;
              }
              .hit .score {
                font-family: var(--mono); font-size: .78rem; color: var(--accent);
                font-variant-numeric: tabular-nums; flex: none;
              }
              .hit .text { margin: .5rem 0 0; }
              .hit dl {
                margin: .55rem 0 0; display: grid; gap: .1rem .8rem;
                grid-template-columns: auto 1fr; font-size: .82rem;
              }
              .hit dt { color: var(--muted); font-family: var(--mono); font-size: .76rem; }
              .hit dd { margin: 0; overflow-wrap: anywhere; }
              .hit .scores { display: flex; gap: .6rem; align-items: baseline; flex-wrap: wrap; }
              .hit .subscore { font-family: var(--mono); font-size: .73rem; color: var(--muted);
                               font-variant-numeric: tabular-nums; }
              .hit .evidence {
                margin: .5rem 0 0; display: flex; flex-wrap: wrap; gap: .35rem .6rem;
                align-items: center; font-family: var(--mono); font-size: .74rem;
                color: var(--muted);
              }
              .hit .chip {
                background: var(--sunken); border: 1px solid var(--line-strong);
                border-radius: 4px; padding: .08rem .4rem; color: var(--ink);
              }
              .hit .deeplink {
                color: var(--accent); text-decoration: underline; font-weight: 600;
              }
              .hit .span-preview {
                margin: .5rem 0 0; padding: .55rem .7rem; border-radius: 6px;
                background: var(--sunken); border: 1px solid var(--line);
                white-space: pre-wrap; overflow-wrap: anywhere; font-size: .84rem;
              }
              .hit mark.span-mark {
                background: #FCE588; color: #16191C; padding: .05rem .18rem;
                border-radius: 3px; border-bottom: 2px solid #8D5B00;
                text-decoration: underline; text-decoration-thickness: 1.5px;
              }
              @media (forced-colors: active) {
                .hit mark.span-mark {
                  background: Mark; color: MarkText;
                  outline: 2px solid Highlight; border-bottom: none;
                }
              }
              .hit .span-pending {
                margin: .45rem 0 0; font-size: .78rem; color: var(--ink);
                font-style: italic;
              }
              .hit .span-warn {
                margin: .45rem 0 0; font-size: .78rem; color: var(--danger);
                background: var(--danger-soft); border: 1px solid var(--danger);
                border-radius: 5px; padding: .3rem .55rem;
              }

              /* ---------------------------------------------------------- tables */
              .tablewrap { overflow-x: auto; border: 1px solid var(--line);
                           border-radius: var(--radius); background: var(--surface); }
              table { border-collapse: collapse; width: 100%; font-size: .85rem; }
              th {
                text-align: left; padding: .5rem .75rem;
                font-size: .68rem; text-transform: uppercase; letter-spacing: .07em;
                color: var(--muted); font-weight: 600;
                border-bottom: 1px solid var(--line); white-space: nowrap;
              }
              td { padding: .45rem .75rem; border-bottom: 1px solid var(--line);
                   overflow-wrap: anywhere; }
              tbody tr:last-child td { border-bottom: none; }
              tbody tr:hover { background: var(--sunken); }
              td.num, th.num { text-align: right; font-variant-numeric: tabular-nums;
                               font-family: var(--mono); }

              /* ---------------------------------------------------------- members */
              .members { display: flex; flex-wrap: wrap; gap: .4rem; }
              .members label {
                display: inline-flex; align-items: center; gap: .4rem;
                border: 1px solid var(--line-strong); border-radius: 999px;
                padding: .25rem .7rem .25rem .55rem; font-size: .82rem;
                cursor: pointer; background: var(--surface);
                transition: border-color .12s ease, background .12s ease;
              }
              .members label:hover { border-color: var(--accent); }
              .members label:has(input:checked) {
                background: var(--accent-soft); border-color: var(--accent);
              }
              .members .agg { color: var(--muted); font-size: .74rem;
                              font-family: var(--mono); }
              .members select {
                padding: .05rem .2rem; font-size: .74rem; border-radius: 4px;
                margin-left: .15rem;
              }
              .members .none { color: var(--faint); font-size: .84rem; }

              /* ---------------------------------------------------------- catalog */
              .split { display: flex; gap: 1.25rem; align-items: flex-start; flex-wrap: wrap; }
              .split .side { flex: 0 0 16rem; }
              .split .main { flex: 1 1 22rem; min-width: 0; }
              .picker {
                margin-top: .5rem; max-height: 30rem; overflow-y: auto;
                border: 1px solid var(--line); border-radius: var(--radius);
                background: var(--surface);
              }
              .picker button {
                display: block; width: 100%; text-align: left; background: none;
                border: none; border-bottom: 1px solid var(--line);
                padding: .4rem .7rem; cursor: pointer;
                font-family: var(--mono); font-size: .79rem; color: var(--muted);
              }
              .picker button:last-child { border-bottom: none; }
              .picker button:hover { background: var(--sunken); color: var(--ink); }
              .picker button[aria-current="true"] {
                background: var(--accent-soft); color: var(--ink); font-weight: 600;
                box-shadow: inset 2px 0 0 var(--accent);
              }
              .picker .none { padding: .8rem .7rem; color: var(--faint); font-size: .82rem; }

              .verb { font-family: var(--mono); font-size: 1rem; font-weight: 600;
                      margin: 0 0 .3rem; }
              .about { color: var(--muted); margin: 0 0 1rem; font-size: .875rem; }
              .field { margin-bottom: .9rem; }
              .field > label {
                display: block; font-size: .78rem; font-weight: 600;
                font-family: var(--mono); margin-bottom: .15rem;
              }
              .field .req { color: var(--danger); }
              .field .hint { color: var(--muted); font-size: .79rem; margin: 0 0 .3rem; }
              .field input[type=text], .field input[type=number], .field select {
                width: 100%;
              }
              .field.check > label { display: inline-flex; align-items: center; gap: .45rem; }

              .out {
                font-family: var(--mono); font-size: .8rem; line-height: 1.5;
                white-space: pre-wrap; overflow-wrap: anywhere;
                background: var(--sunken); border: 1px solid var(--line);
                border-radius: var(--radius); padding: .75rem .85rem; margin-top: 1rem;
                max-height: 26rem; overflow-y: auto;
              }
              .out:empty { display: none; }
              .out.error { color: var(--danger); background: var(--danger-soft);
                           border-color: var(--danger); }

              .plan {
                margin-top: .8rem; font-family: var(--mono); font-size: .76rem;
                color: var(--muted); white-space: pre-wrap; overflow-wrap: anywhere;
                border-left: 2px solid var(--line-strong); padding-left: .7rem;
              }

              /* ---------------------------------------------------------- sign in */
              .signin { max-width: 22rem; margin: 5rem auto; }
              .signin h2 { font-size: 1.05rem; margin: 0 0 .3rem; }
              .signin p { color: var(--muted); margin: 0 0 1rem; font-size: .875rem; }
              .signin input { width: 100%; margin-bottom: .6rem; }
              .signin .btn { width: 100%; }
              #loginStatus { color: var(--danger); font-size: .84rem; min-height: 1.4em;
                             margin-top: .5rem; }
            </style>
            """;
}
