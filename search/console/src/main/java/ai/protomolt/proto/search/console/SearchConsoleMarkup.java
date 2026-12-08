package ai.protomolt.proto.search.console;

/**
 * HTML body shell for the search console: sign-in form, masthead, tab navigation,
 * and the Search, Metrics, Catalog, and Operations panel skeletons.
 */
final class SearchConsoleMarkup {

    private SearchConsoleMarkup() {
    }

    static final String SHELL = """
            <div class="shell">

            <section class="signin" id="loginPanel" hidden>
              <h2>Search Console</h2>
              <p>This console is guarded. Sign in with a credential the access policy names.</p>
              <form id="loginForm">
                <input id="credential" type="password" placeholder="Credential"
                       autocomplete="current-password">
                <button class="btn primary">Sign in</button>
              </form>
              <div id="loginStatus"></div>
            </section>

            <div id="app" hidden>

            <header class="top">
              <div class="mark">pm</div>
              <h1>Search Console</h1>
              <span class="who" id="who"></span>
              <button class="btn quiet" id="signout" hidden>Sign out</button>
            </header>

            <nav class="tabs" id="tabs">
              <button data-tab="search" aria-selected="true">Search</button>
              <button data-tab="metrics" aria-selected="false">Metrics</button>
              <button data-tab="catalog" aria-selected="false">Catalog</button>
              <button data-tab="operations" aria-selected="false">Operations</button>
            </nav>

            <section class="panel" id="panel-search">
              <form class="card bar" id="searchForm">
                <label for="subject">Subject</label>
                <select id="subject"></select>
                <label for="lane">Lane</label>
                <select id="lane">
                  <option value="SEARCH_LANE_LEXICAL">lexical</option>
                  <option value="SEARCH_LANE_VECTOR">vector</option>
                  <option value="SEARCH_LANE_HYBRID">hybrid</option>
                </select>
                <label for="k">Hits</label>
                <input id="k" type="number" min="1" value="10" style="width: 4.5rem">
                <input id="query" class="grow" type="search" placeholder="Query" autofocus>
                <button class="btn primary">Search</button>
              </form>
              <div class="status" id="status"></div>
              <div id="hits"></div>
            </section>

            <section class="panel" id="panel-metrics" hidden>
              <form class="card bar" id="describeForm">
                <label for="metricSubject">Subject</label>
                <input id="metricSubject" class="grow" type="text"
                       placeholder="Mapping subject">
                <button class="btn">Describe</button>
              </form>
              <div class="status" id="metricStatus"></div>

              <div id="metricMapping" hidden>
                <div class="card">
                  <h2 class="sec" style="margin-top:0">Measures</h2>
                  <div class="members" id="measures"></div>
                  <h2 class="sec">Dimensions</h2>
                  <div class="members" id="dimensions"></div>
                  <h2 class="sec">Run</h2>
                  <form class="bar" id="queryForm">
                    <label for="metricBackend">Backend</label>
                    <select id="metricBackend"></select>
                    <label for="metricLimit">Limit</label>
                    <input id="metricLimit" type="number" min="1" value="50"
                           style="width: 5rem">
                    <button class="btn primary">Run query</button>
                    <button class="btn quiet" type="button" id="rebuildToggle">
                      Rebuild rollup
                    </button>
                  </form>
                  <form class="bar" id="rebuildForm" hidden style="margin-top:.6rem">
                    <label for="rollupTable">Table</label>
                    <input id="rollupTable" class="grow" type="text"
                           placeholder="Rollup table name">
                    <button class="btn">Rebuild</button>
                  </form>
                </div>
              </div>
              <div id="metricOut"></div>
            </section>

            <section class="panel" id="panel-catalog" hidden>
              <div class="split">
                <div class="side">
                  <input id="actionFilter" type="search" placeholder="Filter actions"
                         style="width:100%">
                  <div class="picker" id="actionList"></div>
                </div>
                <div class="main">
                  <div class="card" id="actionDetail"></div>
                </div>
              </div>
            </section>

            <section class="panel" id="panel-operations" hidden>
              <section id="ops">
                <div class="card">
                  <h2 class="sec" style="margin-top:0">Replay a drive</h2>
                  <form class="bar" id="replayForm">
                    <label for="replayWorkflow">Workflow</label>
                    <input id="replayWorkflow" type="text" value="parse-and-index">
                    <label for="replayDrive">Drive</label>
                    <input id="replayDrive" type="text" value="intake">
                    <label for="replayAccount">Account</label>
                    <input id="replayAccount" type="text" placeholder="optional">
                    <button class="btn primary">Replay into subject</button>
                  </form>
                </div>
                <div class="card">
                  <h2 class="sec" style="margin-top:0">Jobs</h2>
                  <form class="bar" id="jobsForm">
                    <button class="btn">Refresh jobs</button>
                  </form>
                  <div class="status" id="opsOut"></div>
                  <div class="tablewrap" id="jobsWrap" hidden>
                    <table id="jobs">
                      <thead><tr><th>Job</th><th>Workflow</th><th>Status</th>
                        <th class="num">Attempt</th></tr></thead>
                      <tbody></tbody>
                    </table>
                  </div>
                </div>
              </section>
            </section>

            </div>
            </div>
            """;
}
