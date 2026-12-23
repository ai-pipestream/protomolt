import { zipSync } from 'fflate'
import { render, type VNode } from 'vue'
import { saveBlob } from '../repository/downloadCore'

/** Render only the report in a detached element. Vue escapes all report text. */
export function downloadOfflineReport(
  name: 'metrics' | 'validation',
  view: VNode,
  styles: string,
  complete: (container: HTMLElement) => boolean,
) {
  const container = document.createElement('main')
  try {
    render(view, container)
    if (!container.firstElementChild || !complete(container)) {
      throw new Error('The report could not be rendered completely.')
    }
    const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ProtoMolt ${name}</title>
<style>body { max-width: 88rem; margin: 2rem auto; padding: 0 1rem; } ${styles}</style>
</head>
<body>${container.outerHTML}</body>
</html>`
    const bytes = zipSync({ 'index.html': new TextEncoder().encode(html) })
    saveBlob(new Blob([bytes], { type: 'application/zip' }), `protomolt-${name}.zip`)
  } finally {
    render(null, container)
  }
}
