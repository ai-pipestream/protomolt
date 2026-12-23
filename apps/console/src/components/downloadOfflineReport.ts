import { zipSync } from 'fflate'
import { render, type VNode } from 'vue'
import { saveBlob } from '../repository/downloadCore'

/** Render only the report in a detached element. Vue escapes all report text. */
export function downloadOfflineReport(
  name: 'metrics' | 'validation',
  view: VNode,
  styles: string,
  displayed: HTMLElement | undefined,
  complete: (container: HTMLElement) => boolean,
) {
  const container = document.createElement('main')
  try {
    render(view, container)
    const liveSections = displayed?.querySelectorAll('details')
    const sections = container.querySelectorAll('details')
    if (!container.firstElementChild || !complete(container) || liveSections?.length !== sections.length) {
      throw new Error('The report could not be rendered completely.')
    }
    // Toggle events are queued. Copy only the current open flags, never live markup.
    sections.forEach((section, i) => { section.open = liveSections[i]!.open })
    const markup = container.outerHTML
    // HTML normalizes literal CR and CRLF during parsing. Character references survive.
    const html = `<!doctype html>
<html lang="en">
<head>
<meta charset="utf-8">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; base-uri 'none'; form-action 'none'">
<meta name="viewport" content="width=device-width, initial-scale=1">
<title>ProtoMolt ${name}</title>
<style>body { max-width: 88rem; margin: 2rem auto; padding: 0 1rem; } ${styles}</style>
</head>
<body>${markup.replaceAll('\r', '&#13;')}</body>
</html>`
    const encoded = new TextEncoder().encode(html)
    // HTML drops NULs and UTF-8 encoding substitutes malformed surrogate pairs.
    if (html.includes('\0') || new TextDecoder().decode(encoded) !== html) {
      throw new Error('The report contains text that cannot be saved exactly in HTML.')
    }
    const bytes = zipSync({ 'index.html': encoded })
    saveBlob(new Blob([bytes], { type: 'application/zip' }), `protomolt-${name}.zip`)
  } finally {
    render(null, container)
  }
}
