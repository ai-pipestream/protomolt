export class SaveAsInputError extends Error {
  constructor(message: string) {
    super(message)
    this.name = 'SaveAsInputError'
  }
}

export function splitCleanTokens(raw: string): string[] {
  const result: string[] = []
  let current = ''
  for (let i = 0; i < raw.length; i++) {
    const ch = raw[i]!
    if (ch === ',' || ch === '\n' || ch === '\r') {
      const trimmed = current.trim()
      if (trimmed !== '') result.push(trimmed)
      current = ''
    } else {
      current += ch
    }
  }
  const tail = current.trim()
  if (tail !== '') result.push(tail)
  return result
}

export function isProtoIdentifier(value: string): boolean {
  if (value.length === 0 || value.length > 128) return false
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i)
    const isLower = c >= 0x61 && c <= 0x7a
    const isUpper = c >= 0x41 && c <= 0x5a
    const isDigit = c >= 0x30 && c <= 0x39
    const isUnderscore = c === 0x5f
    if (i === 0 && isDigit) return false
    if (!isLower && !isUpper && !isDigit && !isUnderscore) return false
  }
  return true
}

/**
 * A mapping or policy ID inside `ParquetRendererOptions`: as {@link validateOptionId}, and
 * when it is not empty it must contain something other than whitespace.
 */
export function validateParquetOptionId(value: string, label: string): string {
  if (value !== '' && value.trim() === '') {
    throw new SaveAsInputError(`${label}: must not be only whitespace; clear it to leave it unset.`)
  }
  return validateOptionId(value, label)
}

/**
 * A sensitivity class as `ParquetRendererOptions.masked_sensitivity_classes` defines it: a
 * path-safe name of 1 to 128 characters, starting with a letter or digit and continuing with
 * letters, digits, `.`, `_` or `-`.
 */
export function isSensitivityClass(value: string): boolean {
  if (value.length === 0 || value.length > 128) return false
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i)
    const alphaNum = (c >= 0x30 && c <= 0x39) || (c >= 0x41 && c <= 0x5a) || (c >= 0x61 && c <= 0x7a)
    if (alphaNum) continue
    if (i > 0 && (c === 0x2e || c === 0x5f || c === 0x2d)) continue
    return false
  }
  return true
}

/**
 * A mapping or policy ID as the sink contract defines it: any text of at most 256 characters,
 * sent exactly as given. It is an identifier someone else issued, so it is not trimmed.
 */
export function validateOptionId(value: string, label: string): string {
  if (value.length > 256) {
    throw new SaveAsInputError(`${label}: must be at most 256 characters.`)
  }
  return value
}

/** `ParquetRendererOptions.max_output_bytes` accepts at most 64 MiB. */
export const PARQUET_MAX_OUTPUT_BYTES = 67_108_864n

/** The largest value a protobuf int64 field can carry. */
const INT64_MAX = 9223372036854775807n

export function parseOptionalNonNegativeBigInt(raw: string, fieldLabel: string): bigint {
  const trimmed = raw.trim()
  if (trimmed === '') return 0n
  for (let i = 0; i < trimmed.length; i++) {
    const c = trimmed.charCodeAt(i)
    if (c < 0x30 || c > 0x39) {
      throw new SaveAsInputError(`${fieldLabel}: must be a whole number.`)
    }
  }
  const value = BigInt(trimmed)
  if (value > INT64_MAX) {
    // Refused here, as input: left alone it fails later while the request is serialized,
    // which looks like a lost publish and locks the form around a request nothing can send.
    throw new SaveAsInputError(`${fieldLabel}: must be at most ${INT64_MAX}.`)
  }
  return value
}

function isAsciiAlphaNum(c: number): boolean {
  return (c >= 0x30 && c <= 0x39) || (c >= 0x41 && c <= 0x5a) || (c >= 0x61 && c <= 0x7a)
}

/**
 * Checks an archive name against `EntryAddress.archive` and returns it unchanged: a lowercase
 * slug of at most 100 characters (a-z and 0-9, with single `.`, `_` or `-` separators inside,
 * starting and ending with a letter or digit).
 */
export function validateArchiveSlug(value: string, label: string): string {
  if (value === '') {
    throw new SaveAsInputError(`${label}: required.`)
  }
  if (value.length > 100) {
    throw new SaveAsInputError(`${label}: must be at most 100 characters.`)
  }
  let previousWasSeparator = true
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i)
    const lowerAlphaNum = (c >= 0x30 && c <= 0x39) || (c >= 0x61 && c <= 0x7a)
    const separator = c === 0x2e || c === 0x5f || c === 0x2d
    if (lowerAlphaNum) {
      previousWasSeparator = false
    } else if (separator && !previousWasSeparator && i < value.length - 1) {
      previousWasSeparator = true
    } else {
      throw new SaveAsInputError(
        `${label}: must be a lowercase slug (a-z, 0-9, with single '.', '_' or '-' between them).`,
      )
    }
  }
  return value
}

/**
 * Checks a rendition name or sub-key against `RenditionDescriptor` and returns it unchanged:
 * a path-safe name of at most 200 characters, starting with a letter or digit and continuing
 * with letters, digits, `.`, `_` or `-`.
 */
export function validatePathSafeName(value: string, label: string): string {
  if (value === '') {
    throw new SaveAsInputError(`${label}: required.`)
  }
  if (value.length > 200) {
    throw new SaveAsInputError(`${label}: must be at most 200 characters.`)
  }
  for (let i = 0; i < value.length; i++) {
    const c = value.charCodeAt(i)
    if (isAsciiAlphaNum(c)) continue
    if (i > 0 && (c === 0x2e || c === 0x5f || c === 0x2d)) continue
    throw new SaveAsInputError(
      `${label}: must start with a letter or digit and use only letters, digits, '.', '_' or '-'.`,
    )
  }
  return value
}

/**
 * Checks an `EntryAddress` account or entry ID and returns it unchanged. The contract makes
 * both free-form (an entry ID may be a URI or any natural key) with only a length bound, so
 * nothing about their characters is refused here. A value that is only whitespace is refused
 * as a slip of the keyboard.
 */
export function validateFreeFormIdentity(value: string, label: string, maxLen: number): string {
  if (value.trim() === '') {
    throw new SaveAsInputError(`${label}: required.`)
  }
  if (value.length > maxLen) {
    throw new SaveAsInputError(`${label}: must be at most ${maxLen} characters.`)
  }
  return value
}
