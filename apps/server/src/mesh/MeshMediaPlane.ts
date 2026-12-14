// @effect-diagnostics nodeBuiltinImport:off globalDate:off extendsNativeError:off globalTimers:off
import * as NodeCrypto from "node:crypto";
import * as NodeFS from "node:fs/promises";
import * as NodePath from "node:path";
import {
  EnvironmentId,
  formatMeshMediaRef,
  isMeshMediaId,
  MESH_MEDIA_MAX_BYTES,
  type MeshMediaAllowedMime,
  type MeshMediaDescriptor,
  MeshMediaId,
} from "@t3tools/contracts";

export class MeshMediaError extends Error {
  readonly code:
    | "invalid_media_id"
    | "empty_payload"
    | "payload_too_large"
    | "unsupported_mime"
    | "mime_mismatch"
    | "digest_mismatch"
    | "not_found"
    | "invalid_file"
    | "internal_error";

  constructor(code: MeshMediaError["code"], message: string) {
    super(message);
    this.name = "MeshMediaError";
    this.code = code;
  }
}

let mediaRootDir: string | null = null;
let maxMediaBytes = MESH_MEDIA_MAX_BYTES;

export function configureMeshMediaPlane(
  stateDir: string,
  options?: { readonly maxBytes?: number },
): void {
  mediaRootDir = NodePath.join(stateDir, "mesh-media");
  if (typeof options?.maxBytes === "number" && options.maxBytes > 0) {
    maxMediaBytes = options.maxBytes;
  }
}

export function getMeshMediaRootDir(): string | null {
  return mediaRootDir;
}

export function getMeshMediaMaxBytes(): number {
  return maxMediaBytes;
}

/**
 * Sniff allowed safe raster image formats solely by magic bytes.
 * Never trusts client-supplied MIME types or file extensions; rejects SVG/HTML/active content.
 */
export function detectAllowedImageMime(bytes: Uint8Array): MeshMediaAllowedMime | null {
  if (bytes.byteLength < 12) return null;
  // PNG: 89 50 4E 47 0D 0A 1A 0A
  if (
    bytes[0] === 0x89 &&
    bytes[1] === 0x50 &&
    bytes[2] === 0x4e &&
    bytes[3] === 0x47 &&
    bytes[4] === 0x0d &&
    bytes[5] === 0x0a &&
    bytes[6] === 0x1a &&
    bytes[7] === 0x0a
  ) {
    return "image/png";
  }
  // JPEG: FF D8 FF
  if (bytes[0] === 0xff && bytes[1] === 0xd8 && bytes[2] === 0xff) {
    return "image/jpeg";
  }
  // GIF87a / GIF89a
  if (
    bytes[0] === 0x47 &&
    bytes[1] === 0x49 &&
    bytes[2] === 0x46 &&
    bytes[3] === 0x38 &&
    (bytes[4] === 0x37 || bytes[4] === 0x39) &&
    bytes[5] === 0x61
  ) {
    return "image/gif";
  }
  // WEBP: RIFF....WEBP
  if (
    bytes[0] === 0x52 &&
    bytes[1] === 0x49 &&
    bytes[2] === 0x46 &&
    bytes[3] === 0x46 &&
    bytes[8] === 0x57 &&
    bytes[9] === 0x45 &&
    bytes[10] === 0x42 &&
    bytes[11] === 0x50
  ) {
    return "image/webp";
  }
  // AVIF: ....ftypavif or ....ftypavis
  if (
    bytes[4] === 0x66 &&
    bytes[5] === 0x74 &&
    bytes[6] === 0x79 &&
    bytes[7] === 0x70 &&
    bytes[8] === 0x61 &&
    bytes[9] === 0x76 &&
    bytes[10] === 0x69 &&
    (bytes[11] === 0x66 || bytes[11] === 0x73)
  ) {
    return "image/avif";
  }
  // BMP: 42 4D
  if (bytes[0] === 0x42 && bytes[1] === 0x4d) {
    return "image/bmp";
  }
  return null;
}

function normalizeDeclaredMime(raw: string | null | undefined): string | null {
  if (typeof raw !== "string") return null;
  const base = raw.split(";")[0]?.trim().toLowerCase() ?? "";
  if (!base || base === "application/octet-stream") return null;
  if (base === "image/jpg") return "image/jpeg";
  return base;
}

function sanitizeFileName(raw: string | null | undefined): string | undefined {
  if (typeof raw !== "string") return undefined;
  const base = NodePath.basename(raw.trim()).replace(/[\r\n\0]/g, "");
  if (!base || base === "." || base === "..") return undefined;
  return base.slice(0, 255);
}

function sha256Hex(bytes: Uint8Array): string {
  return NodeCrypto.createHash("sha256").update(bytes).digest("hex");
}

function resolveMediaPaths(
  rootDir: string,
  mediaId: MeshMediaId,
): {
  readonly hex: string;
  readonly blobDir: string;
  readonly blobPath: string;
  readonly metaDir: string;
  readonly metaPath: string;
  readonly tmpDir: string;
} {
  const hex = mediaId.slice("sha256-".length);
  const blobDir = NodePath.join(rootDir, "blobs", hex.slice(0, 2), hex.slice(2, 4));
  const metaDir = NodePath.join(rootDir, "meta");
  const tmpDir = NodePath.join(rootDir, "tmp");
  return {
    hex,
    blobDir,
    blobPath: NodePath.join(blobDir, hex),
    metaDir,
    metaPath: NodePath.join(metaDir, `${hex}.json`),
    tmpDir,
  };
}

function requireMediaRoot(overrideRootDir?: string): string {
  const root = overrideRootDir ?? mediaRootDir;
  if (!root) {
    throw new MeshMediaError("not_found", "MeshMediaPlane is not configured.");
  }
  return root;
}

export interface IngestMeshMediaResult {
  readonly descriptor: MeshMediaDescriptor;
  readonly blobPath: string;
  readonly url: string;
  readonly deduplicated: boolean;
}

export async function ingestMeshMediaBuffer(input: {
  readonly bytes: Uint8Array;
  readonly ownerEnvironmentId: EnvironmentId;
  readonly declaredMimeType?: string | null;
  readonly declaredSha256?: string | null;
  readonly fileName?: string | null;
  readonly source?: string | null;
  readonly rootDir?: string;
  readonly maxBytes?: number;
}): Promise<IngestMeshMediaResult> {
  const root = requireMediaRoot(input.rootDir);
  const limit = input.maxBytes ?? maxMediaBytes;
  if (input.bytes.byteLength === 0) {
    throw new MeshMediaError("empty_payload", "Mesh media payload cannot be empty.");
  }
  if (input.bytes.byteLength > limit) {
    throw new MeshMediaError(
      "payload_too_large",
      `Mesh media payload exceeds limit (${input.bytes.byteLength} > ${limit} bytes).`,
    );
  }
  const detectedMime = detectAllowedImageMime(input.bytes);
  if (!detectedMime) {
    throw new MeshMediaError(
      "unsupported_mime",
      "Unsupported or unsafe media format; only raster images (PNG/JPEG/GIF/WEBP/AVIF/BMP) are allowed.",
    );
  }
  const declaredMime = normalizeDeclaredMime(input.declaredMimeType);
  if (declaredMime !== null && declaredMime !== detectedMime) {
    throw new MeshMediaError(
      "mime_mismatch",
      `Declared MIME type "${declaredMime}" does not match detected signature "${detectedMime}".`,
    );
  }
  const hex = sha256Hex(input.bytes);
  if (input.declaredSha256) {
    const normalizedDeclared = input.declaredSha256
      .trim()
      .toLowerCase()
      .replace(/^sha256-/, "");
    if (normalizedDeclared !== hex) {
      throw new MeshMediaError(
        "digest_mismatch",
        `Declared SHA-256 "${normalizedDeclared}" does not match computed digest "${hex}".`,
      );
    }
  }
  const mediaId = MeshMediaId.make(`sha256-${hex}`);
  const paths = resolveMediaPaths(root, mediaId);
  await Promise.all([
    NodeFS.mkdir(paths.blobDir, { recursive: true }),
    NodeFS.mkdir(paths.metaDir, { recursive: true }),
    NodeFS.mkdir(paths.tmpDir, { recursive: true }),
  ]);

  let deduplicated = false;
  const existingBlob = await NodeFS.stat(paths.blobPath).catch(() => null);
  if (existingBlob?.isFile() && existingBlob.size === input.bytes.byteLength) {
    deduplicated = true;
  } else {
    const tmpBlob = NodePath.join(
      paths.tmpDir,
      `${hex}.${process.pid}.${Date.now()}.${NodeCrypto.randomBytes(6).toString("hex")}.tmp`,
    );
    try {
      await NodeFS.writeFile(tmpBlob, input.bytes);
      await NodeFS.rename(tmpBlob, paths.blobPath).catch(async (error: NodeJS.ErrnoException) => {
        if (error.code === "EEXIST" || error.code === "EPERM") {
          const raced = await NodeFS.stat(paths.blobPath).catch(() => null);
          if (raced?.isFile() && raced.size === input.bytes.byteLength) {
            deduplicated = true;
            await NodeFS.rm(tmpBlob, { force: true });
            return;
          }
        }
        throw error;
      });
    } catch (error) {
      await NodeFS.rm(tmpBlob, { force: true }).catch(() => undefined);
      throw error;
    }
  }

  const existingMetaRaw = await NodeFS.readFile(paths.metaPath, "utf8").catch(() => null);
  const existingMeta = existingMetaRaw
    ? (JSON.parse(existingMetaRaw) as Partial<MeshMediaDescriptor>)
    : null;
  const safeFileName = sanitizeFileName(input.fileName) ?? existingMeta?.fileName;
  const safeSource =
    (typeof input.source === "string" && input.source.trim().slice(0, 128)) ||
    existingMeta?.source ||
    undefined;
  const descriptor: MeshMediaDescriptor = {
    mediaId,
    ownerEnvironmentId: existingMeta?.ownerEnvironmentId ?? input.ownerEnvironmentId,
    mimeType: detectedMime,
    byteLength: input.bytes.byteLength,
    ...(safeFileName ? { fileName: safeFileName } : {}),
    ...(safeSource ? { source: safeSource } : {}),
    createdAt: typeof existingMeta?.createdAt === "number" ? existingMeta.createdAt : Date.now(),
  };

  const tmpMeta = NodePath.join(
    paths.tmpDir,
    `${hex}.meta.${process.pid}.${Date.now()}.${NodeCrypto.randomBytes(4).toString("hex")}.tmp`,
  );
  try {
    await NodeFS.writeFile(tmpMeta, JSON.stringify(descriptor, null, 2), "utf8");
    for (let attempt = 0; attempt < 8; attempt += 1) {
      try {
        await NodeFS.rename(tmpMeta, paths.metaPath);
        break;
      } catch (err) {
        const code = (err as NodeJS.ErrnoException)?.code;
        if ((code === "EPERM" || code === "EBUSY" || code === "EACCES") && attempt < 7) {
          await new Promise((resolve) => setTimeout(resolve, 10 * (attempt + 1)));
          continue;
        }
        throw err;
      }
    }
  } catch (error) {
    await NodeFS.rm(tmpMeta, { force: true }).catch(() => undefined);
    throw error;
  }

  return {
    descriptor,
    blobPath: paths.blobPath,
    url: formatMeshMediaRef({
      mediaId: descriptor.mediaId,
      ownerEnvironmentId: descriptor.ownerEnvironmentId,
    }),
    deduplicated,
  };
}

export async function ingestMeshMediaBase64(input: {
  readonly base64: string;
  readonly ownerEnvironmentId: EnvironmentId;
  readonly declaredMimeType?: string | null;
  readonly declaredSha256?: string | null;
  readonly fileName?: string | null;
  readonly source?: string | null;
  readonly rootDir?: string;
  readonly maxBytes?: number;
}): Promise<IngestMeshMediaResult> {
  const cleaned = input.base64.trim().replace(/^data:[^;]+;base64,/i, "");
  if (!cleaned) {
    throw new MeshMediaError("empty_payload", "Base64 media payload cannot be empty.");
  }
  const bytes = Buffer.from(cleaned, "base64");
  return ingestMeshMediaBuffer({
    bytes,
    ownerEnvironmentId: input.ownerEnvironmentId,
    ...(input.declaredMimeType === undefined ? {} : { declaredMimeType: input.declaredMimeType }),
    ...(input.declaredSha256 === undefined ? {} : { declaredSha256: input.declaredSha256 }),
    ...(input.fileName === undefined ? {} : { fileName: input.fileName }),
    ...(input.source === undefined ? {} : { source: input.source }),
    ...(input.rootDir === undefined ? {} : { rootDir: input.rootDir }),
    ...(input.maxBytes === undefined ? {} : { maxBytes: input.maxBytes }),
  });
}

export async function ingestMeshMediaFile(input: {
  readonly filePath: string;
  readonly ownerEnvironmentId: EnvironmentId;
  readonly source?: string | null;
  readonly rootDir?: string;
  readonly maxBytes?: number;
  readonly signal?: AbortSignal;
}): Promise<IngestMeshMediaResult> {
  if (input.signal?.aborted) {
    throw input.signal.reason instanceof Error ? input.signal.reason : new Error("Aborted");
  }
  const stat = await NodeFS.stat(input.filePath).catch(() => null);
  if (!stat?.isFile()) {
    throw new MeshMediaError(
      "invalid_file",
      `Media file not found or not a regular file: ${input.filePath}`,
    );
  }
  const limit = input.maxBytes ?? maxMediaBytes;
  if (stat.size === 0) {
    throw new MeshMediaError("empty_payload", `Media file is empty: ${input.filePath}`);
  }
  if (stat.size > limit) {
    throw new MeshMediaError(
      "payload_too_large",
      `Media file exceeds limit (${stat.size} > ${limit} bytes): ${input.filePath}`,
    );
  }
  const bytes = await NodeFS.readFile(
    input.filePath,
    input.signal ? { signal: input.signal } : undefined,
  );
  return ingestMeshMediaBuffer({
    bytes,
    ownerEnvironmentId: input.ownerEnvironmentId,
    fileName: NodePath.basename(input.filePath),
    ...(input.source === undefined ? {} : { source: input.source }),
    ...(input.rootDir === undefined ? {} : { rootDir: input.rootDir }),
    maxBytes: limit,
  });
}

export interface StoredMeshMedia {
  readonly descriptor: MeshMediaDescriptor;
  readonly blobPath: string;
  readonly etag: string;
}

export async function readMeshMedia(
  rawMediaId: string,
  options?: {
    readonly rootDir?: string;
    readonly expectedOwnerEnvironmentId?: EnvironmentId;
  },
): Promise<StoredMeshMedia | null> {
  if (!isMeshMediaId(rawMediaId)) {
    throw new MeshMediaError("invalid_media_id", `Invalid MeshMediaId: ${rawMediaId}`);
  }
  const root = requireMediaRoot(options?.rootDir);
  const paths = resolveMediaPaths(root, rawMediaId);
  const [blobStat, metaRaw] = await Promise.all([
    NodeFS.stat(paths.blobPath).catch(() => null),
    NodeFS.readFile(paths.metaPath, "utf8").catch(() => null),
  ]);
  if (!blobStat?.isFile() || metaRaw === null) {
    return null;
  }
  const descriptor = JSON.parse(metaRaw) as MeshMediaDescriptor;
  if (descriptor.mediaId !== rawMediaId || blobStat.size !== descriptor.byteLength) {
    return null;
  }
  if (
    options?.expectedOwnerEnvironmentId !== undefined &&
    descriptor.ownerEnvironmentId !== options.expectedOwnerEnvironmentId
  ) {
    return null;
  }
  return {
    descriptor,
    blobPath: paths.blobPath,
    etag: `"${rawMediaId}"`,
  };
}

export async function readMeshMediaBytes(
  rawMediaId: string,
  options?: {
    readonly rootDir?: string;
    readonly expectedOwnerEnvironmentId?: EnvironmentId;
    readonly signal?: AbortSignal;
  },
): Promise<{ readonly stored: StoredMeshMedia; readonly bytes: Uint8Array } | null> {
  if (options?.signal?.aborted) {
    throw options.signal.reason instanceof Error ? options.signal.reason : new Error("Aborted");
  }
  const stored = await readMeshMedia(rawMediaId, {
    ...(options?.rootDir === undefined ? {} : { rootDir: options.rootDir }),
    ...(options?.expectedOwnerEnvironmentId === undefined
      ? {}
      : { expectedOwnerEnvironmentId: options.expectedOwnerEnvironmentId }),
  });
  if (!stored) return null;
  const bytes = await NodeFS.readFile(
    stored.blobPath,
    options?.signal ? { signal: options.signal } : undefined,
  );
  return { stored, bytes: new Uint8Array(bytes) };
}

// ---------------------------------------------------------------------------
// Observed media registry (tracks images explicitly read via view_image on a
// node so Markdown references to /tmp/... or relative paths can be rewritten
// cleanly to node-equal /api/mesh/media/<mediaId>?owner=<envId> URLs).
// ---------------------------------------------------------------------------

export interface ObservedMeshMediaEntry {
  readonly scopeKey: string;
  readonly normalizedPath: string;
  readonly baseName: string;
  readonly mediaId: MeshMediaId;
  readonly ownerEnvironmentId: EnvironmentId;
  readonly url: string;
  readonly observedAt: number;
}

const observedByScope = new Map<string, Array<ObservedMeshMediaEntry>>();
const MAX_SCOPES = 200;
const MAX_ENTRIES_PER_SCOPE = 64;

export function normalizeObservedMediaPath(rawPath: string): string {
  const cleaned = rawPath
    .trim()
    .replace(/^file:\/\//i, "")
    .replace(/\\/g, "/");
  return cleaned.replace(/\/+/g, "/").replace(/\/$/, "").toLowerCase();
}

export function recordObservedMeshMedia(input: {
  readonly scopeKey: string;
  readonly filePath: string;
  readonly mediaId: MeshMediaId;
  readonly ownerEnvironmentId: EnvironmentId;
}): ObservedMeshMediaEntry {
  const normalizedPath = normalizeObservedMediaPath(input.filePath);
  const baseName = NodePath.basename(normalizedPath);
  const entry: ObservedMeshMediaEntry = {
    scopeKey: input.scopeKey,
    normalizedPath,
    baseName,
    mediaId: input.mediaId,
    ownerEnvironmentId: input.ownerEnvironmentId,
    url: formatMeshMediaRef({
      mediaId: input.mediaId,
      ownerEnvironmentId: input.ownerEnvironmentId,
    }),
    observedAt: Date.now(),
  };
  let list = observedByScope.get(input.scopeKey);
  if (!list) {
    if (observedByScope.size >= MAX_SCOPES) {
      const oldestKey = observedByScope.keys().next().value;
      if (oldestKey !== undefined) observedByScope.delete(oldestKey);
    }
    list = [];
    observedByScope.set(input.scopeKey, list);
  }
  const existingIdx = list.findIndex(
    (item) =>
      item.ownerEnvironmentId === input.ownerEnvironmentId &&
      item.normalizedPath === normalizedPath,
  );
  if (existingIdx >= 0) {
    list[existingIdx] = entry;
  } else {
    list.push(entry);
    if (list.length > MAX_ENTRIES_PER_SCOPE) list.shift();
  }
  return entry;
}

export function listObservedMeshMedia(scopeKey: string): ReadonlyArray<ObservedMeshMediaEntry> {
  return observedByScope.get(scopeKey) ?? [];
}

export type ObservedMeshMediaResolution =
  | { readonly status: "matched"; readonly entry: ObservedMeshMediaEntry }
  | { readonly status: "ambiguous"; readonly candidates: ReadonlyArray<ObservedMeshMediaEntry> }
  | { readonly status: "not_found" };

function resolveSingleObservedCandidate(
  candidates: ReadonlyArray<ObservedMeshMediaEntry> | undefined,
): ObservedMeshMediaResolution | null {
  if (!candidates || candidates.length === 0) return null;
  if (candidates.length === 1) {
    return { status: "matched", entry: candidates[0]! };
  }
  const first = candidates[0]!;
  const allSame = candidates.every(
    (candidate) =>
      candidate.mediaId === first.mediaId &&
      candidate.ownerEnvironmentId === first.ownerEnvironmentId,
  );
  return allSame ? { status: "matched", entry: first } : { status: "ambiguous", candidates };
}

export function resolveObservedMeshMedia(input: {
  readonly scopeKey: string;
  readonly filePath: string;
  readonly ownerEnvironmentId?: EnvironmentId;
  readonly cwd?: string | null;
}): ObservedMeshMediaResolution {
  const rawEntries = listObservedMeshMedia(input.scopeKey);
  const entries =
    input.ownerEnvironmentId === undefined
      ? rawEntries
      : rawEntries.filter((entry) => entry.ownerEnvironmentId === input.ownerEnvironmentId);
  if (entries.length === 0) {
    return { status: "not_found" };
  }
  const trimmed = input.filePath.trim();
  if (!trimmed) return { status: "not_found" };
  const normalized = normalizeObservedMediaPath(trimmed);
  const direct = resolveSingleObservedCandidate(
    entries.filter((entry) => entry.normalizedPath === normalized),
  );
  if (direct) return direct;
  if (input.cwd && !trimmed.startsWith("/") && !/^[a-zA-Z]:[\\/]/.test(trimmed)) {
    const joined = normalizeObservedMediaPath(
      NodePath.posix.join(input.cwd.replace(/\\/g, "/"), trimmed),
    );
    const fromCwd = resolveSingleObservedCandidate(
      entries.filter((entry) => entry.normalizedPath === joined),
    );
    if (fromCwd) return fromCwd;
  }
  const base = NodePath.basename(normalized);
  const byBase = resolveSingleObservedCandidate(entries.filter((entry) => entry.baseName === base));
  return byBase ?? { status: "not_found" };
}

export function resetObservedMeshMediaForTests(): void {
  observedByScope.clear();
}

/**
 * Rewrites Markdown image links (`![alt](path)` or `![alt](<path> "title")`) that match
 * an image explicitly observed/ingested in `entries` (by exact normalized path, cwd-resolved
 * relative path, or unambiguous unique basename) into canonical `/api/mesh/media/<id>?owner=<env>` refs.
 * Never rewrites arbitrary unverified paths or external http(s) URLs.
 */
export function rewriteObservedMediaMarkdown(
  markdown: string,
  entries: ReadonlyArray<ObservedMeshMediaEntry>,
  options?: {
    readonly cwd?: string | null;
    readonly ownerEnvironmentId?: EnvironmentId;
  },
): string {
  if (!markdown || entries.length === 0) return markdown;
  const scopedEntries =
    options?.ownerEnvironmentId === undefined
      ? entries
      : entries.filter((entry) => entry.ownerEnvironmentId === options.ownerEnvironmentId);
  if (scopedEntries.length === 0) return markdown;
  const byPath = new Map<string, Array<ObservedMeshMediaEntry>>();
  const byBaseName = new Map<string, Array<ObservedMeshMediaEntry>>();
  for (const entry of scopedEntries) {
    const pathBucket = byPath.get(entry.normalizedPath) ?? [];
    pathBucket.push(entry);
    byPath.set(entry.normalizedPath, pathBucket);
    const baseBucket = byBaseName.get(entry.baseName) ?? [];
    baseBucket.push(entry);
    byBaseName.set(entry.baseName, baseBucket);
  }

  const resolveTarget = (rawDest: string): ObservedMeshMediaEntry | null => {
    const unwrapped =
      rawDest.startsWith("<") && rawDest.endsWith(">")
        ? rawDest.slice(1, -1).trim()
        : rawDest.trim();
    if (
      !unwrapped ||
      /^(?:https?:|data:|blob:|\/api\/mesh\/media\/|t3-mesh-media:\/\/)/i.test(unwrapped)
    ) {
      return null;
    }
    const normalized = normalizeObservedMediaPath(unwrapped);
    const direct = resolveSingleObservedCandidate(byPath.get(normalized));
    if (direct) return direct.status === "matched" ? direct.entry : null;
    if (options?.cwd && !unwrapped.startsWith("/") && !/^[a-zA-Z]:[\\/]/.test(unwrapped)) {
      const joined = normalizeObservedMediaPath(
        NodePath.posix.join(options.cwd.replace(/\\/g, "/"), unwrapped),
      );
      const fromCwd = resolveSingleObservedCandidate(byPath.get(joined));
      if (fromCwd) return fromCwd.status === "matched" ? fromCwd.entry : null;
    }
    // Unambiguous basename match (e.g., `![fig2_v2.png](fig2_v2.png)` after viewing `/tmp/.../fig2_v2.png`)
    const base = NodePath.basename(normalized);
    const byBase = resolveSingleObservedCandidate(byBaseName.get(base));
    if (byBase) {
      return byBase.status === "matched" ? byBase.entry : null;
    }
    return null;
  };

  // Structure-aware Markdown image scanner: skips fenced code blocks (``` / ~~~),
  // inline code spans (`...`), and backslash-escaped \![...](...) while supporting
  // angle-bracket destinations, spaces, balanced parentheses, and optional titles.
  let out = "";
  let cursor = 0;
  let atLineStart = true;
  let fenceChar: string | null = null;
  let fenceLen = 0;
  let fenceQuoteDepth = 0;
  while (cursor < markdown.length) {
    // Handle fenced code blocks at line starts (including blockquote prefixes like `> ~~~`)
    if (atLineStart) {
      let lead = cursor;
      let quoteDepth = 0;
      while (lead < markdown.length) {
        let sp = 0;
        while (lead + sp < markdown.length && sp < 3 && markdown[lead + sp] === " ") sp += 1;
        if (markdown[lead + sp] === ">") {
          quoteDepth += 1;
          lead += sp + 1;
          if (markdown[lead] === " ") lead += 1;
          continue;
        }
        lead += sp;
        break;
      }
      if (fenceChar !== null && quoteDepth < fenceQuoteDepth) {
        fenceChar = null;
        fenceLen = 0;
        fenceQuoteDepth = 0;
      }
      const ch = markdown[lead];
      if (ch === "`" || ch === "~") {
        let run = lead;
        while (run < markdown.length && markdown[run] === ch) run += 1;
        const runLen = run - lead;
        if (runLen >= 3) {
          const lineEnd = markdown.indexOf("\n", run);
          const sliceEnd = lineEnd < 0 ? markdown.length : lineEnd + 1;
          if (fenceChar === null) {
            fenceChar = ch;
            fenceLen = runLen;
            fenceQuoteDepth = quoteDepth;
          } else if (
            fenceChar === ch &&
            runLen >= fenceLen &&
            quoteDepth === fenceQuoteDepth &&
            markdown.slice(run, lineEnd < 0 ? markdown.length : lineEnd).trim() === ""
          ) {
            fenceChar = null;
            fenceLen = 0;
            fenceQuoteDepth = 0;
          }
          out += markdown.slice(cursor, sliceEnd);
          cursor = sliceEnd;
          atLineStart = true;
          continue;
        }
      }
      if (fenceChar !== null) {
        const lineEnd = markdown.indexOf("\n", cursor);
        const sliceEnd = lineEnd < 0 ? markdown.length : lineEnd + 1;
        out += markdown.slice(cursor, sliceEnd);
        cursor = sliceEnd;
        atLineStart = true;
        continue;
      }
    }

    const cur = markdown[cursor]!;
    if (cur === "\n") {
      out += cur;
      cursor += 1;
      atLineStart = true;
      continue;
    }
    atLineStart = false;

    // Preserve HTML comments <!-- ... -->
    if (cur === "<" && markdown.startsWith("<!--", cursor)) {
      const commentEnd = markdown.indexOf("-->", cursor + 4);
      if (commentEnd >= 0) {
        const nextPos = commentEnd + 3;
        out += markdown.slice(cursor, nextPos);
        atLineStart = markdown[nextPos - 1] === "\n";
        cursor = nextPos;
        continue;
      }
      out += markdown.slice(cursor);
      break;
    }

    // Preserve backslash-escaped characters (e.g., \![alt](path) or \\)
    if (cur === "\\" && cursor + 1 < markdown.length) {
      if (markdown[cursor + 1] === "\n") {
        out += markdown.slice(cursor, cursor + 2);
        cursor += 2;
        atLineStart = true;
        continue;
      }
      if (markdown[cursor + 1] === "\r" && markdown[cursor + 2] === "\n") {
        out += markdown.slice(cursor, cursor + 3);
        cursor += 3;
        atLineStart = true;
        continue;
      }
      out += markdown.slice(cursor, cursor + 2);
      cursor += 2;
      continue;
    }

    // Preserve inline code spans (`...`, ``...``, etc.)
    if (cur === "`") {
      let runEnd = cursor;
      while (runEnd < markdown.length && markdown[runEnd] === "`") runEnd += 1;
      const ticks = markdown.slice(cursor, runEnd);
      let closeIdx = markdown.indexOf(ticks, runEnd);
      while (
        closeIdx >= 0 &&
        (markdown[closeIdx - 1] === "`" || markdown[closeIdx + ticks.length] === "`")
      ) {
        closeIdx = markdown.indexOf(ticks, closeIdx + 1);
      }
      if (closeIdx >= 0) {
        const spanEnd = closeIdx + ticks.length;
        out += markdown.slice(cursor, spanEnd);
        atLineStart = markdown[spanEnd - 1] === "\n";
        cursor = spanEnd;
        continue;
      }
      out += ticks;
      cursor = runEnd;
      continue;
    }

    if (cur !== "!" || markdown[cursor + 1] !== "[") {
      out += cur;
      cursor += 1;
      continue;
    }

    const start = cursor;
    const altClose = markdown.indexOf("](", start + 2);
    if (altClose < 0) {
      out += markdown.slice(start);
      break;
    }
    const alt = markdown.slice(start + 2, altClose);
    if (alt.includes("\n")) {
      out += "![";
      cursor = start + 2;
      continue;
    }
    let i = altClose + 2;
    let depth = 1;
    let inAngle = false;
    let inQuote: string | null = null;
    while (i < markdown.length && depth > 0) {
      const ch = markdown[i]!;
      if (ch === "\\" && i + 1 < markdown.length) {
        i += 2;
        continue;
      }
      if (inQuote) {
        if (ch === inQuote) inQuote = null;
      } else if (inAngle) {
        if (ch === ">") inAngle = false;
      } else {
        if (ch === "<") inAngle = true;
        else if (ch === '"' || ch === "'") inQuote = ch;
        else if (ch === "(") depth += 1;
        else if (ch === ")") depth -= 1;
      }
      if (depth > 0) i += 1;
    }
    if (depth !== 0) {
      out += markdown.slice(start, altClose + 2);
      cursor = altClose + 2;
      continue;
    }
    const inner = markdown.slice(altClose + 2, i);
    const trimmed = inner.trim();
    let rawDest = trimmed;
    let titlePart = "";
    if (trimmed.startsWith("<")) {
      const gt = trimmed.indexOf(">");
      if (gt > 0) {
        rawDest = trimmed.slice(0, gt + 1);
        titlePart = trimmed.slice(gt + 1);
      }
    } else {
      const titleMatch = /^(.*?)(\s+(?:"[^"]*"|'[^']*'))\s*$/.exec(trimmed);
      if (titleMatch) {
        rawDest = titleMatch[1]!.trim();
        titlePart = titleMatch[2]!;
      }
    }
    const matched = resolveTarget(rawDest);
    out += matched ? `![${alt}](${matched.url}${titlePart})` : markdown.slice(start, i + 1);
    cursor = i + 1;
  }
  return out;
}
