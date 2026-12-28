const maxMediaSize = 100 * 1024 * 1024;
const maxConcurrentDownloads = 2;
const defaultReadIdleTimeoutMs = 30_000;
const defaultMaxNoProgressRetries = 6;
const defaultMaxTotalAttempts = 10;
const defaultBaseRetryDelayMs = 500;
const defaultMaxRetryDelayMs = 30_000;

const expiredStatusCodes = new Set([401, 403, 404, 410]);
const retryableStatusCodes = new Set([408, 425, 429]);
const transientErrorCodes = new Set([
  "ECONNRESET", "ETIMEDOUT", "EPIPE", "ECONNABORTED", "ENETRESET", "EHOSTUNREACH", "ENETUNREACH", "EAI_AGAIN",
  "UND_ERR_SOCKET", "UND_ERR_CONNECT_TIMEOUT", "UND_ERR_BODY_TIMEOUT", "UND_ERR_HEADERS_TIMEOUT",
  "ERR_STREAM_PREMATURE_CLOSE", "ECONNREFUSED",
]);

export const refreshableDownloadErrorCodes = new Set([
  "MEDIA_ASSET_URL_EXPIRED",
  "MEDIA_ASSET_DOWNLOAD_FAILED",
  "MEDIA_ASSET_EMPTY",
  "MEDIA_ASSET_TRUNCATED",
  "MEDIA_ASSET_RANGE_ERROR",
  "MEDIA_ASSET_LENGTH_ERROR",
  "MEDIA_ASSET_TIMEOUT",
]);

export type DownloadErrorCode =
  | "MEDIA_ASSET_URL_EXPIRED"
  | "MEDIA_ASSET_DOWNLOAD_FAILED"
  | "MEDIA_ASSET_EMPTY"
  | "MEDIA_ASSET_TRUNCATED"
  | "MEDIA_ASSET_RANGE_ERROR"
  | "MEDIA_ASSET_LENGTH_ERROR"
  | "MEDIA_ASSET_TIMEOUT";

export type DownloadSemaphore = {
  acquire(signal?: AbortSignal): Promise<() => void>;
};

export type DownloadMediaAssetOptions = {
  signal?: AbortSignal;
  maxBytes?: number;
  readIdleTimeoutMs?: number;
  maxNoProgressRetries?: number;
  maxTotalAttempts?: number;
  baseRetryDelayMs?: number;
  maxRetryDelayMs?: number;
  fetchImpl?: typeof fetch;
  semaphore?: DownloadSemaphore;
};

type DownloadError = Error & {
  code?: DownloadErrorCode;
  status?: number;
  retryable?: boolean;
  nonRetryable?: boolean;
  resetState?: boolean;
  retryAfterMs?: number;
};

type ContentRangeInfo = {
  start: number;
  end: number;
  total: number;
};

type ByteStreamReader = {
  read(): Promise<{ done: boolean; value?: Uint8Array }>;
  cancel(reason?: unknown): Promise<void>;
};

export function createDownloadSemaphore(limit = maxConcurrentDownloads): DownloadSemaphore {
  let active = 0;
  const waiters: Array<{ grant: () => void; cleanup: () => void }> = [];

  const release = () => {
    active = Math.max(0, active - 1);
    while (waiters.length > 0 && active < limit) {
      const next = waiters.shift()!;
      next.cleanup();
      active += 1;
      next.grant();
    }
  };

  return {
    acquire(signal?: AbortSignal) {
      if (signal?.aborted) return Promise.reject(abortReason(signal));
      if (active < limit) {
        active += 1;
        let released = false;
        return Promise.resolve(() => {
          if (released) return;
          released = true;
          release();
        });
      }
      return new Promise<() => void>((resolve, reject) => {
        let settled = false;
        const onAbort = () => {
          if (settled) return;
          settled = true;
          const index = waiters.indexOf(waiter);
          if (index >= 0) waiters.splice(index, 1);
          reject(abortReason(signal!));
        };
        const cleanup = () => {
          signal?.removeEventListener("abort", onAbort);
        };
        const waiter = {
          cleanup,
          grant: () => {
            if (settled) {
              release();
              return;
            }
            settled = true;
            let released = false;
            resolve(() => {
              if (released) return;
              released = true;
              release();
            });
          },
        };
        signal?.addEventListener("abort", onAbort, { once: true });
        waiters.push(waiter);
      });
    },
  };
}

const globalDownloadSemaphore = createDownloadSemaphore(maxConcurrentDownloads);

function abortReason(signal: AbortSignal) {
  if (signal.reason instanceof Error) return signal.reason;
  const error = new Error(typeof signal.reason === "string" && signal.reason ? signal.reason : "下载已取消");
  error.name = "AbortError";
  return error;
}

function downloadError(
  message: string,
  code: DownloadErrorCode,
  extra?: Partial<Pick<DownloadError, "retryable" | "nonRetryable" | "resetState" | "retryAfterMs" | "status">>,
): DownloadError {
  return Object.assign(new Error(message), { code, ...extra });
}

function invalidDownload(message: string): never {
  throw Object.assign(new Error(message), { status: 400, nonRetryable: true });
}

function parseContentLength(header: string | null): number | undefined | null {
  if (header === null) return undefined;
  const trimmed = header.trim();
  if (!trimmed) return undefined;
  if (!/^\d+$/.test(trimmed)) return null;
  const value = Number(trimmed);
  return Number.isSafeInteger(value) && value >= 0 ? value : null;
}

function parseContentRange(header: string | null): ContentRangeInfo | null {
  if (!header) return null;
  const match = /^bytes\s+(\d+)-(\d+)\/(\d+)$/i.exec(header.trim());
  if (!match) return null;
  const start = Number(match[1]);
  const end = Number(match[2]);
  const total = Number(match[3]);
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || !Number.isSafeInteger(total)) return null;
  if (total <= 0 || start < 0 || end < start || end >= total) return null;
  return { start, end, total };
}

function parseRetryAfterMs(header: string | null, maxDelayMs: number): number | undefined {
  if (!header) return undefined;
  const trimmed = header.trim();
  if (!trimmed) return undefined;
  if (/^\d+(\.\d+)?$/.test(trimmed)) {
    const seconds = Number(trimmed);
    if (!Number.isFinite(seconds) || seconds < 0) return undefined;
    return Math.min(maxDelayMs, Math.ceil(seconds * 1000));
  }
  const timestamp = Date.parse(trimmed);
  if (!Number.isFinite(timestamp)) return undefined;
  return Math.min(maxDelayMs, Math.max(0, timestamp - Date.now()));
}

function normalizeValidator(value: string | null): string | undefined {
  const trimmed = value?.trim();
  return trimmed ? trimmed : undefined;
}

function sleepAbortable(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(abortReason(signal));
  if (ms <= 0) return Promise.resolve();
  return new Promise<void>((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer);
      reject(abortReason(signal!));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

function isRetryableStatus(status: number) {
  return retryableStatusCodes.has(status) || (status >= 500 && status <= 599);
}

export function isRefreshableMediaDownloadError(cause: unknown, signal?: AbortSignal): boolean {
  if (signal?.aborted || !cause || typeof cause !== "object") return false;
  const current = cause as { code?: unknown; name?: unknown; status?: unknown; cause?: unknown };
  if (typeof current.code === "string" && refreshableDownloadErrorCodes.has(current.code)) return true;
  if (current.status === 400 || current.name === "AbortError") return false;
  if (current.name === "TimeoutError") return true;
  if (typeof current.code === "string" && transientErrorCodes.has(current.code)) return true;
  if (current.cause && typeof current.cause === "object") {
    const nested = current.cause as { code?: unknown; name?: unknown };
    if (nested.name === "TimeoutError") return true;
    if (typeof nested.code === "string" && transientErrorCodes.has(nested.code)) return true;
  }
  return false;
}

export async function downloadMediaAsset(url: string, options: DownloadMediaAssetOptions = {}) {
  if (!/^https?:\/\//i.test(url)) invalidDownload("生成结果必须使用 HTTP 或 HTTPS 地址");
  const {
    signal,
    maxBytes = maxMediaSize,
    readIdleTimeoutMs = defaultReadIdleTimeoutMs,
    maxNoProgressRetries = defaultMaxNoProgressRetries,
    maxTotalAttempts = defaultMaxTotalAttempts,
    baseRetryDelayMs = defaultBaseRetryDelayMs,
    maxRetryDelayMs = defaultMaxRetryDelayMs,
    fetchImpl = globalThis.fetch,
    semaphore = globalDownloadSemaphore,
  } = options;

  signal?.throwIfAborted();
  const release = await semaphore.acquire(signal);
  try {
    const chunks: Uint8Array[] = [];
    let received = 0;
    let expectedTotal: number | undefined;
    let validatorEtag: string | undefined;
    let validatorLastModified: string | undefined;
    let mimeType = "";
    let allowRange = true;
    let totalAttempts = 0;
    let noProgressRetries = 0;

    const resetState = () => {
      chunks.length = 0;
      received = 0;
      expectedTotal = undefined;
      validatorEtag = undefined;
      validatorLastModified = undefined;
      mimeType = "";
    };

    while (true) {
      signal?.throwIfAborted();
      totalAttempts += 1;
      const receivedBeforeAttempt = received;
      const requestedRange = received > 0 && allowRange;
      const headers: Record<string, string> = {};
      if (totalAttempts > 1) {
        headers.Connection = "close";
        headers["Cache-Control"] = "no-store";
      }
      if (requestedRange) headers.Range = `bytes=${received}-`;

      const attemptController = new AbortController();
      let idleTimedOut = false;
      let idleTimer: ReturnType<typeof setTimeout> | undefined;
      const clearIdleTimer = () => {
        if (idleTimer !== undefined) {
          clearTimeout(idleTimer);
          idleTimer = undefined;
        }
      };
      const armIdleTimer = () => {
        clearIdleTimer();
        idleTimer = setTimeout(() => {
          idleTimedOut = true;
          attemptController.abort(downloadError("下载生成结果超时", "MEDIA_ASSET_TIMEOUT", { retryable: true }));
        }, readIdleTimeoutMs);
      };
      const onExternalAbort = () => {
        clearIdleTimer();
        attemptController.abort(abortReason(signal!));
      };
      if (signal) {
        if (signal.aborted) onExternalAbort();
        else signal.addEventListener("abort", onExternalAbort, { once: true });
      }

      let reader: ByteStreamReader | undefined;
      let retryAfterMs: number | undefined;
      let attemptError: DownloadError | undefined;
      let didReset = false;

      try {
        armIdleTimer();
        const response = await fetchImpl(url, { headers, signal: attemptController.signal });
        clearIdleTimer();

        if (expiredStatusCodes.has(response.status)) {
          await response.body?.cancel().catch(() => {});
          throw downloadError(`下载生成结果失败（HTTP ${response.status}）`, "MEDIA_ASSET_URL_EXPIRED", { nonRetryable: true });
        }

        if (response.status === 416) {
          await response.body?.cancel().catch(() => {});
          if (requestedRange) {
            resetState();
            didReset = true;
            throw downloadError("下载续传区间无效（HTTP 416）", "MEDIA_ASSET_RANGE_ERROR", { retryable: true, resetState: true });
          }
          throw downloadError("下载生成结果失败（HTTP 416）", "MEDIA_ASSET_RANGE_ERROR", { nonRetryable: true });
        }

        if (isRetryableStatus(response.status)) {
          retryAfterMs = parseRetryAfterMs(response.headers.get("retry-after"), maxRetryDelayMs);
          await response.body?.cancel().catch(() => {});
          throw downloadError(`下载生成结果失败（HTTP ${response.status}）`, "MEDIA_ASSET_DOWNLOAD_FAILED", { retryable: true, retryAfterMs });
        }

        if (response.status !== 200 && response.status !== 206) {
          await response.body?.cancel().catch(() => {});
          throw downloadError(`下载生成结果失败（HTTP ${response.status}）`, "MEDIA_ASSET_DOWNLOAD_FAILED", { nonRetryable: true });
        }

        const contentLength = parseContentLength(response.headers.get("content-length"));
        if (contentLength === null) {
          await response.body?.cancel().catch(() => {});
          resetState();
          didReset = true;
          throw downloadError("下载响应长度无效", "MEDIA_ASSET_LENGTH_ERROR", { retryable: true, resetState: true });
        }

        const responseEtag = normalizeValidator(response.headers.get("etag"));
        const responseLastModified = normalizeValidator(response.headers.get("last-modified"));
        const acceptRanges = response.headers.get("accept-ranges")?.trim().toLowerCase();
        if (acceptRanges === "none") allowRange = false;

        let partExpectedLength: number | undefined;

        if (response.status === 206) {
          const contentRange = parseContentRange(response.headers.get("content-range"));
          if (!contentRange) {
            await response.body?.cancel().catch(() => {});
            resetState();
            didReset = true;
            throw downloadError("下载断点续传范围无效", "MEDIA_ASSET_RANGE_ERROR", { retryable: true, resetState: true });
          }
          if (contentRange.total > maxBytes) {
            await response.body?.cancel().catch(() => {});
            invalidDownload("生成文件不能超过 100 MB");
          }
          const rangeLength = contentRange.end - contentRange.start + 1;
          if (contentLength !== undefined && contentLength !== rangeLength) {
            await response.body?.cancel().catch(() => {});
            resetState();
            didReset = true;
            throw downloadError("下载续传分片长度与范围不一致", "MEDIA_ASSET_LENGTH_ERROR", { retryable: true, resetState: true });
          }
          if (requestedRange) {
            const etagMismatch = validatorEtag !== undefined && responseEtag !== validatorEtag;
            const lastModifiedMismatch = validatorLastModified !== undefined && (
              validatorEtag === undefined
                ? responseLastModified !== validatorLastModified
                : responseLastModified !== undefined && responseLastModified !== validatorLastModified
            );
            const totalMismatch = expectedTotal !== undefined && contentRange.total !== expectedTotal;
            if (contentRange.start !== received || totalMismatch || etagMismatch || lastModifiedMismatch) {
              await response.body?.cancel().catch(() => {});
              resetState();
              didReset = true;
              throw downloadError("下载对象发生变化或续传校验不一致", "MEDIA_ASSET_RANGE_ERROR", { retryable: true, resetState: true });
            }
          } else {
            if (contentRange.start !== 0) {
              await response.body?.cancel().catch(() => {});
              resetState();
              didReset = true;
              throw downloadError("未请求断点续传却返回非起始分片", "MEDIA_ASSET_RANGE_ERROR", { retryable: true, resetState: true });
            }
            resetState();
          }
          expectedTotal = contentRange.total;
          validatorEtag ??= responseEtag;
          validatorLastModified ??= responseLastModified;
          if (!mimeType) mimeType = response.headers.get("content-type") ?? "";
          partExpectedLength = rangeLength;
        } else {
          if (requestedRange) allowRange = false;
          if (received > 0) {
            // 服务端忽略 Range 返回完整 200，或非续传重取前已有旧前缀时，丢弃旧数据从头安全重收。
            resetState();
            didReset = true;
          }
          if (contentLength !== undefined && contentLength > maxBytes) {
            await response.body?.cancel().catch(() => {});
            invalidDownload("生成文件不能超过 100 MB");
          }
          if (contentLength === 0) {
            await response.body?.cancel().catch(() => {});
            resetState();
            didReset = true;
            throw downloadError("生成结果为空", "MEDIA_ASSET_EMPTY", { retryable: true, resetState: true });
          }
          expectedTotal = contentLength;
          validatorEtag = responseEtag;
          validatorLastModified = responseLastModified;
          mimeType = response.headers.get("content-type") ?? "";
          partExpectedLength = contentLength;
        }

        reader = response.body?.getReader();
        if (!reader) {
          resetState();
          didReset = true;
          throw downloadError("生成结果为空", "MEDIA_ASSET_EMPTY", { retryable: true, resetState: true });
        }

        let partReceived = 0;
        while (true) {
          signal?.throwIfAborted();
          armIdleTimer();
          const { done, value } = await reader.read();
          clearIdleTimer();
          if (done) break;
          if (!value || value.byteLength === 0) continue;
          const nextReceived = received + value.byteLength;
          const nextPartReceived = partReceived + value.byteLength;
          if (nextReceived > maxBytes) {
            await reader.cancel().catch(() => {});
            invalidDownload("生成文件不能超过 100 MB");
          }
          if (
            (partExpectedLength !== undefined && nextPartReceived > partExpectedLength)
            || (expectedTotal !== undefined && nextReceived > expectedTotal)
          ) {
            await reader.cancel().catch(() => {});
            resetState();
            didReset = true;
            throw downloadError("下载字节数超过声明长度", "MEDIA_ASSET_LENGTH_ERROR", { retryable: true, resetState: true });
          }
          chunks.push(value);
          received = nextReceived;
          partReceived = nextPartReceived;
        }

        if (received === 0) {
          resetState();
          didReset = true;
          throw downloadError("生成结果为空", "MEDIA_ASSET_EMPTY", { retryable: true, resetState: true });
        }

        if (expectedTotal !== undefined) {
          if (received === expectedTotal) {
            return { bytes: Buffer.concat(chunks, received), mimeType };
          }
          if (received > expectedTotal) {
            resetState();
            didReset = true;
            throw downloadError("下载结果长度与预期不一致", "MEDIA_ASSET_LENGTH_ERROR", { retryable: true, resetState: true });
          }
          throw downloadError("下载生成结果不完整（提前结束）", "MEDIA_ASSET_TRUNCATED", { retryable: true });
        }

        return { bytes: Buffer.concat(chunks, received), mimeType };
      } catch (cause) {
        clearIdleTimer();
        if (reader) await reader.cancel().catch(() => {});
        if (signal?.aborted) throw abortReason(signal);
        if (idleTimedOut) {
          attemptError = downloadError("下载生成结果超时", "MEDIA_ASSET_TIMEOUT", { retryable: true });
        } else {
          const error = cause instanceof Error ? cause as DownloadError : downloadError(String(cause), "MEDIA_ASSET_DOWNLOAD_FAILED", { retryable: true });
          if (error.nonRetryable === true) throw error;
          if (!error.code) error.code = "MEDIA_ASSET_DOWNLOAD_FAILED";
          attemptError = error;
          if (error.retryAfterMs !== undefined) retryAfterMs = error.retryAfterMs;
        }
      } finally {
        clearIdleTimer();
        signal?.removeEventListener("abort", onExternalAbort);
      }

      const madeProgress = !didReset && received > receivedBeforeAttempt;
      if (madeProgress) noProgressRetries = 0;
      else noProgressRetries += 1;

      if (totalAttempts >= maxTotalAttempts || noProgressRetries > maxNoProgressRetries) {
        throw attemptError ?? downloadError("下载生成结果失败", "MEDIA_ASSET_DOWNLOAD_FAILED");
      }

      const backoffMs = retryAfterMs ?? Math.min(
        maxRetryDelayMs,
        madeProgress ? baseRetryDelayMs : baseRetryDelayMs * (2 ** Math.min(noProgressRetries - 1, 6)),
      );
      await sleepAbortable(backoffMs, signal);
    }
  } finally {
    release();
  }
}
