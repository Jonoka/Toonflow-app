import { objectError, type StorageBackend, type StorageObject } from "./storage.ts";

/** 发给对象存储的一个请求；key 是对象在桶里的完整键，不给 key 表示对桶本身的请求（如列举）。 */
export type ObjectRequest = {
  method: "GET" | "HEAD" | "PUT" | "DELETE";
  key?: string;
  query?: Record<string, string>;
  headers?: Record<string, string>;
  body?: Uint8Array;
  signal?: AbortSignal;
};
/** 列举的一页；next 是接着列下一页要用的位置，没有更多时不给。 */
export type ObjectListPage = { objects: StorageObject[]; prefixes: string[]; next?: string };
export type ObjectStoreOptions = {
  /** 报错里的服务名称。 */
  label: string;
  /** 桶里的一个前缀，全部对象放在它下面；不填则直接放在桶的根下。 */
  prefix?: string;
  /** 按这家服务的要求拼出地址、签名并发出请求。 */
  send(request: ObjectRequest): Promise<Response>;
  /** 按这家服务的列举接口列一页；prefix 是桶里的完整前缀。 */
  listPage(prefix: string, delimited: boolean, maxKeys: number, next?: string): Promise<ObjectListPage>;
  /** 只允许新建时随写入带上的请求头（这家服务的“禁止覆盖”），对象已存在时服务返回 409 或 412。 */
  exclusiveHeaders: Record<string, string>;
  /** 网络或断流重试时的退避基数（毫秒），默认 150ms。 */
  retryDelayMs?: number;
};

const maxReadAttempts = 5;
const maxStreamConsecutiveFailures = 6;
const defaultRetryDelayMs = 150;
const retryableHttpStatuses = new Set([408, 425, 429]);

type ContentRange = {
  start: number;
  end: number;
  total: number;
};

type ByteStreamReadResult = {
  done: boolean;
  value?: Uint8Array;
};

type ByteStreamReader = {
  read(): Promise<ByteStreamReadResult>;
  cancel(reason?: unknown): Promise<void>;
};

/** 按 RFC 3986 编码：只留字母、数字和 -_.~，其余字节（含中文的 UTF-8 字节）写成大写的 %XX；keepSlash 时保留 /（用于路径）。 */
export function percentEncode(text: string, keepSlash = false) {
  const encoded = encodeURIComponent(text).replace(/[!'()*]/g, char => `%${char.charCodeAt(0).toString(16).toUpperCase()}`);
  return keepSlash ? encoded.replace(/%2F/g, "/") : encoded;
}

/** 把失败的响应变成带说明的错误：响应体是 XML 时带上其中的 Code 与 Message，读不到时只报状态码。 */
export async function objectStoreError(label: string, response: Response): Promise<never> {
  const body = await response.text().catch(() => "");
  const detail = ["Code", "Message"].map(tag => xmlElements(body, tag)[0]).filter(Boolean).map(value => decodeXml(value!.trim())).join(" ");
  throw new Error(`${label}请求失败：${response.status}${detail ? ` ${detail}` : ""}`);
}

const entities: Record<string, string> = { amp: "&", lt: "<", gt: ">", quot: "\"", apos: "'" };
/** 还原 XML 里的字符实体。 */
export function decodeXml(text: string) {
  return text.replace(/&(#x[0-9a-f]+|#\d+|amp|lt|gt|quot|apos);/gi, (_, name: string) => name[0] !== "#" ? entities[name.toLowerCase()]!
    : String.fromCodePoint(name[1]!.toLowerCase() === "x" ? parseInt(name.slice(2), 16) : Number(name.slice(1))));
}
/** 取出所有名为 tag 的元素的内容（原样，不还原实体）；自闭合的空元素不算。 */
export function xmlElements(xml: string, tag: string) {
  return [...xml.matchAll(new RegExp(`<${tag}(?:\\s[^>]*)?>([\\s\\S]*?)</${tag}>`, "g"))].map(match => match[1]!);
}

function parseContentLength(header: string | null): number | undefined {
  if (!header) return undefined;
  const trimmed = header.trim();
  if (!/^\d+$/.test(trimmed)) return undefined;
  const value = Number(trimmed);
  return Number.isSafeInteger(value) && value >= 0 ? value : undefined;
}

function parseContentRange(header: string | null): ContentRange | undefined {
  if (!header) return undefined;
  const match = /^bytes\s+(\d+)-(\d+)\/(\d+)$/i.exec(header.trim());
  if (!match) return undefined;
  const start = Number(match[1]);
  const end = Number(match[2]);
  const total = Number(match[3]);
  if (!Number.isSafeInteger(start) || !Number.isSafeInteger(end) || !Number.isSafeInteger(total)) return undefined;
  if (total <= 0 || start < 0 || end < start || end >= total) return undefined;
  return { start, end, total };
}

function parseUnsatisfiedRangeTotal(header: string | null): number | undefined {
  if (!header) return undefined;
  const match = /^bytes\s+\*\/(\d+)$/i.exec(header.trim());
  if (!match) return undefined;
  const total = Number(match[1]);
  return Number.isSafeInteger(total) && total >= 0 ? total : undefined;
}

function normalizeValidator(header: string | null): string | undefined {
  const trimmed = header?.trim();
  return trimmed ? trimmed : undefined;
}

function isRetryableStatus(status: number) {
  return retryableHttpStatuses.has(status) || (status >= 500 && status <= 599);
}

function nonRetryableError(error: Error): Error & { nonRetryable: true } {
  return Object.assign(error, { nonRetryable: true as const });
}

function isNonRetryableError(cause: unknown): boolean {
  if (!cause || typeof cause !== "object") return false;
  const entry = cause as { code?: unknown; nonRetryable?: unknown };
  return entry.code === "ENOENT" || entry.nonRetryable === true;
}

function sleepAbortable(ms: number, signal?: AbortSignal): Promise<void> {
  if (signal?.aborted) return Promise.reject(signal.reason ?? new Error("操作已取消"));
  if (ms <= 0) return Promise.resolve();
  return new Promise<void>((resolve, reject) => {
    const onAbort = () => {
      clearTimeout(timer);
      reject(signal?.reason ?? new Error("操作已取消"));
    };
    const timer = setTimeout(() => {
      signal?.removeEventListener("abort", onAbort);
      resolve();
    }, ms);
    signal?.addEventListener("abort", onAbort, { once: true });
  });
}

async function readResponseBytes(response: Response, expectedLength?: number): Promise<Uint8Array> {
  const reader = response.body?.getReader();
  if (!reader) {
    if (expectedLength !== undefined && expectedLength > 0) throw new Error("对象存储响应提前结束");
    return new Uint8Array();
  }
  const chunks: Uint8Array[] = [];
  let size = 0;
  try {
    while (true) {
      const { done, value } = await reader.read();
      if (done) break;
      if (!value || value.byteLength === 0) continue;
      chunks.push(value);
      size += value.byteLength;
    }
  } finally {
    await reader.cancel().catch(() => {});
  }
  if (expectedLength !== undefined && size < expectedLength) {
    throw new Error(`对象存储读取不完整（收到 ${size}/${expectedLength} 字节）`);
  }
  if (chunks.length === 0) return new Uint8Array();
  if (chunks.length === 1) return chunks[0]!;
  const result = new Uint8Array(size);
  let offset = 0;
  for (const chunk of chunks) {
    result.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return result;
}

/**
 * 对象存储后端：在“发出签名请求”和“列一页”这两件按服务各不相同的事之上，实现文件存储要的六个操作。
 * 不认识任何一家云，地址、签名、列举接口都由调用方按那家服务的文档提供。
 */
export function createObjectStore(options: ObjectStoreOptions): StorageBackend {
  const base = options.prefix ? `${options.prefix.replace(/^\/+|\/+$/g, "")}/` : "";
  const retryDelayMs = options.retryDelayMs ?? defaultRetryDelayMs;
  const failed = (response: Response) => objectStoreError(options.label, response);

  async function head(key: string) {
    const response = await options.send({ method: "HEAD", key: base + key });
    if (response.status === 404) return undefined;
    if (!response.ok) return failed(response);
    return { key, size: Number(response.headers.get("content-length") ?? 0), modifiedAt: Date.parse(response.headers.get("last-modified") ?? "") || 0 };
  }

  async function open(key: string, range?: { start: number; end?: number }, closeConnection = false, signal?: AbortSignal) {
    const headers: Record<string, string> = {};
    if (range) headers.Range = `bytes=${range.start}-${range.end === undefined ? "" : range.end - 1}`;
    if (closeConnection) headers.Connection = "close";
    const response = await options.send({
      method: "GET",
      key: base + key,
      headers: Object.keys(headers).length ? headers : undefined,
      signal,
    });
    if (response.status === 404) {
      await response.body?.cancel().catch(() => {});
      throw objectError("ENOENT", key);
    }
    if (!response.ok) {
      if (isRetryableStatus(response.status)) {
        const status = response.status;
        await response.body?.cancel().catch(() => {});
        throw new Error(`${options.label}请求失败：${status}`);
      }
      try {
        await failed(response);
      } catch (error) {
        throw nonRetryableError(error instanceof Error ? error : new Error(String(error)));
      }
    }
    return response;
  }

  return {
    head,
    async read(key, range) {
      if (range && range.end !== undefined && range.end <= range.start) return new Uint8Array();
      let lastError: unknown;
      for (let attempt = 1; attempt <= maxReadAttempts; attempt += 1) {
        try {
          const response = await open(key, range, attempt > 1);
          const contentLength = parseContentLength(response.headers.get("content-length"));
          if (range && response.status === 206) {
            const contentRange = parseContentRange(response.headers.get("content-range"));
            if (contentRange && contentRange.start !== range.start) {
              await response.body?.cancel().catch(() => {});
              throw new Error(`${options.label}返回了不匹配的字节范围`);
            }
            const expectedLength = contentRange
              ? contentRange.end - contentRange.start + 1
              : contentLength;
            const bytes = await readResponseBytes(response, expectedLength);
            if (range.end !== undefined) {
              const wanted = range.end - range.start;
              if (bytes.byteLength > wanted) return bytes.subarray(0, wanted);
            }
            return bytes;
          }
          const bytes = await readResponseBytes(response, contentLength);
          return range ? bytes.subarray(range.start, range.end) : bytes;
        } catch (cause) {
          if (isNonRetryableError(cause)) throw cause;
          lastError = cause;
          if (attempt >= maxReadAttempts) throw cause;
          await sleepAbortable(retryDelayMs * attempt);
        }
      }
      throw lastError;
    },
    stream(key, range) {
      // 同步返回一个流，请求到第一次读取时才发；按已交付游标断点续传，不重复交付字节。
      const initialStart = range?.start ?? 0;
      let targetEnd = range?.end;
      let cursor = initialStart;
      let knownTotal: number | undefined;
      let validatorEtag: string | undefined;
      let validatorLastModified: string | undefined;
      let openedCount = 0;
      let consecutiveFailures = 0;
      let cancelled = false;
      let activeController: AbortController | undefined;
      let activeReader: ByteStreamReader | undefined;
      let activeSkip = 0;
      let activeExpectedEnd: number | undefined;

      const closeActive = async () => {
        const reader = activeReader;
        const controller = activeController;
        activeReader = undefined;
        activeController = undefined;
        if (controller && !controller.signal.aborted) controller.abort();
        if (reader) await reader.cancel().catch(() => {});
      };

      const clampUpperBound = (total: number) => {
        if (knownTotal !== undefined && knownTotal !== total) {
          throw nonRetryableError(new Error(`${options.label}对象大小在读取过程中发生变化`));
        }
        knownTotal = total;
        targetEnd = targetEnd === undefined ? total : Math.min(targetEnd, total);
      };

      const verifyValidators = (response: Response) => {
        const etag = normalizeValidator(response.headers.get("etag"));
        const lastModified = normalizeValidator(response.headers.get("last-modified"));
        if (validatorEtag !== undefined) {
          if (etag !== undefined && etag !== validatorEtag) {
            throw nonRetryableError(new Error(`${options.label}对象内容在读取过程中发生变化`));
          }
        } else if (etag !== undefined) {
          validatorEtag = etag;
        }
        if (validatorLastModified !== undefined) {
          if (lastModified !== undefined && lastModified !== validatorLastModified) {
            throw nonRetryableError(new Error(`${options.label}对象内容在读取过程中发生变化`));
          }
        } else if (lastModified !== undefined) {
          validatorLastModified = lastModified;
        }
      };

      const openSegment = async (): Promise<boolean> => {
        if (cancelled) return false;
        if (knownTotal !== undefined) {
          if (cursor >= knownTotal) return false;
          if (targetEnd === undefined || targetEnd > knownTotal) targetEnd = knownTotal;
        }
        if (targetEnd !== undefined && cursor >= targetEnd) return false;

        openedCount += 1;
        const isReconnect = openedCount > 1;
        const needsRange = cursor > 0 || targetEnd !== undefined;
        const segmentRange = needsRange ? { start: cursor, end: targetEnd } : undefined;
        const headers: Record<string, string> = {};
        if (segmentRange) headers.Range = `bytes=${segmentRange.start}-${segmentRange.end === undefined ? "" : segmentRange.end - 1}`;
        if (isReconnect) headers.Connection = "close";

        const controller = new AbortController();
        activeController = controller;
        const response = await options.send({
          method: "GET",
          key: base + key,
          headers: Object.keys(headers).length ? headers : undefined,
          signal: controller.signal,
        });

        if (cancelled) {
          await response.body?.cancel().catch(() => {});
          return false;
        }

        if (response.status === 404) {
          await response.body?.cancel().catch(() => {});
          throw objectError("ENOENT", key);
        }

        if (response.status === 416) {
          const total = parseUnsatisfiedRangeTotal(response.headers.get("content-range"));
          await response.body?.cancel().catch(() => {});
          if (total !== undefined && cursor >= total) {
            clampUpperBound(total);
            return false;
          }
          throw nonRetryableError(new Error(`${options.label}请求失败：416`));
        }

        if (!response.ok) {
          if (isRetryableStatus(response.status)) {
            const status = response.status;
            await response.body?.cancel().catch(() => {});
            throw new Error(`${options.label}请求失败：${status}`);
          }
          try {
            await failed(response);
          } catch (error) {
            throw nonRetryableError(error instanceof Error ? error : new Error(String(error)));
          }
        }

        verifyValidators(response);
        const contentLength = parseContentLength(response.headers.get("content-length"));

        if (response.status === 206) {
          const contentRange = parseContentRange(response.headers.get("content-range"));
          if (!contentRange || contentRange.start !== cursor) {
            await response.body?.cancel().catch(() => {});
            throw new Error(`${options.label}返回的续传范围与请求游标不一致`);
          }
          clampUpperBound(contentRange.total);
          activeSkip = 0;
          activeExpectedEnd = Math.min(contentRange.end + 1, targetEnd!);
        } else {
          if (contentLength !== undefined) {
            clampUpperBound(contentLength);
            if (cursor >= contentLength) {
              await response.body?.cancel().catch(() => {});
              return false;
            }
          }
          // 忽略 Range 返回完整 200 时流式跳过前 cursor 字节，避免整文件缓冲和重复字节。
          activeSkip = cursor;
          activeExpectedEnd = targetEnd ?? knownTotal;
        }

        if (targetEnd !== undefined && cursor >= targetEnd) {
          await response.body?.cancel().catch(() => {});
          return false;
        }

        if (!response.body) {
          if (activeExpectedEnd !== undefined && cursor < activeExpectedEnd) {
            throw new Error(`${options.label}响应流为空`);
          }
          return false;
        }

        activeReader = response.body.getReader();
        return true;
      };

      const recordFailureAndBackoff = async (cause: unknown) => {
        await closeActive();
        if (cancelled) return;
        if (isNonRetryableError(cause)) throw cause;
        consecutiveFailures += 1;
        if (consecutiveFailures >= maxStreamConsecutiveFailures) throw cause;
        const waitController = new AbortController();
        activeController = waitController;
        try {
          await sleepAbortable(retryDelayMs * consecutiveFailures, waitController.signal);
        } catch {
          if (cancelled) return;
          throw cause;
        } finally {
          if (activeController === waitController) activeController = undefined;
        }
      };

      return new ReadableStream<Uint8Array>({
        async pull(controller) {
          while (!cancelled) {
            if (targetEnd !== undefined && cursor >= targetEnd) {
              await closeActive();
              controller.close();
              return;
            }

            if (!activeReader) {
              try {
                const opened = await openSegment();
                if (!opened) {
                  await closeActive();
                  if (!cancelled) controller.close();
                  return;
                }
              } catch (cause) {
                await recordFailureAndBackoff(cause);
                continue;
              }
            }

            let readResult: ByteStreamReadResult;
            try {
              readResult = await activeReader!.read();
            } catch (cause) {
              await recordFailureAndBackoff(cause);
              continue;
            }

            if (cancelled) {
              await closeActive();
              return;
            }

            if (readResult.done) {
              await closeActive();
              if (activeExpectedEnd !== undefined && cursor < activeExpectedEnd) {
                await recordFailureAndBackoff(new Error(`${options.label}读取流提前结束（偏移 ${cursor}/${activeExpectedEnd}）`));
                continue;
              }
              if (targetEnd !== undefined && cursor < targetEnd && (knownTotal === undefined || cursor < knownTotal)) {
                // 上一段 206 正常结束但尚未达到调用方请求的上界，继续续传下一段。
                continue;
              }
              controller.close();
              return;
            }

            let slice = readResult.value;
            if (!slice || slice.byteLength === 0) continue;

            if (activeSkip > 0) {
              if (slice.byteLength <= activeSkip) {
                activeSkip -= slice.byteLength;
                continue;
              }
              slice = slice.subarray(activeSkip);
              activeSkip = 0;
            }

            if (targetEnd !== undefined) {
              const remaining = targetEnd - cursor;
              if (remaining <= 0) {
                await closeActive();
                controller.close();
                return;
              }
              if (slice.byteLength > remaining) slice = slice.subarray(0, remaining);
            }

            cursor += slice.byteLength;
            consecutiveFailures = 0;
            controller.enqueue(slice);
            if (targetEnd !== undefined && cursor >= targetEnd) {
              await closeActive();
              controller.close();
            }
            return;
          }
        },
        async cancel() {
          cancelled = true;
          await closeActive();
        },
      });
    },
    async write(key, content, settings) {
      // 先查一次再带上服务自己的“禁止覆盖”写入：桶开了版本控制时禁止覆盖不生效，先查能挡住绝大多数情况。
      if (settings?.exclusive && await head(key)) throw objectError("EEXIST", key);
      const response = await options.send({
        method: "PUT", key: base + key, body: content,
        headers: { "Content-Type": "application/octet-stream", ...(settings?.exclusive ? options.exclusiveHeaders : {}) },
      });
      if (settings?.exclusive && (response.status === 409 || response.status === 412)) { await response.body?.cancel(); throw objectError("EEXIST", key); }
      if (!response.ok) return failed(response);
      await response.body?.cancel();
    },
    async list(prefix, delimited, limit) {
      const objects: StorageObject[] = [];
      const prefixes: string[] = [];
      // 还要再取多少项（对象和目录合计）；没有限量时每页取满。
      const wanted = () => limit === undefined ? 1000 : Math.min(1000, limit - objects.length - prefixes.length);
      let next: string | undefined;
      do {
        const page = await options.listPage(base + prefix, delimited, Math.max(1, wanted()), next);
        for (const item of page.objects) objects.push({ ...item, key: item.key.slice(base.length) });
        for (const item of page.prefixes) prefixes.push(item.slice(base.length));
        next = wanted() > 0 ? page.next : undefined;
      } while (next);
      return { objects, prefixes };
    },
    async remove(key) {
      const response = await options.send({ method: "DELETE", key: base + key });
      if (!response.ok && response.status !== 404) return failed(response);
      await response.body?.cancel();
    },
  };
}
