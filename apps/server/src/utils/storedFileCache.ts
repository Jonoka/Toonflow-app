import { extname } from "node:path";

const cachedMediaExtensions = new Set([".mp4", ".webm", ".mov", ".m4a", ".mp3", ".wav", ".ogg"]);
const maxCachedFileBytes = 32 * 1024 * 1024;
const maxCacheTotalBytes = 64 * 1024 * 1024;
const maxCacheEntries = 4;

export type StoredFileCacheOptions = {
  maxFileBytes?: number;
  maxTotalBytes?: number;
  maxEntries?: number;
};

export type StoredFileCache = {
  getOrLoad(key: string, expectedSize: number, loader: () => Promise<Uint8Array>, signal?: AbortSignal): Promise<Uint8Array>;
  clear(): void;
  stats(): { entries: number; totalBytes: number; inFlight: number };
};

export function isCacheableMediaFile(path: string, size: number, maxFileBytes = maxCachedFileBytes): boolean {
  if (!Number.isSafeInteger(size) || size <= 0 || size > maxFileBytes) return false;
  return cachedMediaExtensions.has(extname(path).toLowerCase());
}

function abortReason(signal: AbortSignal) {
  if (signal.reason instanceof Error) return signal.reason;
  const error = new Error(typeof signal.reason === "string" && signal.reason ? signal.reason : "读取已取消");
  error.name = "AbortError";
  return error;
}

function waitWithSignal<T>(promise: Promise<T>, signal?: AbortSignal): Promise<T> {
  if (!signal) return promise;
  if (signal.aborted) return Promise.reject(abortReason(signal));
  return new Promise<T>((resolve, reject) => {
    const onAbort = () => reject(abortReason(signal));
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      value => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      error => {
        signal.removeEventListener("abort", onAbort);
        reject(error);
      },
    );
  });
}

export function createStoredFileCache(options: StoredFileCacheOptions = {}): StoredFileCache {
  const maxFileBytes = options.maxFileBytes ?? maxCachedFileBytes;
  const maxTotalBytes = options.maxTotalBytes ?? maxCacheTotalBytes;
  const maxEntries = options.maxEntries ?? maxCacheEntries;

  const entries = new Map<string, Uint8Array>();
  const inFlight = new Map<string, Promise<Uint8Array>>();
  let totalBytes = 0;

  const evictOldest = () => {
    const oldest = entries.entries().next();
    if (oldest.done) return false;
    const [key, bytes] = oldest.value;
    entries.delete(key);
    totalBytes -= bytes.byteLength;
    return true;
  };

  const insert = (key: string, bytes: Uint8Array) => {
    if (bytes.byteLength <= 0 || bytes.byteLength > maxFileBytes || bytes.byteLength > maxTotalBytes || maxEntries <= 0) return;
    const existing = entries.get(key);
    if (existing) {
      entries.delete(key);
      totalBytes -= existing.byteLength;
    }
    while (entries.size >= maxEntries || totalBytes + bytes.byteLength > maxTotalBytes) {
      if (!evictOldest()) break;
    }
    if (entries.size < maxEntries && totalBytes + bytes.byteLength <= maxTotalBytes) {
      entries.set(key, bytes);
      totalBytes += bytes.byteLength;
    }
  };

  return {
    async getOrLoad(key, expectedSize, loader, signal) {
      if (signal?.aborted) throw abortReason(signal);
      const cached = entries.get(key);
      if (cached) {
        if (cached.byteLength === expectedSize) {
          // 命中后移到队尾维持 LRU 顺序。
          entries.delete(key);
          entries.set(key, cached);
          return cached;
        }
        entries.delete(key);
        totalBytes -= cached.byteLength;
      }

      let shared = inFlight.get(key);
      if (!shared) {
        shared = (async () => {
          const bytes = await loader();
          if (bytes.byteLength !== expectedSize) {
            throw Object.assign(new Error(`读取到的文件长度不一致（收到 ${bytes.byteLength}/${expectedSize} 字节）`), { code: "EIO" });
          }
          insert(key, bytes);
          return bytes;
        })().finally(() => {
          if (inFlight.get(key) === shared) inFlight.delete(key);
        });
        // 避免单个等待者提前断开后共享读取失败触发未捕获 rejection。
        shared.catch(() => {});
        inFlight.set(key, shared);
      }

      return waitWithSignal(shared, signal);
    },
    clear() {
      entries.clear();
      totalBytes = 0;
    },
    stats() {
      return { entries: entries.size, totalBytes, inFlight: inFlight.size };
    },
  };
}

export const storedFileCache = createStoredFileCache();
