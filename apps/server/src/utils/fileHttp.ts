import type { Response } from "express";
import type { Stats } from "node:fs";
import { extname, resolve, sep } from "node:path";
import { pipeline } from "node:stream/promises";
import { createReadStream, isStoragePath, readFile, stat, withFileAccess } from "@toonflow/file";
import { isEnabled as isMultiTenantEnabled } from "@/utils/multiTenant/mode";
import { cloudStorageRoot, storageState } from "@/utils/storage";
import { isCacheableMediaFile, storedFileCache } from "@/utils/storedFileCache";

export type SendFileOptions = NonNullable<Parameters<Response["sendFile"]>[1]> & {
  fileStat?: Stats;
};

function isPathInside(root: string, target: string) {
  const base = resolve(root);
  const full = resolve(target);
  return full === base || full.startsWith(base.endsWith(sep) ? base : base + sep);
}

function resolveTenantCacheScope(res: Response, path: string): string | undefined {
  if (!isMultiTenantEnabled()) return "standalone";
  const project = res.locals.multiTenantProject as { id?: unknown; ownerUserId?: unknown; directory?: unknown } | undefined;
  if (
    project
    && typeof project.id === "string" && project.id
    && typeof project.ownerUserId === "string" && project.ownerUserId
    && (typeof project.directory !== "string" || isPathInside(project.directory, path))
  ) {
    return `project:${project.ownerUserId}:${project.id}`;
  }
  const user = res.locals.multiTenantUser as { id?: unknown; role?: unknown } | undefined;
  if (user && typeof user.id === "string" && user.id && typeof user.role === "string" && user.role) {
    return `user:${user.role}:${user.id}`;
  }
  return undefined;
}

function buildStoredFileCacheKey(res: Response, path: string, info: Stats, etag: string): string | undefined {
  if (!isCacheableMediaFile(path, info.size)) return undefined;
  if (!Number.isFinite(info.mtimeMs) || info.mtimeMs <= 0) return undefined;
  const tenantScope = resolveTenantCacheScope(res, path);
  if (!tenantScope) return undefined;
  const storage = storageState();
  const storageIdentity = `${cloudStorageRoot() ?? ""}|${JSON.stringify(storage.running)}|${storage.secretDigest}`;
  return JSON.stringify([
    storageIdentity,
    tenantScope,
    path,
    info.dev ?? 0,
    info.ino ?? 0,
    info.size,
    Math.floor(info.mtimeMs),
    etag,
  ]);
}

function sendBuffer(res: Response, slice: Uint8Array): Promise<void> {
  const req = res.req;
  return new Promise<void>((done, reject) => {
    if (req.aborted || res.destroyed) return done();
    const finish = () => cleanup();
    const onError = (error: Error) => cleanup(error);
    const cleanup = (error?: Error) => {
      res.off("finish", finish);
      res.off("close", finish);
      res.off("error", onError);
      if (error) reject(error);
      else done();
    };
    res.once("finish", finish);
    res.once("close", finish);
    res.once("error", onError);
    res.end(Buffer.from(slice.buffer, slice.byteOffset, slice.byteLength));
  });
}

// 文件存储里的文件没有本机路径，不能交给 res.sendFile：这里自己处理协商缓存、范围请求和受限音视频的单飞 LRU 缓存，大文件走流式按需读取。
async function sendStoredFile(res: Response, path: string, fileStat?: Stats) {
  const req = res.req;
  const info = fileStat ?? await stat(path);
  if (!info.isFile()) throw Object.assign(new Error("只能读取文件"), { status: 400 });
  const etag = `W/"${info.size.toString(16)}-${Math.floor(info.mtimeMs).toString(16)}"`;
  res.type(extname(path) || "application/octet-stream");
  res.set({ "Accept-Ranges": "bytes", "Last-Modified": new Date(info.mtimeMs).toUTCString(), ETag: etag });
  if (req.fresh) { res.status(304).end(); return; }
  let start = 0;
  let end = info.size - 1;
  let isPartial = false;
  const ranges = req.range(info.size, { combine: true });
  if (ranges === -1) { res.status(416).set("Content-Range", `bytes */${info.size}`).end(); return; }
  if (Array.isArray(ranges) && ranges.type === "bytes" && ranges.length === 1) {
    ({ start, end } = ranges[0]!);
    isPartial = true;
  }
  const applyPayloadHeaders = () => {
    if (isPartial) res.status(206).set("Content-Range", `bytes ${start}-${end}/${info.size}`);
    res.set("Content-Length", String(end - start + 1));
  };
  if (req.method === "HEAD" || info.size === 0) {
    applyPayloadHeaders();
    res.end();
    return;
  }

  const controller = new AbortController();
  const cancel = () => controller.abort();
  req.once("aborted", cancel);
  res.once("close", cancel);
  if (req.aborted || res.destroyed) cancel();
  try {
    if (controller.signal.aborted) return;
    const cacheKey = buildStoredFileCacheKey(res, path, info, etag);
    if (cacheKey) {
      const bytes = await storedFileCache.getOrLoad(cacheKey, info.size, () => readFile(path), controller.signal);
      if (req.aborted || res.destroyed) return;
      const slice = start === 0 && end === bytes.byteLength - 1 ? bytes : bytes.subarray(start, end + 1);
      applyPayloadHeaders();
      await sendBuffer(res, slice);
      return;
    }
    applyPayloadHeaders();
    await pipeline(createReadStream(path, { start, end, signal: controller.signal }), res);
  } finally {
    req.off("aborted", cancel);
    res.off("close", cancel);
  }
}

export async function sendFile(res: Response, path: string, options: SendFileOptions = {}, callback?: (error?: Error) => void) {
  const { fileStat, ...sendOptions } = options;
  const stored = resolve(sendOptions.root ?? "", path);
  if (isStoragePath(stored)) {
    let storedFailure: Error | undefined;
    try { await sendStoredFile(res, stored, fileStat); }
    catch (error) { storedFailure = error instanceof Error ? error : new Error(String(error)); }
    // 浏览器中途断开（拖动视频进度时很常见）不算失败。
    if (res.req.aborted || res.destroyed) return;
    if (callback) callback(storedFailure);
    else if (storedFailure) throw storedFailure;
    return;
  }
  const controller = new AbortController();
  const cancel = () => controller.abort();
  const req = res.req;
  req.once("aborted", cancel);
  res.once("close", cancel);
  if (req.aborted || res.destroyed) cancel();
  let failure: Error | undefined;
  try {
    await withFileAccess([resolve(sendOptions.root ?? "", path)], "read", () => new Promise<void>((done, reject) => {
      if (req.aborted || res.destroyed) return done();
      const finish = () => complete();
      const complete = (error?: Error) => {
        res.off("finish", finish);
        res.off("close", finish);
        if (error) reject(error); else done();
      };
      res.once("finish", finish);
      res.once("close", finish);
      try {
        res.sendFile(path, sendOptions, error => {
          if (error) complete(error);
          else if (res.writableFinished || res.destroyed) complete();
        });
      } catch (error) { complete(error instanceof Error ? error : new Error(String(error))); }
    }), controller.signal);
  } catch (error) {
    failure = error instanceof Error ? error : new Error(String(error));
  } finally {
    req.off("aborted", cancel);
    res.off("close", cancel);
  }
  if (req.aborted || res.destroyed) return;
  if (callback) callback(failure);
  else if (failure) throw failure;
}
