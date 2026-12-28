import { cp, lstat, mkdir, readFile, readdir, rmdir, unlink, writeAtomic, writeFile } from "@toonflow/file";
import { createHash } from "node:crypto";
import { dirname, join, resolve } from "node:path";

const managedSkillName = "workflow";

// 已知未自定义的官方内置 workflow 技能整树 LF 规范化 SHA-256 摘要：
// 4.2.0 (v2.1.0 / 51faf988), 4.2.1 (e0baf94f), 4.2.2 (be1b00c2), 4.2.2 (1e197d4f)。
export const untouchedWorkflowDigests = new Set([
  "29832f2924d778ac9100676855c570b6f3f45038c29d0e072d016c908db688c7",
  "f599c81a2aca7579d0e60d4d4dd48ae53ff96bd314cc6625fd5b214292556201",
  "3af2ea34577706c458bfe7999db9d0cef0c96392f9154dae8f4749ac4cf453c7",
  "87dc9a6989d0cace1d26d3e33c6908d4c000d0e3d644f6279a8a5bd700839848",
]);

type BundledSkillRecord = {
  version: string;
  hash: string;
  revision?: string;
};

type BundledSkillsState = Record<string, BundledSkillRecord>;

function parseFrontmatterVersion(content: string): string | undefined {
  const normalized = content.replace(/^\uFEFF/, "").replace(/\r\n/g, "\n");
  if (!normalized.startsWith("---\n")) return undefined;
  const endIndex = normalized.indexOf("\n---", 4);
  if (endIndex < 0) return undefined;
  const lines = normalized.slice(4, endIndex).split("\n");
  let inMetadata = false;
  let metadataIndent = -1;
  let topLevelVersion: string | undefined;

  for (const line of lines) {
    if (!line.trim() || line.trimStart().startsWith("#")) continue;
    const indent = line.length - line.trimStart().length;
    const trimmed = line.trim();

    if (indent === 0) {
      inMetadata = trimmed === "metadata:";
      metadataIndent = -1;
      const topMatch = /^version\s*:\s*(.+)$/.exec(trimmed);
      if (topMatch) topLevelVersion = unquoteYamlValue(topMatch[1]!);
      continue;
    }

    if (inMetadata) {
      if (metadataIndent < 0) metadataIndent = indent;
      if (indent < metadataIndent) {
        inMetadata = false;
        continue;
      }
      if (indent === metadataIndent) {
        const metaMatch = /^version\s*:\s*(.+)$/.exec(trimmed);
        if (metaMatch) return unquoteYamlValue(metaMatch[1]!);
      }
    }
  }
  return topLevelVersion;
}

function unquoteYamlValue(raw: string): string | undefined {
  const trimmed = raw.trim();
  if (!trimmed) return undefined;
  if ((trimmed.startsWith("\"") && trimmed.endsWith("\"")) || (trimmed.startsWith("'") && trimmed.endsWith("'"))) {
    const inner = trimmed.slice(1, -1).trim();
    return inner || undefined;
  }
  const commentFree = trimmed.replace(/\s+#.*$/, "").trim();
  return commentFree || undefined;
}

function normalizeForHash(raw: Buffer): Buffer {
  // 仅对不含 NUL 字节的文本文件归一化 CRLF，确保跨平台目录树摘要稳定一致。
  if (raw.includes(0)) return raw;
  const text = raw.toString("utf8");
  return text.includes("\r\n") ? Buffer.from(text.replace(/\r\n/g, "\n"), "utf8") : raw;
}

/** 递归收集技能目录内普通文件；若存在符号链接或非常规文件则返回 null（视为不可安全覆盖）。 */
export async function collectSkillFiles(root: string): Promise<Map<string, Buffer> | null> {
  const rootInfo = await lstat(root).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return null;
    throw error;
  });
  if (!rootInfo || rootInfo.isSymbolicLink() || !rootInfo.isDirectory()) return null;

  const files = new Map<string, Buffer>();
  const walk = async (relativeDir: string): Promise<boolean> => {
    const current = relativeDir ? join(root, relativeDir) : root;
    const entries = await readdir(current, { withFileTypes: true });
    entries.sort((left, right) => left.name < right.name ? -1 : left.name > right.name ? 1 : 0);
    for (const entry of entries) {
      if (entry.name.startsWith(".")) continue;
      if (entry.isSymbolicLink()) return false;
      const relativePath = relativeDir ? `${relativeDir}/${entry.name}` : entry.name;
      const fullPath = join(root, relativePath);
      if (entry.isDirectory()) {
        if (!await walk(relativePath)) return false;
      } else if (entry.isFile()) {
        files.set(relativePath, await readFile(fullPath));
      } else {
        return false;
      }
    }
    return true;
  };

  if (!await walk("")) return null;
  return files;
}

export function computeSkillTreeDigest(files: Map<string, Buffer>): string {
  const hash = createHash("sha256");
  const sortedPaths = [...files.keys()].sort();
  for (const relativePath of sortedPaths) {
    const normalized = normalizeForHash(files.get(relativePath)!);
    hash.update(relativePath).update("\0").update(String(normalized.byteLength)).update("\0").update(normalized).update("\0");
  }
  return hash.digest("hex");
}

async function readBundledState(statePath: string): Promise<BundledSkillsState> {
  const content = await readFile(statePath, "utf8").catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return null;
    throw error;
  });
  if (!content) return {};
  try {
    const parsed = JSON.parse(content);
    return parsed && typeof parsed === "object" && !Array.isArray(parsed) ? parsed as BundledSkillsState : {};
  } catch {
    return {};
  }
}

async function removeEmptySubdirectories(path: string, stopAt: string) {
  for (let current = dirname(path); current.length > stopAt.length; current = dirname(current)) {
    try {
      await rmdir(current);
    } catch {
      return;
    }
  }
}

function compareSemverSafe(left: string, right: string): number | null {
  try {
    return Bun.semver.order(left, right);
  } catch {
    return null;
  }
}

export default async function initializeSkills(targetDirectory: string, sourceDirectory: string, revision?: string) {
  const marker = resolve(targetDirectory, "initialized");
  const statePath = resolve(targetDirectory, "bundled.json");
  const initialized = await readFile(marker, "utf8").catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return null;
    throw error;
  });

  const entries = await readdir(sourceDirectory, { withFileTypes: true }).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return null;
    throw error;
  });
  if (!entries) return;
  const skillDirs = entries.filter(entry => entry.isDirectory());
  if (!skillDirs.length) return;

  await mkdir(targetDirectory, { recursive: true });
  if ((await lstat(targetDirectory)).isSymbolicLink()) throw new Error("技能目录不能是符号链接");

  const state = await readBundledState(statePath);

  // 首次安装：沿用原行为，复制所有内置技能（不覆盖已有文件）并写入初始化标记。
  if (initialized === null) {
    for (const entry of skillDirs) {
      await cp(resolve(sourceDirectory, entry.name), resolve(targetDirectory, entry.name), { recursive: true, force: false });
    }
    const sourceWorkflow = resolve(sourceDirectory, managedSkillName);
    const installedWorkflow = resolve(targetDirectory, managedSkillName);
    const incomingFiles = await collectSkillFiles(sourceWorkflow);
    const installedFiles = await collectSkillFiles(installedWorkflow);
    if (incomingFiles && installedFiles) {
      const incomingHash = computeSkillTreeDigest(incomingFiles);
      const installedHash = computeSkillTreeDigest(installedFiles);
      const incomingVersion = parseFrontmatterVersion(incomingFiles.get("SKILL.md")?.toString("utf8") ?? "");
      if (incomingVersion && incomingHash === installedHash) {
        state[managedSkillName] = { version: incomingVersion, hash: incomingHash, revision };
        await writeAtomic(statePath, JSON.stringify(state), { mode: 0o600 });
      }
    }
    await writeFile(marker, "", { flag: "wx" }).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== "EEXIST") throw error;
    });
    return;
  }

  // 已初始化环境：仅对未自定义的内置 workflow 执行安全定向原位升级，绝不重装已卸载技能、绝不覆盖自定义资源、绝不降级。
  const sourceWorkflow = resolve(sourceDirectory, managedSkillName);
  const targetWorkflow = resolve(targetDirectory, managedSkillName);
  const targetInfo = await lstat(targetWorkflow).catch((error: NodeJS.ErrnoException) => {
    if (error.code === "ENOENT") return null;
    throw error;
  });
  if (!targetInfo) return;
  if (targetInfo.isSymbolicLink() || !targetInfo.isDirectory()) {
    console.warn("[内置技能] workflow 目录为符号链接或非常规目录，跳过自动升级");
    return;
  }

  const incomingFiles = await collectSkillFiles(sourceWorkflow);
  if (!incomingFiles) return;
  const incomingVersion = parseFrontmatterVersion(incomingFiles.get("SKILL.md")?.toString("utf8") ?? "");
  if (!incomingVersion) return;
  const incomingHash = computeSkillTreeDigest(incomingFiles);

  const installedFiles = await collectSkillFiles(targetWorkflow);
  if (!installedFiles) {
    console.warn("[内置技能] workflow 包含符号链接或非常规条目，跳过自动升级以保留当前内容");
    return;
  }
  const installedVersion = parseFrontmatterVersion(installedFiles.get("SKILL.md")?.toString("utf8") ?? "");
  if (!installedVersion) {
    console.warn("[内置技能] 无法解析已安装 workflow 的版本号，跳过自动升级以保留当前内容");
    return;
  }

  const installedHash = computeSkillTreeDigest(installedFiles);
  if (installedHash === incomingHash) {
    const existing = state[managedSkillName];
    if (!existing || existing.hash !== incomingHash || existing.version !== incomingVersion || existing.revision !== revision) {
      state[managedSkillName] = { version: incomingVersion, hash: incomingHash, revision };
      await writeAtomic(statePath, JSON.stringify(state), { mode: 0o600 });
    }
    return;
  }

  const order = compareSemverSafe(incomingVersion, installedVersion);
  if (order === null) {
    console.warn(`[内置技能] workflow 版本号无法比较（${installedVersion} -> ${incomingVersion}），跳过自动升级`);
    return;
  }
  if (order < 0) {
    console.warn(`[内置技能] 已安装 workflow 版本（${installedVersion}）高于安装包版本（${incomingVersion}），拒绝降级`);
    return;
  }

  const bundledRecord = state[managedSkillName];
  const isUntouchedBaseline = untouchedWorkflowDigests.has(installedHash)
    || (bundledRecord !== undefined && bundledRecord.hash === installedHash);
  if (!isUntouchedBaseline) {
    console.warn(`[内置技能] 检测到 workflow（${installedVersion}）存在自定义修改或额外文件，跳过自动升级以保留自定义内容`);
    return;
  }

  if (order === 0 && bundledRecord?.revision !== undefined && revision !== undefined && bundledRecord.revision === revision) {
    return;
  }

  // 已通过整树基线校验，安全原位更新变化和新增文件，并清理旧官方版本中已移除的文件。
  for (const [relativePath, content] of incomingFiles) {
    const current = installedFiles.get(relativePath);
    if (current && current.equals(content)) continue;
    const destination = resolve(targetWorkflow, relativePath);
    await mkdir(dirname(destination), { recursive: true });
    await writeAtomic(destination, content);
  }
  for (const relativePath of installedFiles.keys()) {
    if (incomingFiles.has(relativePath)) continue;
    const obsolete = resolve(targetWorkflow, relativePath);
    await unlink(obsolete).catch((error: NodeJS.ErrnoException) => {
      if (error.code !== "ENOENT") throw error;
    });
    await removeEmptySubdirectories(obsolete, targetWorkflow);
  }

  state[managedSkillName] = { version: incomingVersion, hash: incomingHash, revision };
  await writeAtomic(statePath, JSON.stringify(state), { mode: 0o600 });
  console.info(`[内置技能] 已安全原位升级未自定义的内置 workflow（${installedVersion} -> ${incomingVersion}）`);
}
