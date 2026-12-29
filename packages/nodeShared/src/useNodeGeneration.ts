import { computed, inject, onScopeDispose, ref, shallowRef, watch, type Ref } from "vue";
import { useNode, useVueFlow } from "@vue-flow/core";
import { nodeTools, z } from "@toonflow/nodes-scaffold/nodeTools";
import { useNodeCollab, useNodePersistence, type NodePersistenceContext } from "@toonflow/nodes-scaffold/nodeDocument";
import { findNodeModel, type NodeAudioRequest, type NodeImageRequest, type NodeMediaModel, type NodeMediaPrice, type NodeMediaPriceRequest, type NodeMediaResult, type NodeMediaTaskStatus, type NodeVideoRequest, type useNodeAi } from "@toonflow/nodes-scaffold/nodeAi";
import type { NodeOutputs } from "@toonflow/nodes-scaffold/values";
import { getNodeProviderLabel } from "./groupNodeModels";
import { showNodeError } from "./showNodeError";
import { sumMediaPrices, type useMediaPrice } from "./useMediaPrice";

export type NodeGenerationTask = {
  taskId: string;
  directory: string;
  canvasPath: string;
  nodeId: string;
  mediaType: "image" | "video" | "audio";
  providerId: string;
  modelId: string;
  state: "submitting" | NonNullable<NodeMediaTaskStatus["state"]>;
  /** 任务提交时间戳（毫秒），用于在首提落盘竞态窗口内避免同账号其他窗口早到 404 误取消。 */
  submittedAt?: number;
  resumable?: boolean;
  downloadPending?: boolean;
  providerData?: unknown;
  recoveryData?: unknown;
  applied?: boolean;
  /** 多人协同时提交任务的归属方（单机为本机标识，多租户为稳定成员标识）；只有归属方能复查和取消。 */
  peer?: string;
};

const submittingGraceMs = 15000;

type GenerationOptions = {
  ai: ReturnType<typeof useNodeAi>;
  models?: Readonly<Ref<readonly NodeMediaModel[]>>;
  quote?: ReturnType<typeof useMediaPrice>;
  /** 恢复时按任务顺序传入各任务结果，返回最终应用到输出的结果。 */
  recover?: (results: NodeMediaResult[][], tasks: NodeGenerationTask[], signal: AbortSignal) => Promise<NodeMediaResult[]>;
  /** 全部生成成功后，允许按原任务重试未完成的结果处理。 */
  retryApply?: (task: NodeGenerationTask) => boolean;
};
type MediaType = NodeGenerationTask["mediaType"];
type GenerationRequest = NodeImageRequest | NodeVideoRequest | NodeAudioRequest;

export type ConfirmMediaCost = (
  request: { providerId: string; providerLabel: string; mediaType: NodeGenerationTask["mediaType"] },
  getQuote: (signal: AbortSignal) => Promise<NodeMediaPrice | null>,
  signal: AbortSignal,
) => Promise<boolean>;

export function useNodeGeneration(outputs: Readonly<Ref<NodeOutputs>>, cancel: () => void, options?: GenerationOptions) {
  const { id, node } = useNode();
  const { findNode } = useVueFlow();
  const getPersistence = useNodePersistence();
  const collab = useNodeCollab();
  const confirmMediaCost = inject<ConfirmMediaCost | undefined>("confirmMediaCost", undefined);
  // ACT: 单任务仍保存为对象；批量任务（如多段重拍）保存为数组，整批一起成功、失败或取消。
  const savedData = computed(() => node.data as { mediaTask?: NodeGenerationTask | NodeGenerationTask[] });
  const savedTasks = () => [savedData.value.mediaTask ?? []].flat();
  const lifetime = new AbortController();
  const costCancelled = Symbol();
  let execution: { controller: AbortController; context?: NodePersistenceContext; taskId?: string } | undefined;
  let recoveryController: AbortController | undefined;
  let recovering: Promise<void> | undefined;
  let attemptedTaskId = "";
  const status = ref<"idle" | "preparing" | "running" | "succeeded" | "failed">("idle");
  // 本机等待中的任务进度：开始时间按服务端报的已用时长折算成本机时间，不写进画布。
  const progress = shallowRef<{ startedAt: number }>();
  const error = ref("");
  const cancelling = ref(false);
  // 多人协同：使用任务归属标识（owner，旧宿主回退 peer）；多租户旧画布中的无前缀 peer 或空 peer 需先隔离探测一次归属，遇 403 保留原任务并记为他人任务。
  const ownerId = () => collab?.owner?.() || collab?.peer() || "";
  const isMultiTenantOwner = () => ownerId().startsWith("user:");
  const unverifiedOwner = (task: NodeGenerationTask) => isMultiTenantOwner() && !task.peer?.startsWith("user:");
  const confirmedForeignTasks = ref(new Set<string>());
  const foreign = (task: NodeGenerationTask) => {
    if (confirmedForeignTasks.value.has(task.taskId)) return true;
    if (!task.peer) return false;
    const current = ownerId();
    if (!current) return true;
    if (task.peer === current) return false;
    if (unverifiedOwner(task)) return false;
    return true;
  };
  const foreignRunning = (task: NodeGenerationTask) => foreign(task) && (task.state === "submitting" || task.state === "running");
  const remoteRunning = computed(() => needsRecovery() && savedTasks().some(foreignRunning));
  const foreignPending = computed(() => needsRecovery() && savedTasks().some(foreign));
  const running = computed(() => status.value === "running" || remoteRunning.value);
  const generating = computed(() => status.value === "preparing" || running.value);
  const pendingRecovery = computed(() => !generating.value && !foreignPending.value && needsRecovery());
  const canRetryApply = computed(() => {
    const tasks = savedTasks();
    return tasks.length > 0 && tasks.every(task => task.state === "succeeded" && !task.applied && options?.retryApply?.(task));
  });
  const pendingApply = computed(() => pendingRecovery.value && canRetryApply.value);
  const pendingDownload = computed(() => pendingRecovery.value && !canRetryApply.value && savedTasks().some(task => task.downloadPending === true));
  const costBlocked = computed(() => status.value === "preparing" || (!generating.value && !pendingRecovery.value && options?.quote?.blocked.value === true));
  const taskStatus = (task: NodeGenerationTask) => ({
    taskId: task.taskId,
    state: task.state,
    resumable: task.resumable,
    ...(task.downloadPending ? { downloadPending: true } : {}),
  });
  const getStatus = () => {
    const tasks = savedTasks();
    return {
      status: generating.value ? "running" : status.value,
      outputs: outputs.value,
      ...(error.value ? { error: error.value } : {}),
      ...(pendingApply.value ? { pendingApply: true } : {}),
      ...(pendingRecovery.value ? { pendingRecovery: true } : {}),
      ...(pendingDownload.value ? { pendingDownload: true } : {}),
      ...(tasks.length === 1 ? { task: taskStatus(tasks[0]!) } : tasks.length ? { tasks: tasks.map(taskStatus) } : {}),
    };
  };

  nodeTools.register({
    name: "getGenerationStatus",
    description: options?.retryApply
      ? "查询节点生成或恢复状态（idle/running/succeeded/failed）、当前输出、最近一次错误及任务状态（不含上游凭据）。pendingRecovery 为 true（如 pendingDownload 下载失败或 pendingApply 待拼接）时调用 resumeGeneration 恢复原任务而不重新生成，cancelGeneration 显式放弃"
      : "查询节点生成或恢复状态（idle/running/succeeded/failed）、当前输出、最近一次错误及任务状态（不含上游凭据）。pendingRecovery 为 true（如 pendingDownload 下载失败或查询中断）时原任务已保留，可调用 resumeGeneration 恢复而不重新生成；确认失败的任务可直接重新生成，cancelGeneration 显式放弃",
    parameters: z.strictObject({}),
    execute: getStatus,
  });
  nodeTools.register({
    name: "resumeGeneration",
    description: "按当前节点已保存的 Toonflow taskId 恢复中断或下载失败的原生成任务，不重新提交上游付费生成。对进行中或已完成的原任务重复调用保持幂等；确认失败或已取消的任务不会恢复，返回不含上游凭据",
    parameters: z.strictObject({
      taskId: z.uuid().optional().describe("可选的 Toonflow taskId，用于核对要恢复的当前节点任务"),
    }),
    async execute({ taskId }, { signal }) {
      signal?.throwIfAborted();
      if (cancelling.value) throw new Error("任务正在取消，请稍后重试");
      const tasks = savedTasks();
      if (taskId && !tasks.some(task => task.taskId.toLowerCase() === taskId.toLowerCase())) {
        throw new Error("当前节点不存在指定的任务 ID");
      }
      if (generating.value) return { ...getStatus(), resumed: false };
      if (tasks.length && tasks.every(task => task.state === "succeeded" && task.applied)) {
        return { ...getStatus(), resumed: false };
      }
      if (foreignPending.value) {
        throw new Error(remoteRunning.value ? "其他成员正在处理此节点任务，请等待完成" : "该节点有其他成员未完成的生成任务，请等待其恢复或放弃");
      }
      if (!pendingRecovery.value) throw new Error("当前节点没有可恢复的生成任务");
      if (!options || !getPersistence?.()) throw new Error("画布尚未就绪，无法恢复生成任务");
      void resume().catch(error => { if (!lifetime.signal.aborted) showNodeError(error, "生成任务恢复失败"); });
      return { ...getStatus(), resumed: true };
    },
  });
  nodeTools.register({
    name: "cancelGeneration",
    description: "明确放弃当前任务并停止等待，允许之后重新生成；结果未知时须先核对供应商任务。cancellationRequested 表示已发出停止请求，不会删除已有输出，不能保证供应商撤销任务或费用",
    parameters: z.strictObject({}),
    async execute() {
      const cancellationRequested = generating.value || needsRecovery();
      if (cancellationRequested) await cancelGeneration();
      return { ...getStatus(), cancellationRequested };
    },
  });

  function isPending(task: NodeGenerationTask) {
    // ACT: applied 仅在成功后释放任务；替换输出不能放弃仍可能已接单的任务。
    return task.state !== "failed" && task.state !== "cancelled" && (task.state !== "succeeded" || !task.applied);
  }

  function needsRecovery() {
    const tasks = savedTasks();
    return tasks.some(isPending) && tasks.every(task => task.state !== "failed" && task.state !== "cancelled");
  }

  function ownsTask(task: NodeGenerationTask, context: NodePersistenceContext) {
    return task.nodeId === id && task.directory === context.directory && /^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$/i.test(task.taskId)
      && ["image", "video", "audio"].includes(task.mediaType);
  }

  function isTerminalTask(task: NodeGenerationTask) {
    return task.state === "failed" || task.state === "cancelled" || (task.state === "interrupted" && task.resumable === false);
  }

  function markForeignTasks(tasks: readonly NodeGenerationTask[]) {
    const next = new Set(confirmedForeignTasks.value);
    for (const task of tasks) next.add(task.taskId);
    confirmedForeignTasks.value = next;
  }

  function isForeignProbeDenied(failure: unknown) {
    const info = failure as { status?: number; response?: { status?: number } } | null;
    const code = info?.status ?? info?.response?.status;
    return code === 403 && savedTasks().some(unverifiedOwner);
  }

  function submittingNotFoundUntil(task: NodeGenerationTask) {
    if (task.state !== "submitting") return undefined;
    const now = Date.now();
    // 兼顾跨设备时钟偏移与旧画布无 submittedAt 的场景：截止时间受本机当前时间上界约束，避免无限等待。
    const startedAt = typeof task.submittedAt === "number" && Number.isFinite(task.submittedAt)
      ? Math.min(task.submittedAt, now)
      : now;
    const deadline = startedAt + submittingGraceMs;
    return deadline > now ? deadline : undefined;
  }

  function shouldPreserveRecovery(failure: unknown) {
    if (canRetryApply.value) return true;
    const tasks = savedTasks();
    if (!tasks.length || tasks.some(isTerminalTask)) return false;
    const info = failure as { status?: number; response?: { status?: number }; mediaTaskResumable?: boolean; mediaTaskDisconnected?: boolean } | null;
    const code = info?.status ?? info?.response?.status;
    if (code === 403 && isMultiTenantOwner()) return true;
    return info?.mediaTaskResumable === true || info?.mediaTaskDisconnected === true;
  }

  // ACT: 可恢复的中断/下载失败与允许重试结果处理的节点保留原任务，避免取消或再次付费。其余终态失败结束任务，卸载或画布已关闭时保留任务。
  async function release() {
    if (canRetryApply.value) return;
    const tasks = savedTasks().filter(isPending);
    const context = getPersistence?.();
    if (!options || !tasks.length || !context || lifetime.signal.aborted || findNode(id) !== node) return;
    if (tasks.some(foreign)) return;
    for (const task of tasks) {
      task.state = "failed";
      task.resumable = false;
      task.downloadPending = undefined;
    }
    // 清理失败不覆盖原始错误，未落盘时下次打开仍按 ID 复查；归属无效、未证实归属或项目已移动的任务只在本节点结束，不请求服务端取消。
    await Promise.all(tasks.filter(task => ownsTask(task, context) && !unverifiedOwner(task)).map(task => options.ai.cancelMedia(task.directory, task.taskId).catch(() => {})));
    await context.save().catch(() => {});
  }

  function checkTask(task: NodeGenerationTask, context: NodePersistenceContext) {
    lifetime.signal.throwIfAborted();
    if (task.state === "cancelled") throw new DOMException("生成已取消", "AbortError");
    if (findNode(id) !== node || !savedTasks().some(item => item.taskId === task.taskId) || task.directory !== context.directory || getPersistence?.()?.directory !== context.directory) {
      throw new Error("节点或工作区已变化，本次任务结果不再应用");
    }
  }

  function taskOptions(task: NodeGenerationTask, context: NodePersistenceContext, signal: AbortSignal, resuming = false) {
    return {
      taskId: task.taskId, nodeId: id, canvasPath: task.canvasPath,
      isolated: resuming && unverifiedOwner(task),
      notFoundUntil: resuming ? submittingNotFoundUntil(task) : undefined,
      isCancelled: () => task.state === "cancelled",
      async onStatus(value: NodeMediaTaskStatus) {
        // 其他成员停止了本人提交的任务，由本机取消服务端任务。
        if (task.state === "cancelled" && options) await options.ai.cancelMedia(task.directory, task.taskId).catch(() => {});
        checkTask(task, context);
        if (value.nodeId && value.nodeId !== id) throw new Error("生成任务不属于当前节点");
        if (value.canvasPath && value.canvasPath !== task.canvasPath) throw new Error("生成任务的原画布归属不一致");
        // ACT: 每次查询的网络延迟不同，开始时间只往前取，显示的秒数不会倒退。
        if (typeof value.elapsed === "number" && savedTasks()[0]?.taskId === task.taskId) {
          progress.value = { startedAt: Math.min(progress.value?.startedAt ?? Infinity, Date.now() - value.elapsed) };
        }
        const before = JSON.stringify([task.state, task.resumable, task.downloadPending, task.providerData, task.peer]);
        if (value.state) task.state = value.state;
        if (value.resumable !== undefined) task.resumable = value.resumable;
        task.downloadPending = value.downloadPending === true ? true : undefined;
        if (value.providerData !== undefined) task.providerData = value.providerData;
        const currentOwner = ownerId();
        if (unverifiedOwner(task) && currentOwner) task.peer = currentOwner;
        if (before !== JSON.stringify([task.state, task.resumable, task.downloadPending, task.providerData, task.peer])) {
          const current = getPersistence?.();
          if (!current) throw new Error("画布已关闭，无法保存任务状态");
          await current.save(signal);
        }
        if (task.state === "interrupted" && task.resumable === false) {
          throw new Error(value.result?.message || "生成已中断，请重新生成。");
        }
      },
    };
  }

  /** 等待一批任务；任一失败即停止等待其余任务，由失败处理统一取消。 */
  function waitAll<T>(items: readonly NodeGenerationTask[], signal: AbortSignal, wait: (task: NodeGenerationTask, index: number, signal: AbortSignal) => Promise<T>) {
    const batch = new AbortController();
    const waiting = AbortSignal.any([signal, batch.signal]);
    return Promise.all(items.map((task, index) => wait(task, index, waiting).catch(error => {
      batch.abort(error);
      throw error;
    })));
  }

  async function generate<T extends MediaType>(mediaType: T, input: GenerationRequest, signal: AbortSignal, recoveryData?: unknown) {
    const [results] = await generateBatch(mediaType, [{ input, recoveryData }], signal);
    return results!;
  }

  /** 合计报价只确认一次，再并行提交；全部成功才返回各任务结果。 */
  async function generateBatch<T extends MediaType>(mediaType: T, items: readonly { input: GenerationRequest; recoveryData?: unknown }[], signal: AbortSignal) {
    if (!options) throw new Error("节点未提供媒体生成能力");
    if (!items.length) throw new Error("没有可提交的生成任务");
    if (foreignPending.value) {
      throw new Error(remoteRunning.value ? "其他成员正在处理此节点任务，请等待完成" : "该节点有其他成员未完成的生成任务，请等待其恢复或放弃");
    }
    if (needsRecovery()) throw new Error("当前节点仍有未确认的生成任务，已结束该任务，请重新生成");
    const context = execution ? execution.context : getPersistence?.();
    if (!context || items.some(item => item.input.directory !== context.directory)) throw new Error("画布尚未就绪，无法保存生成任务");
    if (!confirmMediaCost) throw new Error("费用提醒尚未就绪，请重新加载页面后再生成");
    const waitingSignal = AbortSignal.any([lifetime.signal, signal]);
    waitingSignal.throwIfAborted();
    // 报价和提交共用同一份参数快照，包含重绘参考图、时长和供应商自定义参数。
    const requests = items.map(item => ({ ...JSON.parse(JSON.stringify(item.input)), mediaType }) as NodeMediaPriceRequest);
    const recoveries = items.map(item => item.recoveryData === undefined ? undefined : JSON.parse(JSON.stringify(item.recoveryData)));
    const first = requests[0]!;
    const getQuote = (request: NodeMediaPriceRequest, quoteSignal: AbortSignal) => options.quote ? options.quote.getQuote(request, quoteSignal)
      : findNodeModel(options.models?.value ?? [], request)?.supportsPrice ? options.ai.getMediaPrice(request, quoteSignal) : Promise.resolve(null);
    const confirmed = await confirmMediaCost(
      { providerId: first.providerId, mediaType,
        providerLabel: getNodeProviderLabel(findNodeModel(options.models?.value ?? [], first) ?? { providerId: first.providerId, providerLabel: "" }) || first.providerId },
      async quoteSignal => sumMediaPrices(await Promise.all(requests.map(request => getQuote(request, quoteSignal)))),
      waitingSignal,
    );
    const current = getPersistence?.();
    if (!confirmed || waitingSignal.aborted || findNode(id) !== node || current?.directory !== context.directory || current.canvasPath !== context.canvasPath) throw costCancelled;
    if (foreignPending.value) {
      throw new Error(remoteRunning.value ? "其他成员正在处理此节点任务，请等待完成" : "该节点有其他成员未完成的生成任务，请等待其恢复或放弃");
    }
    if (needsRecovery()) throw new Error("节点正在生成，请等待完成");
    status.value = "running";
    progress.value = { startedAt: Date.now() };
    const currentOwner = ownerId();
    const submittedAt = Date.now();
    const created = requests.map((request, index): NodeGenerationTask => ({
      taskId: crypto.randomUUID(), directory: context.directory, canvasPath: context.canvasPath, nodeId: id,
      mediaType, providerId: request.providerId, modelId: request.modelId, state: "submitting", submittedAt,
      ...(recoveries[index] === undefined ? {} : { recoveryData: recoveries[index] }),
      ...(currentOwner ? { peer: currentOwner } : {}),
    }));
    savedData.value.mediaTask = created.length === 1 ? created[0] : created;
    const tasks = savedTasks();
    attemptedTaskId = tasks[0]!.taskId;
    if (execution) execution.taskId = tasks[0]!.taskId;
    try { await context.save(waitingSignal); }
    catch (error) {
      for (const task of tasks) if (task.state !== "cancelled") task.state = "failed";
      throw error;
    }
    signal.throwIfAborted();
    for (const task of tasks) checkTask(task, context);
    return waitAll(tasks, signal, async (task, index, requestSignal) => {
      const request = requests[index]!;
      const requestOptions = taskOptions(task, context, waitingSignal);
      try {
        const result = mediaType === "image" ? await options.ai.generateImage(request as NodeImageRequest, requestSignal, requestOptions)
          : mediaType === "video" ? await options.ai.generateVideo(request as NodeVideoRequest, requestSignal, requestOptions)
          : await options.ai.generateAudio(request as NodeAudioRequest, requestSignal, requestOptions);
        checkTask(task, context);
        signal.throwIfAborted();
        return result as Extract<NodeMediaResult, { mediaType: T }>[];
      } catch (error) {
        // 只有明确拒绝接单的响应才能释放任务；断线、超时、冲突和 5xx 仍须先按 ID 复查。
        if (task.state === "submitting" && (error as { mediaTaskRejected?: boolean })?.mediaTaskRejected === true) {
          task.state = "failed";
          task.resumable = false;
          const current = getPersistence?.();
          if (current?.directory === context.directory && findNode(id) === node && savedTasks().some(item => item.taskId === task.taskId)) await current.save();
        }
        throw error;
      }
    });
  }

  async function finish(signal: AbortSignal) {
    const tasks = savedTasks();
    if (!options || !tasks.length) return;
    const context = getPersistence?.();
    if (!context) throw new Error("画布已关闭，生成结果将在重新打开后恢复");
    for (const task of tasks) checkTask(task, context);
    const applied = tasks.map(task => task.applied);
    for (const task of tasks) task.applied = true;
    try { await context.save(signal); }
    catch (error) {
      tasks.forEach((task, index) => { task.applied = applied[index]; });
      throw error;
    }
  }

  async function execute(action: (context?: NodePersistenceContext) => Promise<void>) {
    if (cancelling.value) throw new Error("任务正在取消，请稍后重试");
    if (generating.value) throw new Error("节点正在生成，请等待完成");
    const active = execution = { controller: new AbortController(), context: getPersistence?.(), taskId: needsRecovery() ? savedTasks()[0]?.taskId : undefined };
    status.value = active.taskId || !options?.quote ? "running" : "preparing";
    error.value = "";
    try {
      await action(active.context);
      await finish(AbortSignal.any([lifetime.signal, active.controller.signal]));
      status.value = "succeeded";
    } catch (failure) {
      if (failure === costCancelled || !active.taskId && (active.controller.signal.aborted || lifetime.signal.aborted)) {
        status.value = "idle";
        return;
      }
      if (active.taskId && active.taskId === savedTasks()[0]?.taskId && isForeignProbeDenied(failure)) {
        markForeignTasks(savedTasks());
        status.value = "idle";
        error.value = "";
        return;
      }
      if (active.taskId && active.taskId === savedTasks()[0]?.taskId) {
        if (shouldPreserveRecovery(failure)) attemptedTaskId = active.taskId;
        else await release();
      }
      status.value = "failed";
      const message = (failure as { response?: { data?: { message?: string } } })?.response?.data?.message;
      error.value = failure instanceof Error && failure.name === "AbortError" ? "生成已取消"
        : message || (failure instanceof Error ? failure.message : "生成失败");
      throw failure;
    } finally {
      if (execution === active) {
        execution = undefined;
        progress.value = undefined;
      }
    }
  }

  function resume() {
    if (recovering) return recovering;
    const tasks = savedTasks();
    const context = getPersistence?.();
    if (!options || !tasks.length || !context || !needsRecovery()) return Promise.resolve();
    if (tasks.some(foreign)) {
      return Promise.reject(new Error(remoteRunning.value ? "其他成员正在处理此节点任务，请等待完成" : "该节点有其他成员未完成的生成任务，请等待其恢复或放弃"));
    }
    recoveryController = new AbortController();
    const signal = AbortSignal.any([lifetime.signal, recoveryController.signal]);
    recovering = execute(async () => {
      if (!tasks.every(task => ownsTask(task, context))) throw new Error("保存的生成任务归属无效，无法恢复，请重新生成");
      const results = await waitAll(tasks, signal, (task, _index, waiting) => options.ai.resumeMedia(task.directory, task.taskId, waiting, taskOptions(task, context, signal, true)));
      for (const task of tasks) checkTask(task, context);
      if (tasks.every(task => task.applied)) return;
      const applied = options.recover ? await options.recover(results, tasks, signal) : results[0] ?? [];
      signal.throwIfAborted();
      for (const task of tasks) checkTask(task, context);
      const result = applied[0];
      if (!result || result.mediaType !== tasks[0]!.mediaType) throw new Error("生成任务未返回对应的媒体结果");
      if (result.mediaType === "image") outputs.value.image = { dataType: "IMAGE", value: { url: result.path, mimeType: result.mimeType } };
      else if (result.mediaType === "video") outputs.value.video = { dataType: "VIDEO", value: { url: result.path, mimeType: result.mimeType } };
      else outputs.value.audio = { dataType: "AUDIO", value: { url: result.path, mimeType: result.mimeType } };
    }).finally(() => { recovering = undefined; recoveryController = undefined; });
    return recovering;
  }

  async function run(action: (directory: string) => Promise<void>) {
    if (needsRecovery()) return resume();
    return execute(context => {
      if (options && !context) throw new Error("画布尚未就绪，无法保存生成任务");
      return action(context?.directory ?? "");
    });
  }

  async function cancelGeneration(persist = true) {
    if (cancelling.value) throw new Error("任务正在取消，请稍后重试");
    cancelling.value = true;
    try {
      const tasks = savedTasks();
      const context = getPersistence?.();
      if (options && tasks.length && needsRecovery()) {
        if (!context) throw new Error("工作区已变化，无法取消此节点任务");
        if (isMultiTenantOwner() && tasks.some(foreign)) throw new Error("只能由提交此任务的成员取消或放弃");
        // ACT: 项目移动后的旧任务仅在当前节点放弃，不请求原目录的后台任务。
        if (!canRetryApply.value || tasks.some(unverifiedOwner)) {
          try {
            await Promise.all(tasks.filter(task => task.directory === context.directory && !foreign(task)).map(task => options.ai.cancelMedia(task.directory, task.taskId)));
          } catch (failure) {
            if (isForeignProbeDenied(failure)) {
              markForeignTasks(tasks);
              throw new Error("只能由提交此任务的成员取消或放弃");
            }
            throw failure;
          }
        }
        const current = getPersistence?.();
        if (savedTasks()[0]?.taskId === tasks[0]!.taskId && current?.directory === context.directory && findNode(id) === node) {
          const states = tasks.map(({ state, resumable, downloadPending }) => ({ state, resumable, downloadPending }));
          for (const task of tasks) {
            task.state = "cancelled";
            task.resumable = false;
            task.downloadPending = undefined;
          }
          try { if (persist) await current.save(); }
          catch (error) {
            tasks.forEach((task, index) => Object.assign(task, states[index]));
            throw error;
          }
        }
      }
      recoveryController?.abort();
      execution?.controller.abort();
      cancel();
      await recovering?.catch(() => {});
    } finally {
      cancelling.value = false;
    }
  }

  // 本机归属在协同连上后才确定，连上前带标识的任务暂不复查。
  watch(() => [getPersistence?.()?.canvasPath, ownerId(), savedTasks()[0]?.taskId] as const, ([path]) => {
    const task = savedTasks()[0];
    if (!path || !options || !task || generating.value || foreignPending.value || !needsRecovery() || attemptedTaskId === task.taskId) return;
    attemptedTaskId = task.taskId;
    void resume().catch(error => { if (!lifetime.signal.aborted) showNodeError(error, "生成任务恢复失败"); });
  }, { immediate: true, flush: "post" });
  watch(outputs, () => {
    // 保留用户替换或编辑的输出；未决任务仍须复查完成，不能借此重新提交。他人未决任务不在这里改写。
    if (!generating.value && !foreignPending.value && needsRecovery()) for (const task of savedTasks()) task.applied = true;
  }, { deep: true, flush: "sync" });
  onScopeDispose(() => lifetime.abort());

  return { generating, running, costBlocked, pendingRecovery, pendingApply, pendingDownload, cancelling, progress, run, generate, generateBatch, resume, cancel: cancelGeneration };
}
