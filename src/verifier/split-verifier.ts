// 任意切分调度构造器与多切分流式输出等价性、峰值缓冲及断点续解核验引擎

import { CompleteStreamRun, StageCueStreamProcessor } from '../pipeline/stream-processor';
import {
  DEFAULT_PROCESSOR_CONFIG, SessionSummary, StageCueEvent,
  StreamDiagnostic, StreamProcessorConfig,
} from '../types/stream-types';

export type SplitScheduleKind = 'whole' | 'single-byte' | 'half-tag' | 'utf8-mid-char' | 'burst-jitter' | 'checkpoint-resume';

export interface ScheduleCheckDetail {
  readonly schedule: SplitScheduleKind;
  readonly chunkCount: number;
  readonly peakPendingBytes: number;
  readonly withinPendingBudget: boolean;
  readonly eventsEquivalent: boolean;
  readonly diagnosticsEquivalent: boolean;
  readonly summaryEquivalent: boolean;
  readonly firstMismatchReason?: string;
}

export interface SplitVerificationReport {
  readonly passed: boolean;
  readonly inputByteLength: number;
  readonly maxPendingBytes: number;
  readonly baselineEventCount: number;
  readonly baselineDiagnosticCount: number;
  readonly baselineFinalDigest: string;
  readonly baselinePeakPendingBytes: number;
  readonly schedules: readonly ScheduleCheckDetail[];
}

export function buildChunkSchedule(input: Uint8Array, kind: Exclude<SplitScheduleKind, 'checkpoint-resume'>, seed = 20261210): Uint8Array[] {
  if (input.length === 0) return [];
  if (kind === 'whole') return [input];

  if (kind === 'single-byte') {
    const out: Uint8Array[] = [];
    for (let i = 0; i < input.length; i += 1) out.push(input.subarray(i, i + 1));
    return out;
  }
  if (kind === 'half-tag') {
    const cutPoints = new Set<number>();
    const triggers = new Set<number>([0x3c, 0x2f, 0x3d, 0x22, 0x5d, 0x7d, 0x5c, 0x26, 0x40]);
    for (let i = 0; i < input.length - 1; i += 1) {
      if (triggers.has(input[i]!)) {
        cutPoints.add(i + 1);
        if (i + 2 < input.length) cutPoints.add(i + 2);
      }
    }
    return sliceByCutPoints(input, cutPoints);
  }
  if (kind === 'utf8-mid-char') {
    const cutPoints = new Set<number>();
    for (let i = 0; i < input.length - 1; i += 1) {
      const b = input[i]!;
      if (b >= 0x80) cutPoints.add(i + 1);
      else if (b === 0x5c && i + 3 < input.length && input[i + 1] === 0x75) cutPoints.add(i + 3);
    }
    return sliceByCutPoints(input, cutPoints);
  }

  const out: Uint8Array[] = [];
  let state = seed >>> 0 || 1;
  let offset = 0;
  let trickleTurn = true;
  while (offset < input.length) {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    const rand = state >>> 0;
    const step = trickleTurn ? (rand % 3) + 1 : (rand % 193) + 32;
    trickleTurn = !trickleTurn;
    const next = Math.min(input.length, offset + step);
    out.push(input.subarray(offset, next));
    offset = next;
  }
  return out;
}

function sliceByCutPoints(input: Uint8Array, cuts: Set<number>): Uint8Array[] {
  const sorted = Array.from(cuts).filter((idx) => idx > 0 && idx < input.length).sort((a, b) => a - b);
  if (sorted.length === 0) {
    const mid = Math.max(1, Math.floor(input.length / 2));
    return [input.subarray(0, mid), input.subarray(mid)];
  }
  const chunks: Uint8Array[] = [];
  let prev = 0;
  for (const idx of sorted) {
    chunks.push(input.subarray(prev, idx));
    prev = idx;
  }
  if (prev < input.length) chunks.push(input.subarray(prev));
  return chunks;
}

export function runWithCheckpoints(
  input: Uint8Array,
  checkpointOffsets: readonly number[],
  config?: Partial<StreamProcessorConfig>,
): { readonly run: CompleteStreamRun; readonly chunkCount: number } {
  const validCuts = Array.from(new Set(checkpointOffsets)).filter((n) => n > 0 && n < input.length).sort((a, b) => a - b);
  let processor = new StageCueStreamProcessor(config);
  const events: StageCueEvent[] = [];
  const diagnostics: StreamDiagnostic[] = [];
  let prev = 0;
  let chunkCount = 0;

  for (const cut of validCuts) {
    const step = processor.push(input.subarray(prev, cut));
    events.push(...step.events);
    diagnostics.push(...step.diagnostics);
    chunkCount += 1;

    const serialized = processor.exportCheckpoint();
    processor = StageCueStreamProcessor.fromCheckpoint(serialized, config);
    if (processor.resumeByteOffset !== cut) {
      throw new Error(`快照恢复字节偏移异常：期望 ${cut}，实际 ${processor.resumeByteOffset}`);
    }
    prev = processor.resumeByteOffset;
  }

  for (let pos = prev; pos < input.length; pos += 3) {
    const step = processor.push(input.subarray(pos, Math.min(input.length, pos + 3)));
    events.push(...step.events);
    diagnostics.push(...step.diagnostics);
    chunkCount += 1;
  }

  const tail = processor.finish();
  events.push(...tail.events);
  diagnostics.push(...tail.diagnostics);
  return { run: { events, diagnostics, summary: processor.getSummary() }, chunkCount };
}

function compareArrays<T>(label: string, baseline: readonly T[], candidate: readonly T[]): string | undefined {
  if (baseline.length !== candidate.length) return `${label}总数不一致：基线=${baseline.length}，当前=${candidate.length}`;
  for (let i = 0; i < baseline.length; i += 1) {
    const a = JSON.stringify(baseline[i]);
    const b = JSON.stringify(candidate[i]);
    if (a !== b) return `第 ${i + 1} 条${label}不一致：基线=${a}，当前=${b}`;
  }
  return undefined;
}

function compareSummaries(baseline: SessionSummary, candidate: SessionSummary): string | undefined {
  return JSON.stringify(baseline) === JSON.stringify(candidate)
    ? undefined
    : `会话摘要或回放索引不一致（基线=${baseline.finalStateDigest}，当前=${candidate.finalStateDigest}）`;
}

/**
 * 触发后系统已执行确定性恢复/隔离的预算类诊断：
 * - BUFFER_LIMIT_EXCEEDED：前台主轴自身越线后的全流同步恢复；
 * - FRAG_GLOBAL_PENDING_EVICTION：全局配额竞争熔断最大后台通道；
 * - FRAG_CHANNEL_PENDING_LIMIT：单通道待定配额隔离。
 * 出现这些诊断时，峰值允许记录越线瞬间的高水位（与既有 BUFFER_LIMIT_EXCEEDED 语义一致）。
 */
const BUDGET_HANDLING_CODES = new Set<string>([
  'BUFFER_LIMIT_EXCEEDED',
  'FRAG_GLOBAL_PENDING_EVICTION',
  'FRAG_CHANNEL_PENDING_LIMIT',
]);

export class SplitEquivalenceVerifier {
  public verifyAllSchedules(input: Uint8Array, partialConfig?: Partial<StreamProcessorConfig>): SplitVerificationReport {
    const config: StreamProcessorConfig = { ...DEFAULT_PROCESSOR_CONFIG, ...partialConfig };
    const baseline = StageCueStreamProcessor.runChunks(buildChunkSchedule(input, 'whole'), config);
    const scheduleKinds: Array<Exclude<SplitScheduleKind, 'checkpoint-resume'>> = ['whole', 'single-byte', 'half-tag', 'utf8-mid-char', 'burst-jitter'];
    const details: ScheduleCheckDetail[] = [];

    for (const kind of scheduleKinds) {
      const chunks = buildChunkSchedule(input, kind);
      const run = StageCueStreamProcessor.runChunks(chunks, config);
      details.push(this.inspectCandidate(kind, chunks.length, config.maxPendingBytes, baseline, run));
    }

    const checkpointCuts = this.selectInterestingCheckpointOffsets(input);
    const resumed = runWithCheckpoints(input, checkpointCuts, config);
    details.push(this.inspectCandidate('checkpoint-resume', resumed.chunkCount, config.maxPendingBytes, baseline, resumed.run));

    const passed = details.every((d) => d.withinPendingBudget && d.eventsEquivalent && d.diagnosticsEquivalent && d.summaryEquivalent);
    return {
      passed,
      inputByteLength: input.length,
      maxPendingBytes: config.maxPendingBytes,
      baselineEventCount: baseline.events.length,
      baselineDiagnosticCount: baseline.diagnostics.length,
      baselineFinalDigest: baseline.summary.finalStateDigest,
      baselinePeakPendingBytes: baseline.summary.peakPendingBytes,
      schedules: details,
    };
  }

  private inspectCandidate(schedule: SplitScheduleKind, chunkCount: number, maxPendingBytes: number, baseline: CompleteStreamRun, candidate: CompleteStreamRun): ScheduleCheckDetail {
    const eventDiff = compareArrays('事件', baseline.events, candidate.events);
    const diagDiff = compareArrays('诊断', baseline.diagnostics, candidate.diagnostics);
    const summaryDiff = compareSummaries(baseline.summary, candidate.summary);
    const hasBudgetHandling = candidate.diagnostics.some((d) => BUDGET_HANDLING_CODES.has(d.code));
    const withinPendingBudget = hasBudgetHandling || candidate.summary.peakPendingBytes <= maxPendingBytes;
    const budgetDiff = withinPendingBudget ? undefined : `峰值待定缓冲 ${candidate.summary.peakPendingBytes} 超过预算 ${maxPendingBytes}`;
    const firstMismatchReason = budgetDiff ?? eventDiff ?? diagDiff ?? summaryDiff;
    return {
      schedule, chunkCount, peakPendingBytes: candidate.summary.peakPendingBytes, withinPendingBudget,
      eventsEquivalent: !eventDiff, diagnosticsEquivalent: !diagDiff, summaryEquivalent: !summaryDiff,
      ...(firstMismatchReason ? { firstMismatchReason } : {}),
    };
  }

  private selectInterestingCheckpointOffsets(input: Uint8Array): number[] {
    const cuts = new Set<number>();
    const add = (n: number): void => { if (Number.isInteger(n) && n > 0 && n < input.length) cuts.add(n); };

    let sawContinuation = false;
    let sawEqual = false;
    let sawColon = false;
    let sawUnicodeEscape = false;
    let sawTagLt = false;
    for (let i = 1; i < input.length - 1; i += 1) {
      const b = input[i]!;
      if (!sawContinuation && b >= 0x80 && b <= 0xbf) { add(i); sawContinuation = true; }
      if (!sawEqual && b === 0x3d) { add(i); sawEqual = true; }
      if (!sawColon && b === 0x3a) { add(i + 1); sawColon = true; }
      if (!sawUnicodeEscape && b === 0x5c && input[i + 1] === 0x75 && i + 3 < input.length) {
        add(i + 3); // 落在 \uXXXX 十六进制中途
        sawUnicodeEscape = true;
      }
      if (!sawTagLt && b === 0x3c && i > 40) { add(i + 1); sawTagLt = true; } // 某个标签 '<' 之后
    }
    if (input.length > 8) {
      add(Math.floor(input.length / 4));
      add(Math.floor(input.length / 3));
      add(Math.floor((input.length * 2) / 3));
      add(Math.floor((input.length * 3) / 4));
    }
    // 限制断点数量，避免多次快照编排的开销随样本线性放大
    return Array.from(cuts).sort((a, b) => a - b).slice(0, 10);
  }
}
