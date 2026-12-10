// 流式事件解析主管道处理器：串联物理字节 <frag> 解复用、前台 UTF-8 游标、
// 词法状态机、各后台通道独立拼接解析、增量 JSON、契约归一化、时间线与快照。

import { CheckpointSnapshotStore } from '../checkpoint/snapshot-store';
import { Utf8ByteCursor } from '../encoding/utf8-cursor';
import { FragmentChannelManager } from '../fragment/channel-manager';
import { FragmentFrameScanner, RoutedByte, ScannerStep } from '../fragment/fragment-frame-scanner';
import { IncrementalJsonMachine } from '../json/incremental-json-machine';
import { HybridTagLexer, RawLexerToken } from '../lexer/hybrid-tag-lexer';
import { ContractNormalizer } from '../protocol/contract-normalizer';
import { TimelineSessionEngine } from '../session/timeline-engine';
import {
  DEFAULT_PROCESSOR_CONFIG, ProcessorCheckpointEnvelope, SessionSummary,
  StageCueEvent, StepPushResult, StreamDiagnostic, StreamProcessorConfig,
} from '../types/stream-types';

export interface CompleteStreamRun {
  readonly events: readonly StageCueEvent[];
  readonly diagnostics: readonly StreamDiagnostic[];
  readonly summary: SessionSummary;
}

export class StageCueStreamProcessor {
  public readonly config: StreamProcessorConfig;
  private readonly utf8Cursor: Utf8ByteCursor;
  private readonly jsonMachine: IncrementalJsonMachine;
  private readonly lexer: HybridTagLexer;
  private readonly normalizer: ContractNormalizer;
  private readonly timeline: TimelineSessionEngine;
  private readonly snapshotStore: CheckpointSnapshotStore;
  private readonly scanner: FragmentFrameScanner;
  private readonly channels: FragmentChannelManager;
  private finished = false;
  /** 已进入物理路由的原始字节总数（等于当前物理流消费偏移，与分块/快照无关） */
  private physicalBytesFed = 0;
  /** 全局（前台主轴 + 全部在途后台通道）待定字节峰值 */
  private globalPeakPendingBytes = 0;

  public constructor(partialConfig?: Partial<StreamProcessorConfig>) {
    this.config = { ...DEFAULT_PROCESSOR_CONFIG, ...partialConfig };
    if (!Number.isInteger(this.config.maxPendingBytes) || this.config.maxPendingBytes < 32) {
      throw new Error('maxPendingBytes 必须是不少于 32 的整数');
    }
    if (!Number.isInteger(this.config.maxJsonDepth) || this.config.maxJsonDepth < 2) {
      throw new Error('maxJsonDepth 必须是不少于 2 的整数');
    }
    const channelPendingQuota = this.config.maxChannelPendingBytes ?? 8192;
    if (!Number.isInteger(channelPendingQuota) || channelPendingQuota < 1) {
      throw new Error('maxChannelPendingBytes 必须是不少于 1 的整数');
    }
    this.utf8Cursor = new Utf8ByteCursor();
    this.jsonMachine = new IncrementalJsonMachine(this.config.maxJsonDepth);
    this.lexer = new HybridTagLexer(this.config, this.jsonMachine);
    this.normalizer = new ContractNormalizer();
    this.timeline = new TimelineSessionEngine();
    this.snapshotStore = new CheckpointSnapshotStore();
    this.scanner = new FragmentFrameScanner();
    this.channels = new FragmentChannelManager(this.config);
  }

  public static fromCheckpoint(serializedSnapshot: string, expectedConfig?: Partial<StreamProcessorConfig>): StageCueStreamProcessor {
    const store = new CheckpointSnapshotStore();
    const fullExpected = expectedConfig ? { ...DEFAULT_PROCESSOR_CONFIG, ...expectedConfig } : undefined;
    const envelope = store.parseAndVerify(serializedSnapshot, fullExpected);
    const processor = new StageCueStreamProcessor(envelope.config);
    store.restoreInto(envelope, processor.utf8Cursor, processor.lexer, processor.jsonMachine, processor.timeline);
    processor.restoreFragmentState(envelope);
    return processor;
  }

  public get resumeByteOffset(): number { return this.physicalBytesFed; }
  public get frontPendingBytes(): number { return this.lexer.currentPendingBytes + this.utf8Cursor.pendingByteLength; }
  public get currentPendingBytes(): number { return this.frontPendingBytes + this.channels.totalPendingBytes(); }
  public get peakPendingBytes(): number { return this.globalPeakPendingBytes; }
  public get isFinished(): boolean { return this.finished; }

  public push(chunk: Uint8Array | string): StepPushResult {
    if (this.finished) throw new Error('流已调用 finish() 结束，不能继续写入字节块');
    const bytes = typeof chunk === 'string' ? Buffer.from(chunk, 'utf8') : chunk;
    const stepEvents: StageCueEvent[] = [];
    const stepDiagnostics: StreamDiagnostic[] = [];

    for (let i = 0; i < bytes.length; i += 1) {
      const byte = bytes[i]!;
      const physicalOffset = this.physicalBytesFed;
      this.physicalBytesFed += 1;

      const scanStep = this.scanner.feedByte(byte, physicalOffset);
      this.ingestScanStep(scanStep, stepEvents, stepDiagnostics);

      this.sampleGlobalPeak();
      const budgetDiagnostics = this.channels.enforceBudgets(this.frontPendingBytes);
      this.recordDiagnostics(budgetDiagnostics, stepDiagnostics);
      this.sampleGlobalPeak();
    }
    return {
      events: stepEvents,
      diagnostics: stepDiagnostics,
      currentPendingBytes: this.currentPendingBytes,
      peakPendingBytes: this.peakPendingBytes,
    };
  }

  public finish(): StepPushResult {
    if (this.finished) throw new Error('finish() 不能重复调用');
    this.finished = true;
    const stepEvents: StageCueEvent[] = [];
    const stepDiagnostics: StreamDiagnostic[] = [];
    const eofOffset = this.physicalBytesFed;

    // 1) 扫描器 EOF：释放投机候选标签 / 闭合探针前缀，并报告未闭合 frag 帧
    const scanEof = this.scanner.finishEof(eofOffset);
    const eofBodyKey = scanEof.unclosed?.open.channel ?? this.scanner.currentFrameChannel;
    for (const routed of scanEof.routed) {
      if (routed.route === 'outer') {
        this.feedFrontByte(routed.byte, routed.offset, stepEvents, stepDiagnostics);
      } else if (routed.route === 'frame-body' && eofBodyKey) {
        const bodyStep = this.channels.feedBodyByte(eofBodyKey, routed.byte, routed.offset);
        this.recordDiagnostics(bodyStep.diagnostics, stepDiagnostics);
      }
    }
    this.recordDiagnostics(scanEof.diagnostics, stepDiagnostics);
    if (scanEof.unclosed) this.channels.handleUnclosed(scanEof.unclosed);

    // 2) 前台主轴 UTF-8 尾序列与词法 EOF
    const utf8Tail = this.utf8Cursor.finishEof();
    this.recordDiagnostics(utf8Tail.diagnostics, stepDiagnostics);
    for (const span of utf8Tail.chars) {
      const lexStep = this.lexer.feedChar(span, 0);
      this.recordDiagnostics(lexStep.diagnostics, stepDiagnostics);
      this.processRawTokens(lexStep.tokens, stepEvents, stepDiagnostics);
    }

    const lexTail = this.lexer.finishEof(eofOffset);
    this.recordDiagnostics(lexTail.diagnostics, stepDiagnostics);
    this.processRawTokens(lexTail.tokens, stepEvents, stepDiagnostics);

    // 3) 各后台通道自己的 UTF-8 / 词法 EOF 冲刷与剩余工具事件交付
    const channelTails = this.channels.finishEof(eofOffset);
    for (const tail of channelTails) {
      this.recordDiagnostics(tail.diagnostics, stepDiagnostics);
      this.processRawTokens(tail.tokens, stepEvents, stepDiagnostics, tail.channelId);
    }

    // 4) 收尾配额执法与峰值采样
    this.sampleGlobalPeak();
    const budgetDiagnostics = this.channels.enforceBudgets(this.frontPendingBytes);
    this.recordDiagnostics(budgetDiagnostics, stepDiagnostics);
    this.sampleGlobalPeak();

    // 5) 时间线 EOF 作用域收口
    const timelineTail = this.timeline.finishEof(eofOffset);
    stepEvents.push(...timelineTail.events);
    stepDiagnostics.push(...timelineTail.diagnostics);
    return {
      events: stepEvents,
      diagnostics: stepDiagnostics,
      currentPendingBytes: this.currentPendingBytes,
      peakPendingBytes: this.peakPendingBytes,
    };
  }

  public captureCheckpointEnvelope(): ProcessorCheckpointEnvelope {
    if (this.finished) throw new Error('已结束的流不支持导出中途断点快照');
    return this.snapshotStore.capture(
      this.config,
      this.utf8Cursor,
      this.lexer,
      this.jsonMachine,
      this.timeline,
      {
        scanner: this.scanner.exportSnapshot(),
        manager: this.channels.exportSnapshot(),
        peakPendingBytes: this.globalPeakPendingBytes,
      },
      this.physicalBytesFed,
    );
  }

  public exportCheckpoint(): string {
    return this.snapshotStore.serialize(this.captureCheckpointEnvelope());
  }

  public getSummary(): SessionSummary {
    const summary = this.timeline.buildSummary(this.physicalBytesFed, this.globalPeakPendingBytes);
    return { ...summary, channels: this.channels.buildSummaries() };
  }

  public static runChunks(chunks: Iterable<Uint8Array>, config?: Partial<StreamProcessorConfig>): CompleteStreamRun {
    const processor = new StageCueStreamProcessor(config);
    const events: StageCueEvent[] = [];
    const diagnostics: StreamDiagnostic[] = [];
    for (const chunk of chunks) {
      const step = processor.push(chunk);
      events.push(...step.events);
      diagnostics.push(...step.diagnostics);
    }
    const tail = processor.finish();
    events.push(...tail.events);
    diagnostics.push(...tail.diagnostics);
    return { events, diagnostics, summary: processor.getSummary() };
  }

  private restoreFragmentState(envelope: ProcessorCheckpointEnvelope): void {
    const state = envelope.fragmentState as {
      scanner?: Record<string, unknown>;
      manager?: Record<string, unknown>;
      peakPendingBytes?: number;
    };
    this.scanner.restoreSnapshot(state.scanner ?? {});
    this.channels.restoreSnapshot(state.manager ?? {});
    this.globalPeakPendingBytes = Number(state.peakPendingBytes ?? 0);
    this.physicalBytesFed = envelope.resumeByteOffset;
  }

  private ingestScanStep(
    scanStep: ScannerStep,
    stepEvents: StageCueEvent[],
    stepDiagnostics: StreamDiagnostic[],
  ): void {
    for (const routed of scanStep.routed) {
      if (routed.route === 'outer') {
        this.feedFrontByte(routed.byte, routed.offset, stepEvents, stepDiagnostics);
      } else if (routed.route === 'frame-body') {
        const channelKey = this.scanner.currentFrameChannel;
        if (channelKey) {
          const bodyStep = this.channels.feedBodyByte(channelKey, routed.byte, routed.offset);
          this.recordDiagnostics(bodyStep.diagnostics, stepDiagnostics);
        }
      }
      // frame-header / frame-close 字节属于 <frag> 帧语法，不进入任何内容解码器
    }

    if (scanStep.opened) {
      const openResult = this.channels.openFrame(scanStep.opened);
      this.recordDiagnostics(openResult.diagnostics, stepDiagnostics);
    }

    if (scanStep.closed) {
      const closeStep = this.channels.closeFrame(scanStep.closed);
      this.recordDiagnostics(closeStep.diagnostics, stepDiagnostics);
      this.processRawTokens(closeStep.tokens, stepEvents, stepDiagnostics, scanStep.closed.open.channel ?? undefined);
    }
  }

  private feedFrontByte(
    byte: number,
    physicalOffset: number,
    stepEvents: StageCueEvent[],
    stepDiagnostics: StreamDiagnostic[],
  ): void {
    const utf8Step = this.utf8Cursor.feedByteAt(byte, physicalOffset);
    if (utf8Step.diagnostics.length > 0) {
      this.recordDiagnostics(utf8Step.diagnostics, stepDiagnostics);
    }
    if (utf8Step.chars.length === 0) {
      this.lexer.observeExternalPending(this.utf8Cursor.pendingByteLength);
      return;
    }
    for (let c = 0; c < utf8Step.chars.length; c += 1) {
      const span = utf8Step.chars[c]!;
      const extraPending = c === utf8Step.chars.length - 1 ? this.utf8Cursor.pendingByteLength : 0;
      const lexStep = this.lexer.feedChar(span, extraPending);
      if (lexStep.diagnostics.length > 0) {
        this.recordDiagnostics(lexStep.diagnostics, stepDiagnostics);
      }
      this.processRawTokens(lexStep.tokens, stepEvents, stepDiagnostics);
    }
  }

  private sampleGlobalPeak(): void {
    const total = this.currentPendingBytes;
    if (total > this.globalPeakPendingBytes) this.globalPeakPendingBytes = total;
  }

  private recordDiagnostics(diagnostics: readonly StreamDiagnostic[], stepDiagnostics: StreamDiagnostic[]): void {
    if (diagnostics.length === 0) return;
    this.timeline.recordExternalDiagnostics(diagnostics);
    stepDiagnostics.push(...diagnostics);
  }

  private processRawTokens(
    rawTokens: readonly RawLexerToken[],
    stepEvents: StageCueEvent[],
    stepDiagnostics: StreamDiagnostic[],
    sourceChannel?: string,
  ): void {
    for (const rawToken of rawTokens) {
      const normalized = this.normalizer.normalize(
        rawToken,
        this.timeline.activeCueMode,
        this.timeline.activeCueId,
        sourceChannel,
      );
      if (normalized.diagnostics.length > 0) {
        this.timeline.recordExternalDiagnostics(normalized.diagnostics);
        stepDiagnostics.push(...normalized.diagnostics);
      }
      for (const domainToken of normalized.domainTokens) {
        const applied = this.timeline.applyToken(domainToken);
        stepEvents.push(...applied.events);
        stepDiagnostics.push(...applied.diagnostics);
      }
    }
  }
}

// 重新导出供测试/外部编排使用的路由类型
export type { RoutedByte };
