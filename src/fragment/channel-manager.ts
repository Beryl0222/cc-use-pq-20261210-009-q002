// 后台 <frag> 逻辑通道管理器：
// 每个 channel 持有彼此独立的 UTF-8 游标、增量 JSON 状态机与混合标签词法器，
// 负责同通道分片序号校验、拼接还原、物理偏移映射、通道级隔离/恢复以及
// 单通道配额与全局 maxPendingBytes 竞争时的确定性熔断。

import { Utf8ByteCursor } from '../encoding/utf8-cursor';
import { IncrementalJsonMachine } from '../json/incremental-json-machine';
import { HybridTagLexer, RawLexerToken } from '../lexer/hybrid-tag-lexer';
import {
  ByteSpan, DiagnosticCode, FragmentChannelSummary, StreamDiagnostic,
  StreamProcessorConfig, Utf8CursorSnapshot,
} from '../types/stream-types';
import {
  FragFrameCloseInfo, FragFrameOpenInfo, FragFrameUnclosedInfo,
} from './fragment-frame-scanner';

/** 通道内恢复哨兵（与前台 @@CUE-SYNC@@ 行首屏障同形，字节级 KMP 跨 frag 匹配） */
const CHANNEL_SYNC_PATTERN = [
  0x40, 0x40, // @@
  0x43, 0x55, 0x45, // CUE
  0x2d, // -
  0x53, 0x59, 0x4e, 0x43, // SYNC
  0x40, 0x40, // @@
  0x0a, // \n
];
// @@CUE-SYNC@@\n（共 13 字节）
const DEFAULT_CHANNEL_PENDING_BYTES = 8192;

function buildKmpTable(pattern: readonly number[]): readonly number[] {
  const table = new Array<number>(pattern.length).fill(0);
  let prefixLen = 0;
  for (let i = 1; i < pattern.length; i += 1) {
    while (prefixLen > 0 && pattern[i] !== pattern[prefixLen]) prefixLen = table[prefixLen - 1]!;
    if (pattern[i] === pattern[prefixLen]) prefixLen += 1;
    table[i] = prefixLen;
  }
  return table;
}

const SYNC_KMP_TABLE = buildKmpTable(CHANNEL_SYNC_PATTERN);

/** 通道拼接载荷中出现即触发通道级隔离的记录结构故障码 */
const FRAME_FAULT_CODES: ReadonlySet<DiagnosticCode> = new Set<DiagnosticCode>([
  'JSON_SYNTAX_ERROR',
  'JSON_DEPTH_EXCEEDED',
  'LEXER_MALFORMED_TAG',
  'LEXER_UNCLOSED_TAG_AT_EOF',
  'LEXER_UNCLOSED_TOOL_EVENT_AT_EOF',
  'LEXER_UNCLOSED_RAW_AT_EOF',
  'LEXER_UNCLOSED_COMMENT_AT_EOF',
]);

interface BodySegment {
  /** 该帧载荷在通道拼接坐标中的起点（含） */
  concatStart: number;
  /** 该帧载荷在通道拼接坐标中的终点（不含），随字节喂入增长 */
  concatEnd: number;
  /** 该帧载荷首字节在原始物理流中的偏移 */
  readonly physStart: number;
  /** 贡献该段的 frag 开标签 '<' 物理偏移 */
  readonly frameOpenStart: number;
  /** 贡献该段的 frag 闭标签结束 '>' 物理偏移（帧闭合时回填） */
  frameEnd: number;
}

export interface ChannelByteStep {
  readonly diagnostics: readonly StreamDiagnostic[];
}

export interface ChannelFrameStep {
  readonly tokens: readonly RawLexerToken[];
  readonly diagnostics: readonly StreamDiagnostic[];
}

export interface ChannelTailResult extends ChannelFrameStep {
  readonly channelId: string;
}

interface SyncProbeState {
  matched: number;
  /** 当前匹配前缀首字节的物理偏移（哨兵可跨多个 frag 帧，物理上不连续） */
  matchStartOffset: number;
}

interface SyncHit {
  readonly startOffset: number;
  readonly endOffset: number;
}

export class FragmentChannel {
  public readonly channelId: string;
  public readonly order: number;
  public status: 'active' | 'isolated' = 'active';
  public lastSeq: number | null = null;
  public acceptedFrameCount = 0;
  public toolEventCount = 0;
  public readonly emittedToolIds: string[] = [];
  public peakPendingBytes = 0;
  public isolationCount = 0;
  public recoveryCount = 0;
  public isolationCode?: DiagnosticCode;
  public isolationSpan?: ByteSpan;

  public utf8: Utf8ByteCursor;
  public json: IncrementalJsonMachine;
  public lexer: HybridTagLexer;
  public segments: BodySegment[] = [];
  public concatLength = 0;
  public lastPhysicalEnd = 0;
  public pendingFrame: FragFrameOpenInfo | null = null;
  public currentSegment: BodySegment | null = null;
  public frameTokens: RawLexerToken[] = [];
  public frameFaultCode?: DiagnosticCode;
  public readonly syncProbe: SyncProbeState = { matched: 0, matchStartOffset: 0 };

  private readonly maxJsonDepth: number;
  private readonly channelLexerConfig: StreamProcessorConfig;

  public constructor(channelId: string, order: number, config: StreamProcessorConfig) {
    this.channelId = channelId;
    this.order = order;
    this.maxJsonDepth = config.maxJsonDepth;
    // 通道词法器内部的缓冲溢出保护关闭：配额统一由 ChannelManager 按
    // “单通道配额 + 全局红线” 规则执行通道级隔离，避免误入前台式全流重同步。
    this.channelLexerConfig = { ...config, maxPendingBytes: Number.MAX_SAFE_INTEGER };
    this.utf8 = new Utf8ByteCursor();
    this.json = new IncrementalJsonMachine(config.maxJsonDepth);
    this.lexer = new HybridTagLexer(this.channelLexerConfig, this.json);
  }

  public pendingBytes(): number {
    return this.lexer.currentPendingBytes + this.utf8.pendingByteLength;
  }

  public assemblyPhysicalSpan(): ByteSpan | undefined {
    const first = this.segments[0];
    if (first) return { startByteOffset: first.frameOpenStart, endByteOffset: Math.max(this.lastPhysicalEnd, first.frameOpenStart + 1) };
    if (this.pendingFrame) return { startByteOffset: this.pendingFrame.openStart, endByteOffset: Math.max(this.lastPhysicalEnd, this.pendingFrame.openEnd) };
    return undefined;
  }

  /** 丢弃当前通道全部在途解析状态，重建独立解码器/词法器/JSON 机与偏移映射 */
  public resetAssembly(): void {
    this.utf8 = new Utf8ByteCursor();
    this.json = new IncrementalJsonMachine(this.maxJsonDepth);
    this.lexer = new HybridTagLexer(this.channelLexerConfig, this.json);
    this.segments = [];
    this.concatLength = 0;
    this.currentSegment = null;
    this.frameTokens = [];
    this.frameFaultCode = undefined;
    this.syncProbe.matched = 0;
    this.syncProbe.matchStartOffset = 0;
  }

  /** 拼接坐标偏移 -> 原始物理流偏移 */
  public mapConcatToPhysical(concatOffset: number): number {
    for (const seg of this.segments) {
      if (concatOffset >= seg.concatStart && concatOffset <= seg.concatEnd) {
        return seg.physStart + (concatOffset - seg.concatStart);
      }
    }
    const last = this.segments[this.segments.length - 1];
    if (last) {
      // 越界（如排他终点）按最后一段线性外推，不使用可能仍是开标签临时值的 frameEnd 钳制
      return last.physStart + (concatOffset - last.concatStart);
    }
    return concatOffset;
  }

  public segmentContaining(concatOffset: number): BodySegment | undefined {
    for (const seg of this.segments) {
      if (concatOffset >= seg.concatStart && concatOffset <= seg.concatEnd) return seg;
    }
    return this.segments[this.segments.length - 1];
  }

  public exportSnapshot(): Record<string, unknown> {
    return {
      channelId: this.channelId,
      order: this.order,
      status: this.status,
      lastSeq: this.lastSeq,
      acceptedFrameCount: this.acceptedFrameCount,
      toolEventCount: this.toolEventCount,
      emittedToolIds: [...this.emittedToolIds],
      peakPendingBytes: this.peakPendingBytes,
      isolationCount: this.isolationCount,
      recoveryCount: this.recoveryCount,
      isolationCode: this.isolationCode ?? null,
      isolationSpan: this.isolationSpan ? { ...this.isolationSpan } : null,
      concatLength: this.concatLength,
      lastPhysicalEnd: this.lastPhysicalEnd,
      syncMatched: this.syncProbe.matched,
      syncMatchStart: this.syncProbe.matchStartOffset,
      segments: this.segments.map((s) => ({ ...s })),
      pendingFrame: this.pendingFrame ? structuredClone(this.pendingFrame) : null,
      currentSegment: this.currentSegment ? { ...this.currentSegment } : null,
      frameTokens: structuredClone(this.frameTokens),
      frameFaultCode: this.frameFaultCode ?? null,
      utf8State: this.utf8.exportSnapshot(),
      jsonState: this.json.exportSnapshot(),
      lexerState: this.lexer.exportSnapshot(),
    };
  }

  public static restore(raw: Record<string, unknown>, config: StreamProcessorConfig): FragmentChannel {
    const ch = new FragmentChannel(String(raw.channelId), Number(raw.order ?? 0), config);
    ch.status = raw.status === 'isolated' ? 'isolated' : 'active';
    ch.lastSeq = raw.lastSeq === null || raw.lastSeq === undefined ? null : Number(raw.lastSeq);
    ch.acceptedFrameCount = Number(raw.acceptedFrameCount ?? 0);
    ch.toolEventCount = Number(raw.toolEventCount ?? 0);
    ch.emittedToolIds.push(...((raw.emittedToolIds as string[]) ?? []));
    ch.peakPendingBytes = Number(raw.peakPendingBytes ?? 0);
    ch.isolationCount = Number(raw.isolationCount ?? 0);
    ch.recoveryCount = Number(raw.recoveryCount ?? 0);
    ch.isolationCode = (raw.isolationCode as DiagnosticCode | null) ?? undefined;
    ch.isolationSpan = raw.isolationSpan ? { ...(raw.isolationSpan as ByteSpan) } : undefined;
    ch.concatLength = Number(raw.concatLength ?? 0);
    ch.lastPhysicalEnd = Number(raw.lastPhysicalEnd ?? 0);
    ch.syncProbe.matched = Number(raw.syncMatched ?? 0);
    ch.syncProbe.matchStartOffset = Number(raw.syncMatchStart ?? 0);
    ch.segments = ((raw.segments as BodySegment[]) ?? []).map((s) => ({ ...s }));
    ch.pendingFrame = raw.pendingFrame ? structuredClone(raw.pendingFrame as FragFrameOpenInfo) : null;
    // currentSegment 必须与 segments 表中当前开帧对应的是同一引用，否则流式更新不会反映到映射表
    ch.currentSegment = raw.currentSegment && ch.segments.length > 0 ? ch.segments[ch.segments.length - 1]! : null;
    ch.frameTokens = structuredClone((raw.frameTokens as RawLexerToken[]) ?? []);
    ch.frameFaultCode = (raw.frameFaultCode as DiagnosticCode | null) ?? undefined;
    ch.utf8.restoreSnapshot(raw.utf8State as Utf8CursorSnapshot);
    ch.json.restoreSnapshot(raw.jsonState as Record<string, unknown>);
    ch.lexer.restoreSnapshot(raw.lexerState as Record<string, unknown>);
    return ch;
  }
}

export class FragmentChannelManager {
  private readonly config: StreamProcessorConfig;
  private readonly channels = new Map<string, FragmentChannel>();
  private orderCounter = 0;

  public constructor(config: StreamProcessorConfig) {
    this.config = config;
  }

  public get channelIds(): readonly string[] { return Array.from(this.channels.keys()); }

  public hasChannels(): boolean { return this.channels.size > 0; }

  /**
   * 处理一个 <frag> 开标签。返回该帧载荷应路由到的通道键（null 表示整帧无法归属、
   * 载荷丢弃），以及开标签阶段立即产生的通道级诊断。
   */
  public openFrame(info: FragFrameOpenInfo): { bodyKey: string | null; diagnostics: StreamDiagnostic[] } {
    if (!info.channel) {
      return {
        bodyKey: null,
        diagnostics: [this.fragmentDiag(
          'FRAG_HEADER_INVALID', 'error', info.openStart, info.openEnd,
          `<frag> 帧缺少合法 channel 属性（seq="${info.seqRaw || '缺失'}"），无法归属后台通道，整帧已丢弃`,
        )],
      };
    }

    const ch = this.getOrCreate(info.channel);
    const headerSpan: ByteSpan = { startByteOffset: info.openStart, endByteOffset: info.openEnd };

    if (info.seq === null) {
      const diag = this.fragmentDiag(
        'FRAG_HEADER_INVALID', 'error', info.openStart, info.openEnd,
        `通道 ${ch.channelId} 的 <frag> seq 属性残缺或非法（seq="${info.seqRaw || '缺失'}"，须为从 1 起的正整数），通道进入隔离`,
        ch.channelId,
      );
      this.isolate(ch, 'FRAG_HEADER_INVALID', headerSpan);
      ch.pendingFrame = info;
      return { bodyKey: ch.channelId, diagnostics: [diag] };
    }

    if (info.resync) {
      const wasIsolated = ch.status === 'isolated';
      ch.status = 'active';
      ch.lastSeq = info.seq;
      ch.acceptedFrameCount += 1;
      ch.pendingFrame = info;
      ch.resetAssembly();
      ch.pendingFrame = info;
      ch.recoveryCount += wasIsolated ? 1 : 0;
      const diag = this.fragmentDiag(
        'FRAG_CHANNEL_RESYNC', 'warning', info.openStart, info.openEnd,
        wasIsolated
          ? `通道 ${ch.channelId} 读到 resync="true" 恢复起点（seq=${info.seq}），解除隔离并重新接纳`
          : `通道 ${ch.channelId} 经 resync="true" 建立新的拼接起点（seq=${info.seq}）`,
        ch.channelId,
      );
      return { bodyKey: ch.channelId, diagnostics: [diag] };
    }

    if (ch.status === 'isolated') {
      // 隔离期间只认通道自己的恢复起点（resync 属性或通道内哨兵）；普通帧仅做探针扫描
      ch.pendingFrame = info;
      return { bodyKey: ch.channelId, diagnostics: [] };
    }

    if (ch.lastSeq === null) {
      if (info.seq !== 1) {
        const diag = this.fragmentDiag(
          'FRAG_SEQ_GAP', 'error', info.openStart, info.openEnd,
          `通道 ${ch.channelId} 首个 <frag> seq 必须从 1 起，实际 seq=${info.seq}，序号断档，通道进入隔离`,
          ch.channelId,
        );
        this.isolate(ch, 'FRAG_SEQ_GAP', headerSpan);
        ch.pendingFrame = info;
        return { bodyKey: ch.channelId, diagnostics: [diag] };
      }
      ch.lastSeq = 1;
      ch.acceptedFrameCount += 1;
      ch.pendingFrame = info;
      return { bodyKey: ch.channelId, diagnostics: [] };
    }

    const expected = ch.lastSeq + 1;
    if (info.seq > expected) {
      const diag = this.fragmentDiag(
        'FRAG_SEQ_GAP', 'error', info.openStart, info.openEnd,
        `通道 ${ch.channelId} 分片序号断档：期望 seq=${expected}，实际 seq=${info.seq}（缺失 ${info.seq - expected} 帧），通道进入隔离`,
        ch.channelId,
      );
      this.isolate(ch, 'FRAG_SEQ_GAP', headerSpan);
      ch.pendingFrame = info;
      return { bodyKey: ch.channelId, diagnostics: [diag] };
    }
    if (info.seq < expected) {
      const diag = this.fragmentDiag(
        'FRAG_SEQ_DUPLICATE', 'error', info.openStart, info.openEnd,
        `通道 ${ch.channelId} 分片序号重号/乱序：期望 seq=${expected}，实际 seq=${info.seq}，通道进入隔离`,
        ch.channelId,
      );
      this.isolate(ch, 'FRAG_SEQ_DUPLICATE', headerSpan);
      ch.pendingFrame = info;
      return { bodyKey: ch.channelId, diagnostics: [diag] };
    }

    ch.lastSeq = info.seq;
    ch.acceptedFrameCount += 1;
    ch.pendingFrame = info;
    return { bodyKey: ch.channelId, diagnostics: [] };
  }

  /** 喂入一个属于当前 frag 帧的载荷字节（物理偏移用于区间映射与诊断） */
  public feedBodyByte(channelKey: string, byte: number, physicalOffset: number): ChannelByteStep {
    const ch = this.channels.get(channelKey);
    if (!ch) return { diagnostics: [] };
    ch.lastPhysicalEnd = physicalOffset + 1;

    const syncHit = this.advanceSyncProbe(ch, byte, physicalOffset);
    const diagnostics: StreamDiagnostic[] = [];

    if (ch.status === 'isolated') {
      // 隔离期间解析器已摘除，仅用字节级哨兵探针寻找该通道自己的恢复起点
      if (syncHit) {
        diagnostics.push(this.recoverViaMarker(ch, syncHit));
      }
      return { diagnostics };
    }

    // 活跃通道：惰性建立当前帧的拼接->物理段映射
    if (!ch.currentSegment && ch.pendingFrame) {
      const seg: BodySegment = {
        concatStart: ch.concatLength,
        concatEnd: ch.concatLength,
        physStart: physicalOffset,
        frameOpenStart: ch.pendingFrame.openStart,
        frameEnd: ch.pendingFrame.openEnd,
      };
      ch.currentSegment = seg;
      ch.segments.push(seg);
    }

    // 先记账当前字节，保证字符/JSON 诊断重映射排他终点时段范围已覆盖该字节
    ch.concatLength += 1;
    if (ch.currentSegment) ch.currentSegment.concatEnd = ch.concatLength;

    const utf8Step = ch.utf8.feedByte(byte & 0xff);
    for (const d of utf8Step.diagnostics) diagnostics.push(this.remapDiagnostic(ch, d));

    for (let ci = 0; ci < utf8Step.chars.length; ci += 1) {
      const span = utf8Step.chars[ci]!;
      const extraPending = ci === utf8Step.chars.length - 1 ? ch.utf8.pendingByteLength : 0;
      const lexStep = ch.lexer.feedChar(span, extraPending);
      for (const d of lexStep.diagnostics) {
        const remapped = this.remapDiagnostic(ch, d);
        diagnostics.push(remapped);
        if (FRAME_FAULT_CODES.has(remapped.code) && ch.frameFaultCode === undefined) ch.frameFaultCode = remapped.code;
      }
      for (const token of lexStep.tokens) {
        // 通道内 @@CUE-SYNC@@ 由管理器字节级探针统一处置，词法器的同步令牌不进入全局事件流
        if (token.kind === 'sync_marker') continue;
        ch.frameTokens.push(token);
        if (token.kind === 'tool_event' && !token.jsonOk && ch.frameFaultCode === undefined) {
          ch.frameFaultCode = 'JSON_SYNTAX_ERROR';
        }
      }
    }

    const pending = ch.pendingBytes();
    if (pending > ch.peakPendingBytes) ch.peakPendingBytes = pending;

    if (syncHit) {
      // 通道内哨兵构成该通道自身的硬屏障：丢弃屏障前未刷出的帧内令牌与在途解析状态，
      // pendingFrame 保留，随后到达的字节以全新拼接坐标继续映射到同一物理帧。
      const frame = ch.pendingFrame;
      ch.resetAssembly();
      ch.pendingFrame = frame;
    }

    return { diagnostics };
  }

  /** frag 帧闭合：回填物理帧区间并把该帧累积的词法令牌按物理区间重映射后交付 */
  public closeFrame(info: FragFrameCloseInfo): ChannelFrameStep {
    const channelId = info.open.channel ?? '';
    const ch = this.channels.get(channelId);
    if (!ch) return { tokens: [], diagnostics: [] };

    const frameSpan: ByteSpan = { startByteOffset: info.open.openStart, endByteOffset: info.end };
    if (ch.currentSegment) {
      ch.currentSegment.frameEnd = info.end;
      ch.currentSegment.concatEnd = ch.concatLength;
    }
    if (ch.status === 'isolated') {
      ch.frameTokens = [];
      ch.frameFaultCode = undefined;
      ch.currentSegment = null;
      ch.pendingFrame = null;
      return { tokens: [], diagnostics: [] };
    }

    const tokens = ch.frameTokens.splice(0).map((token) => this.remapToken(ch, token));
    let recordFault = ch.frameFaultCode;
    for (const token of tokens) {
      if (token.kind === 'tool_event') {
        if (token.jsonOk) {
          ch.toolEventCount += 1;
          const id = token.attributes.id ?? token.attributes.event_id;
          if (id) ch.emittedToolIds.push(id);
        } else if (recordFault === undefined) {
          recordFault = 'JSON_SYNTAX_ERROR';
        }
      }
    }

    ch.currentSegment = null;
    ch.pendingFrame = null;
    ch.frameFaultCode = undefined;

    if (recordFault !== undefined) {
      // JSON 语法损坏 / 内层标签残缺：仅隔离该通道（根因诊断已带精确物理区间输出）
      this.isolate(ch, recordFault, frameSpan);
    }
    return { tokens, diagnostics: [] };
  }

  /** 扫描器在 EOF 发现未闭合 frag：把对应通道置入隔离（诊断已由扫描器发出） */
  public handleUnclosed(unclosed: FragFrameUnclosedInfo): void {
    const channelId = unclosed.open.channel;
    if (!channelId) return;
    const ch = this.channels.get(channelId);
    if (!ch || ch.status === 'isolated') return;
    const span: ByteSpan = { startByteOffset: unclosed.open.openStart, endByteOffset: unclosed.end };
    this.isolate(ch, 'FRAG_FRAME_UNCLOSED', span);
    ch.pendingFrame = null;
  }

  /** 流结束：冲刷各活跃通道自己的 UTF-8 尾与词法 EOF 状态，按通道交付剩余令牌/诊断 */
  public finishEof(eofOffset: number): ChannelTailResult[] {
    const tails: ChannelTailResult[] = [];

    for (const ch of this.channels.values()) {
      if (ch.status === 'isolated') continue;

      const tokens: RawLexerToken[] = [];
      const diagnostics: StreamDiagnostic[] = [];

      const utf8Tail = ch.utf8.finishEof();
      for (const d of utf8Tail.diagnostics) diagnostics.push(this.remapDiagnostic(ch, d));
      for (const span of utf8Tail.chars) {
        const lexStep = ch.lexer.feedChar(span, 0);
        for (const d of lexStep.diagnostics) diagnostics.push(this.remapDiagnostic(ch, d));
        for (const token of lexStep.tokens) {
          if (token.kind !== 'sync_marker') ch.frameTokens.push(token);
        }
      }

      const lexTail = ch.lexer.finishEof(ch.concatLength);
      for (const d of lexTail.diagnostics) diagnostics.push(this.remapDiagnostic(ch, d));
      for (const token of lexTail.tokens) {
        if (token.kind !== 'sync_marker') ch.frameTokens.push(token);
      }

      if (ch.currentSegment) ch.currentSegment.frameEnd = Math.max(ch.currentSegment.frameEnd, eofOffset);
      const frameTokens = ch.frameTokens.splice(0).map((token) => this.remapToken(ch, token));
      let recordFault = ch.frameFaultCode;
      for (const token of frameTokens) {
        if (token.kind === 'tool_event') {
          if (token.jsonOk) {
            ch.toolEventCount += 1;
            const id = token.attributes.id ?? token.attributes.event_id;
            if (id) ch.emittedToolIds.push(id);
          } else if (recordFault === undefined) {
            recordFault = 'JSON_SYNTAX_ERROR';
          }
        }
      }
      tokens.push(...frameTokens);
      ch.currentSegment = null;
      ch.pendingFrame = null;
      ch.frameFaultCode = undefined;
      if (recordFault !== undefined && ch.status === 'active') {
        this.isolate(ch, recordFault, { startByteOffset: ch.lastPhysicalEnd, endByteOffset: eofOffset });
      }
      tails.push({ channelId: ch.channelId, tokens, diagnostics });
    }

    return tails;
  }

  /**
   * 配额执法：先执行单通道待定配额，再按全局红线确定性熔断驻留最大的后台通道。
   * frontPendingBytes 为前台主轴当前待定字节；返回本轮新产生的通道级诊断。
   */
  public enforceBudgets(frontPendingBytes: number): StreamDiagnostic[] {
    const diagnostics: StreamDiagnostic[] = [];

    for (const ch of this.channels.values()) {
      if (ch.status !== 'active') continue;
      const pending = ch.pendingBytes();
      if (pending > ch.peakPendingBytes) ch.peakPendingBytes = pending;
      const channelQuota = this.config.maxChannelPendingBytes ?? DEFAULT_CHANNEL_PENDING_BYTES;
      if (pending > channelQuota) {
        const span = ch.assemblyPhysicalSpan() ?? { startByteOffset: ch.lastPhysicalEnd, endByteOffset: ch.lastPhysicalEnd };
        const diag = this.fragmentDiag(
          'FRAG_CHANNEL_PENDING_LIMIT', 'error', span.startByteOffset, span.endByteOffset,
          `通道 ${ch.channelId} 在途待定字节 ${pending} 超过单通道配额 ${channelQuota}，仅隔离该通道并释放缓冲`,
          ch.channelId,
        );
        this.isolate(ch, 'FRAG_CHANNEL_PENDING_LIMIT', span);
        diagnostics.push(diag);
      }
    }

    let guard = 0;
    for (;;) {
      guard += 1;
      if (guard > this.channels.size + 2) break;
      const channelTotal = this.totalPendingBytes();
      if (channelTotal + frontPendingBytes <= this.config.maxPendingBytes) break;

      const victims = Array.from(this.channels.values())
        .filter((ch) => ch.status === 'active' && ch.pendingBytes() > 0)
        .sort((a, b) => {
          const diff = b.pendingBytes() - a.pendingBytes();
          if (diff !== 0) return diff;
          if (a.order !== b.order) return a.order - b.order;
          return a.channelId < b.channelId ? -1 : a.channelId > b.channelId ? 1 : 0;
        });
      if (victims.length === 0) break; // 仅剩前台自身越线：交给前台 BUFFER_LIMIT_EXCEEDED 全流恢复
      const victim = victims[0]!;
      const span = victim.assemblyPhysicalSpan() ?? { startByteOffset: victim.lastPhysicalEnd, endByteOffset: victim.lastPhysicalEnd };
      const totalNow = channelTotal + frontPendingBytes;
      const diag = this.fragmentDiag(
        'FRAG_GLOBAL_PENDING_EVICTION', 'error', span.startByteOffset, span.endByteOffset,
        `全局待定字节 ${totalNow} 即将越过红线 ${this.config.maxPendingBytes}，按确定性规则熔断驻留占用最大的后台通道 ` +
          `${victim.channelId}（${victim.pendingBytes()} 字节）并释放其缓冲，保全前台主轴与其余轻载通道`,
        victim.channelId,
      );
      this.isolate(victim, 'FRAG_GLOBAL_PENDING_EVICTION', span);
      diagnostics.push(diag);
    }

    return diagnostics;
  }

  public totalPendingBytes(): number {
    let sum = 0;
    for (const ch of this.channels.values()) {
      if (ch.status === 'active') sum += ch.pendingBytes();
    }
    return sum;
  }

  public buildSummaries(): readonly FragmentChannelSummary[] {
    return Array.from(this.channels.values())
      .sort((a, b) => a.order - b.order)
      .map((ch) => ({
        channelId: ch.channelId,
        state: ch.status,
        lastSeq: ch.lastSeq,
        acceptedFrameCount: ch.acceptedFrameCount,
        toolEventCount: ch.toolEventCount,
        emittedToolIds: [...ch.emittedToolIds],
        peakPendingBytes: ch.peakPendingBytes,
        isolationCount: ch.isolationCount,
        recoveryCount: ch.recoveryCount,
        ...(ch.isolationCode ? { isolationCode: ch.isolationCode } : {}),
        ...(ch.isolationSpan ? { isolationSpan: { ...ch.isolationSpan } } : {}),
      }));
  }

  public exportSnapshot(): Record<string, unknown> {
    return {
      orderCounter: this.orderCounter,
      channels: Array.from(this.channels.values()).map((ch) => ch.exportSnapshot()),
    };
  }

  public restoreSnapshot(raw: Record<string, unknown>): void {
    this.channels.clear();
    this.orderCounter = Number(raw.orderCounter ?? 0);
    const list = (raw.channels as Record<string, unknown>[]) ?? [];
    for (const rawChannel of list) {
      const ch = FragmentChannel.restore(rawChannel, this.config);
      this.channels.set(ch.channelId, ch);
      if (ch.order > this.orderCounter) this.orderCounter = ch.order;
    }
  }

  private getOrCreate(channelId: string): FragmentChannel {
    let ch = this.channels.get(channelId);
    if (!ch) {
      this.orderCounter += 1;
      ch = new FragmentChannel(channelId, this.orderCounter, this.config);
      this.channels.set(channelId, ch);
    }
    return ch;
  }

  private isolate(ch: FragmentChannel, code: DiagnosticCode, span: ByteSpan): void {
    ch.status = 'isolated';
    ch.isolationCount += 1;
    ch.isolationCode = code;
    ch.isolationSpan = { ...span };
    ch.resetAssembly();
    // resetAssembly 会清掉 pendingFrame/currentSegment；隔离帧自身的归属信息由调用方按需重新设置
    ch.pendingFrame = null;
  }

  private recoverViaMarker(ch: FragmentChannel, hit: SyncHit): StreamDiagnostic {
    ch.status = 'active';
    ch.recoveryCount += 1;
    ch.resetAssembly();
    return this.fragmentDiag(
      'FRAG_CHANNEL_RESYNC', 'warning', hit.startOffset, hit.endOffset + 1,
      `通道 ${ch.channelId} 在分片载荷中读到通道内 @@CUE-SYNC@@ 恢复起点（跨帧物理区间 ${hit.startOffset}..${hit.endOffset + 1}），解除隔离并重新接纳后续分片`,
      ch.channelId,
    );
  }

  /**
   * 字节级 KMP 哨兵探针；探针输入是同通道各 frag 载荷的逻辑拼接，
   * 但每个字节携带原始物理偏移，因此命中区间可跨越互不相邻的 frag 帧。
   */
  private advanceSyncProbe(ch: FragmentChannel, byte: number, physicalOffset: number): SyncHit | undefined {
    const state = ch.syncProbe;
    let len = state.matched;
    if (len > 0) {
      while (len > 0 && CHANNEL_SYNC_PATTERN[len] !== byte) {
        len = SYNC_KMP_TABLE[len - 1]!;
      }
    }
    if (CHANNEL_SYNC_PATTERN[len] === byte) {
      if (len === 0) state.matchStartOffset = physicalOffset; // 新匹配从当前字节开始
      len += 1;
    } else {
      len = 0;
      state.matchStartOffset = 0;
    }
    if (len === CHANNEL_SYNC_PATTERN.length) {
      const hit: SyncHit = { startOffset: state.matchStartOffset, endOffset: physicalOffset };
      state.matched = 0;
      state.matchStartOffset = 0;
      return hit;
    }
    state.matched = len;
    return undefined;
  }

  private remapDiagnostic(ch: FragmentChannel, d: StreamDiagnostic): StreamDiagnostic {
    const start = ch.mapConcatToPhysical(d.startByteOffset);
    const end = ch.mapConcatToPhysical(Math.max(d.endByteOffset, d.startByteOffset));
    return { ...d, startByteOffset: start, endByteOffset: Math.max(end, start), contextChannel: ch.channelId };
  }

  private remapToken(ch: FragmentChannel, token: RawLexerToken): RawLexerToken {
    if (token.kind === 'tool_event') {
      const startSeg = ch.segmentContaining(token.startByteOffset) ?? ch.segments[0];
      const endSeg = ch.segmentContaining(Math.max(token.endByteOffset - 1, token.startByteOffset)) ?? ch.segments[ch.segments.length - 1];
      if (startSeg && endSeg) {
        return {
          ...token,
          startByteOffset: startSeg.frameOpenStart,
          endByteOffset: endSeg.frameEnd,
        };
      }
    }
    return {
      ...token,
      startByteOffset: ch.mapConcatToPhysical(token.startByteOffset),
      endByteOffset: ch.mapConcatToPhysical(token.endByteOffset),
    } as RawLexerToken;
  }

  private fragmentDiag(
    code: DiagnosticCode,
    severity: StreamDiagnostic['severity'],
    startByteOffset: number,
    endByteOffset: number,
    message: string,
    contextChannel?: string,
  ): StreamDiagnostic {
    return {
      code, severity, layer: 'fragment', startByteOffset, endByteOffset, message,
      ...(contextChannel ? { contextChannel } : {}),
    };
  }
}
