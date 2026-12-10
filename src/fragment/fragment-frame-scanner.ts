// <frag channel="..." seq="..."> 交错分片帧的字节级增量扫描器
//
// 关键约束：
// 1. 帧标签语法全部为 ASCII，而 UTF-8 多字节序列的所有字节均 >= 0x80，
//    因此可以在原始字节流上可靠地识别帧边界，即使某个三字节汉字被拆在两个 frag 之间。
// 2. 扫描器只负责“物理区间分类”，不做 UTF-8 解码与 JSON 解析：
//    - outer 字节交给前台主轴的 Utf8ByteCursor + HybridTagLexer；
//    - frame-body 字节交给对应 channel 的独立解码/词法/JSON 状态机。
// 3. 标签名存在投机前缀缓冲：在确认 "<frag" 之前，候选标签字节不会提前进入前台
//    词法器；确认是 frag 后整段归为帧头；若实际是 <cue> 等其他标签，则把缓冲
//    按物理顺序原样释放给前台，保证与单平面解析完全一致。
// 4. 闭合探针采用与 HybridTagLexer 相同的前缀挂起/失配重放策略，跨任意块边界安全。

import { StreamDiagnostic } from '../types/stream-types';

export type ByteRoute = 'outer' | 'frame-header' | 'frame-body' | 'frame-close';

export interface RoutedByte {
  readonly byte: number;
  readonly offset: number;
  readonly route: ByteRoute;
}

export interface FragFrameHeader {
  /** channel 属性原值；缺失或为空时为 null（无法归属到具体通道） */
  readonly channel: string | null;
  /** seq 为 >=1 的安全整数；缺失/非法时为 null */
  readonly seq: number | null;
  readonly seqRaw: string;
  readonly resync: boolean;
  readonly selfClosing: boolean;
}

export interface FragFrameOpenInfo extends FragFrameHeader {
  /** 帧开标签 '<' 的物理偏移 */
  readonly openStart: number;
  /** 帧开标签结束 '>' 之后的物理偏移（即 body 起点） */
  readonly openEnd: number;
  readonly headerText: string;
}

export interface FragFrameCloseInfo {
  readonly open: FragFrameOpenInfo;
  /** frag 载荷首字节物理偏移 */
  readonly bodyStart: number;
  /** '</frag>' 起始 '<' 的物理偏移 */
  readonly closeStart: number;
  /** '</frag>' 结束 '>' 之后的物理偏移 */
  readonly end: number;
}

export interface FragFrameUnclosedInfo {
  readonly open: FragFrameOpenInfo;
  readonly end: number;
  /** header=开标签尚未遇到 '>'；body=开标签完整但始终没有 </frag> */
  readonly stage: 'header' | 'body';
}

export interface ScannerStep {
  readonly routed: readonly RoutedByte[];
  readonly opened?: FragFrameOpenInfo;
  readonly closed?: FragFrameCloseInfo;
}

export interface ScannerEofResult {
  readonly routed: readonly RoutedByte[];
  readonly unclosed?: FragFrameUnclosedInfo;
  readonly diagnostics: readonly StreamDiagnostic[];
}

const FRAG_NAME_BYTES = [0x66, 0x72, 0x61, 0x67]; // f r a g
const CLOSE_PATTERN = [0x3c, 0x2f, 0x66, 0x72, 0x61, 0x67, 0x3e]; // </frag>
const WHITESPACE = new Set([0x20, 0x09, 0x0d, 0x0a]);

interface PendingByte { readonly b: number; readonly off: number }

type ScannerMode = 'outer' | 'tag_candidate' | 'frag_header' | 'frag_body';

/** 帧头整体缓冲到 '>' 后按 UTF-8 解码（属性值中可能含非 ASCII 通道名） */
function headerBytesToText(bytes: readonly number[]): string {
  return Buffer.from(bytes as number[]).toString('utf8');
}

export function parseFragHeaderText(headerText: string): FragFrameHeader {
  const text = headerText.trim();
  const selfClosing = /\/>\s*$/.test(text);
  const attrPattern = /([A-Za-z_][A-Za-z0-9_:.-]*)\s*=\s*(?:"([^"]*)"|'([^']*)'|([^\s"'<>]+))/g;
  const attrs: Record<string, string> = {};
  let match: RegExpExecArray | null;
  while ((match = attrPattern.exec(text)) !== null) {
    const name = match[1]!;
    const value = match[2] ?? match[3] ?? match[4] ?? '';
    attrs[name.toLowerCase()] = value;
  }
  const rawChannel = (attrs.channel ?? '').trim();
  const channel = rawChannel.length > 0 && rawChannel.length <= 64 && !/[\s<>]/.test(rawChannel) ? rawChannel : null;
  const seqRaw = attrs.seq ?? '';
  let seq: number | null = null;
  if (/^\d+$/.test(seqRaw)) {
    const n = Number.parseInt(seqRaw, 10);
    if (Number.isSafeInteger(n) && n >= 1) seq = n;
  }
  const resyncRaw = (attrs.resync ?? '').trim().toLowerCase();
  const resync = resyncRaw === 'true' || resyncRaw === '1' || resyncRaw === 'yes' || resyncRaw === 'y';
  return { channel, seq, seqRaw, resync, selfClosing };
}

export class FragmentFrameScanner {
  private mode: ScannerMode = 'outer';
  private tagStartOffset = 0;
  /** outer 中遇到 '<' 后投机缓存的完整候选标签字节（含 '<'） */
  private candidate: PendingByte[] = [];
  /** 已确认的 <frag> 开标签完整字节 */
  private headerBytes: number[] = [];
  private headerQuote: number | null = null;
  private currentOpen: FragFrameOpenInfo | null = null;
  /** body 中 '</frag>' 前缀探针已匹配字节 */
  private closeProbe: PendingByte[] = [];

  public get currentMode(): ScannerMode { return this.mode; }

  /** 当前正在扫描的 frag 帧归属通道（body/close 阶段可用），否则为 null */
  public get currentFrameChannel(): string | null { return this.currentOpen?.channel ?? null; }

  public feedByte(byte: number, offset: number): ScannerStep {
    const b = byte & 0xff;
    const routed: RoutedByte[] = [];
    let opened: FragFrameOpenInfo | undefined;
    let closed: FragFrameCloseInfo | undefined;

    if (this.mode === 'outer') {
      if (b === 0x3c) {
        this.mode = 'tag_candidate';
        this.candidate = [{ b, off: offset }];
      } else {
        routed.push({ byte: b, offset, route: 'outer' });
      }
      return { routed };
    }

    if (this.mode === 'tag_candidate') {
      this.candidate.push({ b, off: offset });
      const nameBytes = this.candidate.slice(1).map((p) => p.b);

      // 标签名仍是 "frag" 的严格前缀（f / fr / fra），继续投机等待
      if (nameBytes.length < FRAG_NAME_BYTES.length && FRAG_NAME_BYTES.slice(0, nameBytes.length).every((v, i) => v === nameBytes[i])) {
        return { routed };
      }
      // 恰好读到完整 "frag"：等待下一个边界字节
      if (nameBytes.length === FRAG_NAME_BYTES.length && FRAG_NAME_BYTES.every((v, i) => v === nameBytes[i])) {
        return { routed };
      }

      const looksLikeFragName =
        nameBytes.length >= FRAG_NAME_BYTES.length &&
        FRAG_NAME_BYTES.every((v, i) => v === nameBytes[i]);
      const boundary = WHITESPACE.has(b) || b === 0x3e || b === 0x2f; // 空白 / > / /

      if (looksLikeFragName && boundary) {
        // 确认是 <frag ...> 帧：整段候选归为帧头，转入开标签扫描
        this.headerBytes = this.candidate.map((p) => p.b);
        this.tagStartOffset = this.candidate[0]!.off;
        this.headerQuote = null;
        for (const p of this.candidate) routed.push({ byte: p.b, offset: p.off, route: 'frame-header' });
        this.candidate = [];
        if (b === 0x3e && !this.headerQuote) {
          const open = this.completeOpenTag(offset + 1);
          opened = open;
          if (open.selfClosing) {
            closed = { open, bodyStart: open.openEnd, closeStart: open.openEnd, end: open.openEnd };
            this.currentOpen = null;
            this.mode = 'outer';
            this.headerBytes = [];
          } else {
            this.mode = 'frag_body';
            this.closeProbe = [];
          }
        } else {
          this.mode = 'frag_header';
        }
        return { routed, ...(opened ? { opened } : {}), ...(closed ? { closed } : {}) };
      }

      // 不是 frag 标签：把投机缓存按物理顺序全部释放给前台主轴
      for (const p of this.candidate) routed.push({ byte: p.b, offset: p.off, route: 'outer' });
      this.candidate = [];
      this.mode = 'outer';
      return { routed };
    }

    if (this.mode === 'frag_header') {
      this.headerBytes.push(b);
      if (this.headerQuote) {
        if (b === this.headerQuote) this.headerQuote = null;
      } else if (b === 0x22 || b === 0x27) {
        this.headerQuote = b;
      } else if (b === 0x3e) {
        const open = this.completeOpenTag(offset + 1);
        opened = open;
        this.headerBytes = [];
        this.headerQuote = null;
        if (open.selfClosing) {
          closed = { open, bodyStart: open.openEnd, closeStart: open.openEnd, end: open.openEnd };
          this.currentOpen = null;
          this.mode = 'outer';
        } else {
          this.currentOpen = open;
          this.mode = 'frag_body';
          this.closeProbe = [];
        }
        routed.push({ byte: b, offset, route: 'frame-header' });
        return { routed, opened, closed };
      }
      routed.push({ byte: b, offset, route: 'frame-header' });
      return { routed };
    }

    // mode === 'frag_body'
    return this.consumeBodyByte({ b, off: offset }, routed);
  }

  public finishEof(eofOffset: number): ScannerEofResult {
    const routed: RoutedByte[] = [];
    const diagnostics: StreamDiagnostic[] = [];

    if (this.mode === 'tag_candidate') {
      // 末尾残留的候选标签前缀交还给前台词法器，由其按未闭合标签规则诊断
      for (const p of this.candidate) routed.push({ byte: p.b, offset: p.off, route: 'outer' });
      this.candidate = [];
      this.mode = 'outer';
      return { routed, diagnostics };
    }

    if (this.mode === 'frag_header') {
      const headerText = headerBytesToText(this.headerBytes);
      const parsed = parseFragHeaderText(headerText);
      const open: FragFrameOpenInfo = {
        ...parsed,
        openStart: this.tagStartOffset,
        openEnd: eofOffset,
        headerText,
      };
      diagnostics.push(this.makeDiag('FRAG_FRAME_UNCLOSED', 'error', this.tagStartOffset, eofOffset,
        `通道 ${open.channel ?? '<未知>'} 的 <frag> 开标签在流结束前未闭合（缺少 ">"）`, open.channel ?? undefined));
      this.headerBytes = [];
      this.mode = 'outer';
      return { routed, unclosed: { open, end: eofOffset, stage: 'header' }, diagnostics };
    }

    if (this.mode === 'frag_body') {
      // 释放尚未确认的闭合探针前缀作为普通载荷字节
      for (const p of this.closeProbe) routed.push({ byte: p.b, offset: p.off, route: 'frame-body' });
      this.closeProbe = [];
      const open = this.currentOpen;
      if (open) {
        diagnostics.push(this.makeDiag('FRAG_FRAME_UNCLOSED', 'error', open.openStart, eofOffset,
          `通道 ${open.channel ?? '<未知>'} 的 <frag seq="${open.seqRaw || '?'}"> 帧在流结束前缺少 </frag> 闭合`,
          open.channel ?? undefined));
        this.mode = 'outer';
        this.currentOpen = null;
        return { routed, unclosed: { open, end: eofOffset, stage: 'body' }, diagnostics };
      }
      this.mode = 'outer';
    }

    return { routed, diagnostics };
  }

  public exportSnapshot(): Record<string, unknown> {
    return {
      mode: this.mode,
      tagStartOffset: this.tagStartOffset,
      candidate: this.candidate.map((p) => [p.b, p.off]),
      headerBytes: [...this.headerBytes],
      headerQuote: this.headerQuote,
      currentOpen: this.currentOpen ? structuredClone(this.currentOpen) : null,
      closeProbe: this.closeProbe.map((p) => [p.b, p.off]),
    };
  }

  public restoreSnapshot(raw: Record<string, unknown>): void {
    this.mode = raw.mode as ScannerMode;
    this.tagStartOffset = Number(raw.tagStartOffset ?? 0);
    this.candidate = ((raw.candidate as Array<[number, number]>) ?? []).map(([b, off]) => ({ b, off }));
    this.headerBytes = [...((raw.headerBytes as number[]) ?? [])];
    this.headerQuote = (typeof raw.headerQuote === 'number' ? raw.headerQuote : null);
    this.currentOpen = raw.currentOpen ? structuredClone(raw.currentOpen as FragFrameOpenInfo) : null;
    this.closeProbe = ((raw.closeProbe as Array<[number, number]>) ?? []).map(([b, off]) => ({ b, off }));
  }

  private completeOpenTag(openEnd: number): FragFrameOpenInfo {
    const headerText = headerBytesToText(this.headerBytes);
    const parsed = parseFragHeaderText(headerText);
    const open: FragFrameOpenInfo = {
      ...parsed,
      openStart: this.tagStartOffset,
      openEnd,
      headerText,
    };
    this.currentOpen = open;
    return open;
  }

  private consumeBodyByte(current: PendingByte, routed: RoutedByte[]): ScannerStep {
    if (this.closeProbe.length > 0) {
      const candidate = [...this.closeProbe, current];
      const k = candidate.length;
      const prefixOk = k <= CLOSE_PATTERN.length && CLOSE_PATTERN.slice(0, k).every((v, i) => v === candidate[i]!.b);
      if (prefixOk) {
        this.closeProbe = candidate;
        if (k === CLOSE_PATTERN.length) {
          const closeStart = this.closeProbe[0]!.off;
          const end = current.off + 1;
          for (const p of this.closeProbe) routed.push({ byte: p.b, offset: p.off, route: 'frame-close' });
          const open = this.currentOpen!;
          const closed: FragFrameCloseInfo = {
            open,
            bodyStart: open.openEnd,
            closeStart,
            end,
          };
          this.closeProbe = [];
          this.currentOpen = null;
          this.mode = 'outer';
          return { routed, closed };
        }
        return { routed };
      }
      // 前缀失配：已缓存的探针字节全部按载荷释放；当前字节重新按“新探针起点/普通载荷”判定
      const buffered = [...this.closeProbe];
      this.closeProbe = [];
      for (const p of buffered) routed.push({ byte: p.b, offset: p.off, route: 'frame-body' });
      if (current.b === CLOSE_PATTERN[0]) {
        this.closeProbe = [current];
        return { routed };
      }
      routed.push({ byte: current.b, offset: current.off, route: 'frame-body' });
      return { routed };
    }

    if (current.b === CLOSE_PATTERN[0]) {
      this.closeProbe = [current];
      return { routed };
    }
    routed.push({ byte: current.b, offset: current.off, route: 'frame-body' });
    return { routed };
  }

  private makeDiag(
    code: StreamDiagnostic['code'],
    severity: StreamDiagnostic['severity'],
    startByteOffset: number,
    endByteOffset: number,
    message: string,
    contextChannel?: string,
  ): StreamDiagnostic {
    return { code, severity, layer: 'fragment', startByteOffset, endByteOffset, message, ...(contextChannel ? { contextChannel } : {}) };
  }
}
