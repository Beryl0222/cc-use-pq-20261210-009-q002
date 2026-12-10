// StageCue Stream 公共库入口导出

export * from './types/stream-types';
export { Utf8ByteCursor, Utf8StepOutcome } from './encoding/utf8-cursor';
export { IncrementalJsonMachine, JsonFinishResult } from './json/incremental-json-machine';
export { HybridTagLexer, LexerStepOutcome, RawLexerToken } from './lexer/hybrid-tag-lexer';
export { ContractNormalizer, NormalizationOutcome, NormalizedDomainToken } from './protocol/contract-normalizer';
export { TimelineSessionEngine, TimelineStepOutcome } from './session/timeline-engine';
export { CheckpointIntegrityError, CheckpointReasonCode, CheckpointSnapshotStore } from './checkpoint/snapshot-store';
export { FragmentFrameScanner, parseFragHeaderText } from './fragment/fragment-frame-scanner';
export type {
  ByteRoute, RoutedByte, ScannerStep, ScannerEofResult,
  FragFrameHeader, FragFrameOpenInfo, FragFrameCloseInfo, FragFrameUnclosedInfo,
} from './fragment/fragment-frame-scanner';
export { FragmentChannelManager, FragmentChannel } from './fragment/channel-manager';
export type { ChannelByteStep, ChannelFrameStep, ChannelTailResult } from './fragment/channel-manager';
export { FragmentChannelDemuxer, FragmentFrameDemuxer } from './fragment/fragment-channel-demuxer';
export { FragmentChannel as FragmentChannelAlias } from './fragment/fragment-channel';
export { CompleteStreamRun, StageCueStreamProcessor } from './pipeline/stream-processor';
export { buildChunkSchedule, runWithCheckpoints, ScheduleCheckDetail, SplitEquivalenceVerifier, SplitScheduleKind, SplitVerificationReport } from './verifier/split-verifier';
export { executeCli } from './cli/stagecue-cli';
