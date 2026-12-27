import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import {
  CallEndRegular,
  CallRegular,
  MicOffRegular,
  MicRegular,
  Speaker2Regular,
} from "@fluentui/react-icons";
import { api, ApiError } from "../../api";
import { Button, Input } from "../ui";
import { message } from "../ui/message";
import { useI18n } from "../../lib/i18n";
import { createUnlockedAudioContext, VoiceAudioBridge, type VoiceAudioState } from "../../lib/voiceAudio";

interface VoWiFiCallItem {
  id: string;
  direction?: string;
  number?: string;
  peer?: string;
  state?: string;
  media_ready?: boolean;
  mediaReady?: boolean;
  started_at?: string;
  startedAt?: string;
  answered_at?: string;
  answeredAt?: string;
  connected_at?: string;
  ended_at?: string;
  endedAt?: string;
  sip_status?: number;
  sip_reason?: string;
}

function normalizeCallItem(item: VoWiFiCallItem): VoWiFiCallItem {
  return {
    ...item,
    media_ready: item.media_ready ?? item.mediaReady,
    started_at: item.started_at ?? item.startedAt,
    answered_at: item.answered_at ?? item.answeredAt,
    ended_at: item.ended_at ?? item.endedAt,
  };
}

interface CallsPayload {
  device_id?: string;
  transport?: string;
  calls?: VoWiFiCallItem[];
}

interface DeviceVoiceTabProps {
  deviceId: string;
  vowifiEnabled?: boolean;
  imsReady?: boolean;
  associatedNumber?: string;
}

const KEYPAD = [
  ["1", "2", "3"],
  ["4", "5", "6"],
  ["7", "8", "9"],
  ["*", "0", "#"],
];

function formatDuration(seconds: number): string {
  const s = Math.max(0, Math.floor(seconds));
  const mins = Math.floor(s / 60);
  const secs = s % 60;
  return `${String(mins).padStart(2, "0")}:${String(secs).padStart(2, "0")}`;
}

function callStateLabel(state: string | undefined, t: (key: string) => string): string {
  switch (state) {
    case "dialing":
      return t("拨号中");
    case "early_media":
      return t("回铃音");
    case "ringing":
      return t("振铃中");
    case "active":
      return t("通话中");
    case "ended":
      return t("已结束");
    case "failed":
      return t("呼叫失败");
    default:
      return state || t("未知");
  }
}

export function DeviceVoiceTab({
  deviceId,
  vowifiEnabled,
  imsReady,
  associatedNumber,
}: DeviceVoiceTabProps) {
  const { t } = useI18n();
  const [dialNumber, setDialNumber] = useState("");
  const [calls, setCalls] = useState<VoWiFiCallItem[]>([]);
  const [transport, setTransport] = useState<string>("");
  const [busyAction, setBusyAction] = useState<string>("");
  const [muted, setMuted] = useState(false);
  const [audioState, setAudioState] = useState<VoiceAudioState>("idle");
  const [audioError, setAudioError] = useState("");
  const [audioStats, setAudioStats] = useState({ rxFrames: 0, txFrames: 0, audioSuspended: false, codec: "", sampleRate: 8000 });
  const [dtmfSent, setDtmfSent] = useState("");
  const [nowMs, setNowMs] = useState(() => Date.now());

  const bridgeRef = useRef<VoiceAudioBridge | null>(null);
  const sharedAudioCtxRef = useRef<AudioContext | null>(null);
  const connectedCallIdRef = useRef<string>("");

  const ensureAudioUnlocked = useCallback(() => {
    if (!sharedAudioCtxRef.current || sharedAudioCtxRef.current.state === "closed") {
      sharedAudioCtxRef.current = createUnlockedAudioContext();
    } else if (sharedAudioCtxRef.current.state === "suspended") {
      void sharedAudioCtxRef.current.resume().catch(() => {});
    }
  }, []);

  const stopAudio = useCallback(() => {
    connectedCallIdRef.current = "";
    if (bridgeRef.current) {
      bridgeRef.current.close();
      bridgeRef.current = null;
    }
    setAudioState("idle");
    setAudioError("");
  }, []);

  const connectAudio = useCallback(
    async (callId: string) => {
      if (!callId) return;
      stopAudio();
      const bridge = new VoiceAudioBridge({
        onStateChange: (state, detail) => {
          setAudioState(state);
          setAudioError(detail || "");
        },
        onStats: (stats) => {
          setAudioStats(stats);
        },
      });
      bridge.setMuted(muted);
      bridgeRef.current = bridge;
      connectedCallIdRef.current = callId;
      try {
        await bridge.start(deviceId, callId, sharedAudioCtxRef.current);
      } catch {
        // Error state already surfaced via onStateChange.
      }
    },
    [deviceId, muted, stopAudio],
  );

  // Subscribe to real-time call events via SSE with graceful polling fallback.
  useEffect(() => {
    let closed = false;
    let pollTimer: number | null = null;
    let es: EventSource | null = null;

    const applyPayload = (data: CallsPayload) => {
      if (closed) return;
      if (data.transport) setTransport(data.transport);
      setCalls(Array.isArray(data.calls) ? data.calls.map(normalizeCallItem) : []);
    };

    const fetchOnce = async () => {
      try {
        const res = await api<CallsPayload>(`/devices/${encodeURIComponent(deviceId)}/calls`);
        applyPayload(res || {});
      } catch {
        // Ignore transient poll errors while VoWiFi is starting.
      }
    };

    const startPolling = () => {
      if (pollTimer !== null || closed) return;
      void fetchOnce();
      pollTimer = window.setInterval(() => void fetchOnce(), 1500);
    };

    try {
      es = new EventSource(`/api/devices/${encodeURIComponent(deviceId)}/calls/events`);
      es.addEventListener("calls", (event: MessageEvent) => {
        try {
          applyPayload(JSON.parse(event.data) as CallsPayload);
        } catch {
          // Ignore malformed event.
        }
      });
      es.onerror = () => {
        if (es) {
          es.close();
          es = null;
        }
        startPolling();
      };
    } catch {
      startPolling();
    }

    return () => {
      closed = true;
      if (es) es.close();
      if (pollTimer !== null) window.clearInterval(pollTimer);
    };
  }, [deviceId]);

  // Clean up audio bridge when switching devices or unmounting.
  useEffect(() => {
    return () => stopAudio();
  }, [deviceId, stopAudio]);

  const liveCalls = useMemo(
    () => calls.filter((c) => c.state !== "ended" && c.state !== "failed"),
    [calls],
  );
  const incomingCall = useMemo(
    () => liveCalls.find((c) => c.direction === "incoming" && c.state === "ringing") || null,
    [liveCalls],
  );
  const activeCall = useMemo(
    () => liveCalls.find((c) => c.state === "active") || liveCalls[0] || null,
    [liveCalls],
  );

  // Auto-start browser audio bridge as soon as media_ready is true (stays connected across 183 -> 180 -> 200).
  useEffect(() => {
    if (activeCall && activeCall.media_ready) {
      if (connectedCallIdRef.current !== activeCall.id) {
        void connectAudio(activeCall.id);
      }
    } else if (connectedCallIdRef.current) {
      stopAudio();
    }
  }, [activeCall, connectAudio, stopAudio]);

  // Reset sent DTMF display when call changes.
  useEffect(() => {
    if (!activeCall || activeCall.state !== "active") {
      setDtmfSent("");
    }
  }, [activeCall?.id, activeCall?.state]);

  // Live duration ticker while a call is active.
  useEffect(() => {
    if (!activeCall || activeCall.state !== "active") return;
    const timer = window.setInterval(() => setNowMs(Date.now()), 1000);
    return () => window.clearInterval(timer);
  }, [activeCall]);

  const toggleMute = () => {
    const next = !muted;
    setMuted(next);
    bridgeRef.current?.setMuted(next);
  };

  const handleDial = async () => {
    ensureAudioUnlocked();
    const target = dialNumber.trim();
    if (!target) {
      message.warning(t("请输入要拨打的号码"));
      return;
    }
    setBusyAction("dial");
    try {
      await api(`/devices/${encodeURIComponent(deviceId)}/calls/dial`, {
        method: "POST",
        body: { number: target, duration_seconds: 0 },
      });
      message.success(t("已发起呼叫"));
    } catch (err) {
      message.error(err instanceof ApiError ? err.message : t("拨号失败"));
    } finally {
      setBusyAction("");
    }
  };

  const handleAnswer = async (callId: string) => {
    ensureAudioUnlocked();
    setBusyAction("answer");
    try {
      await api(`/devices/${encodeURIComponent(deviceId)}/calls/answer`, {
        method: "POST",
        body: { call_id: callId },
      });
    } catch (err) {
      message.error(err instanceof ApiError ? err.message : t("接听失败"));
    } finally {
      setBusyAction("");
    }
  };

  const handleHangup = async (callId: string) => {
    setBusyAction("hangup");
    stopAudio();
    try {
      await api(`/devices/${encodeURIComponent(deviceId)}/calls/hangup`, {
        method: "POST",
        body: { call_id: callId },
      });
    } catch (err) {
      message.error(err instanceof ApiError ? err.message : t("挂断失败"));
    } finally {
      setBusyAction("");
    }
  };

  const handleKeyPress = async (key: string) => {
    if (activeCall && activeCall.state === "active") {
      try {
        await api(`/devices/${encodeURIComponent(deviceId)}/calls/dtmf`, {
          method: "POST",
          body: { call_id: activeCall.id, digits: key },
        });
        setDtmfSent((prev) => (prev + key).slice(-24));
      } catch (err) {
        message.error(err instanceof ApiError ? err.message : t("DTMF 发送失败"));
      }
      return;
    }
    setDialNumber((prev) => prev + key);
  };

  const activeDurationSec = useMemo(() => {
    if (!activeCall || activeCall.state !== "active") return 0;
    const refTime = activeCall.answered_at || activeCall.connected_at || activeCall.started_at;
    if (!refTime) return 0;
    const parsed = Date.parse(refTime);
    if (Number.isNaN(parsed)) return 0;
    return Math.max(0, Math.floor((nowMs - parsed) / 1000));
  }, [activeCall, nowMs]);

  const canVoiceCall = Boolean(vowifiEnabled && imsReady);

  return (
    <div className="space-y-4">
      <div className="flex flex-wrap items-center justify-between gap-2 rounded-xl border border-gray-200/80 bg-white/80 p-4 dark:border-gray-800 dark:bg-gray-900/60">
        <div className="space-y-1">
          <div className="flex items-center gap-2 text-sm font-medium text-gray-900 dark:text-gray-100">
            <CallRegular className="h-4 w-4 text-indigo-500" />
            <span>{t("VoWiFi 实时语音通话")}</span>
            <span
              className={`rounded-full px-2 py-0.5 text-xs font-medium ${
                canVoiceCall
                  ? "bg-emerald-500/15 text-emerald-600 dark:text-emerald-400"
                  : "bg-amber-500/15 text-amber-600 dark:text-amber-400"
              }`}
            >
              {canVoiceCall ? t("IMS 已就绪") : t("IMS 未就绪")}
            </span>
          </div>
          <div className="text-xs text-gray-500 dark:text-gray-400">
            {associatedNumber
              ? `${t("本机号码")}：${associatedNumber} · ${t("通道")}：${transport || "vowifi"}`
              : `${t("通道")}：${transport || "vowifi"}`}
          </div>
        </div>
        {!window.isSecureContext ? (
          <div className="rounded-lg border border-amber-300/70 bg-amber-50 px-3 py-1.5 text-xs text-amber-700 dark:border-amber-500/30 dark:bg-amber-500/10 dark:text-amber-300">
            {t("当前非 HTTPS/localhost 环境，浏览器将禁止调用麦克风")}
          </div>
        ) : null}
      </div>

      {incomingCall ? (
        <div className="flex flex-wrap items-center justify-between gap-3 rounded-xl border border-emerald-300 bg-emerald-50/90 p-4 dark:border-emerald-500/40 dark:bg-emerald-500/10">
          <div>
            <div className="text-xs font-medium text-emerald-700 dark:text-emerald-300">
              {t("来电振铃")}
            </div>
            <div className="mt-0.5 font-mono text-lg font-semibold text-gray-900 dark:text-gray-100">
              {incomingCall.number || incomingCall.peer || t("未知号码")}
            </div>
          </div>
          <div className="flex items-center gap-2">
            <Button
              variant="primary"
              loading={busyAction === "answer"}
              onClick={() => void handleAnswer(incomingCall.id)}
              icon={<CallRegular />}
            >
              {t("接听")}
            </Button>
            <Button
              variant="danger"
              loading={busyAction === "hangup"}
              onClick={() => void handleHangup(incomingCall.id)}
              icon={<CallEndRegular />}
            >
              {t("拒接")}
            </Button>
          </div>
        </div>
      ) : null}

      {activeCall && (!incomingCall || activeCall.id !== incomingCall.id) ? (
        <div className="rounded-xl border border-indigo-200 bg-indigo-50/60 p-4 dark:border-indigo-500/30 dark:bg-indigo-500/10">
          <div className="flex flex-wrap items-center justify-between gap-3">
            <div>
              <div className="flex items-center gap-2">
                <span className="font-mono text-lg font-semibold text-gray-900 dark:text-gray-100">
                  {activeCall.number || activeCall.peer || t("未知号码")}
                </span>
                <span className="rounded-full bg-indigo-500/15 px-2 py-0.5 text-xs font-medium text-indigo-600 dark:text-indigo-300">
                  {callStateLabel(activeCall.state, t)}
                </span>
                {activeCall.state === "active" ? (
                  <span className="font-mono text-sm text-gray-600 dark:text-gray-300">
                    {formatDuration(activeDurationSec)}
                  </span>
                ) : null}
              </div>
              <div className="mt-1 flex flex-wrap items-center gap-2 text-xs text-gray-500 dark:text-gray-400">
                <span className="inline-flex items-center gap-1">
                  <Speaker2Regular className="h-3.5 w-3.5" />
                  {audioState === "connected"
                    ? `${audioError ? `${t("浏览器语音已连接")} · ${audioError}` : `${t("浏览器实时语音已连接")}（${audioStats.codec ? `${audioStats.codec} ` : ""}${Math.round(audioStats.sampleRate / 1000)}kHz PCM）`} (RX:${audioStats.rxFrames} / TX:${audioStats.txFrames})`
                    : audioState === "connecting"
                      ? t("正在建立浏览器语音通道...")
                      : audioState === "error"
                        ? `${t("语音通道异常")}：${audioError}`
                        : t("等待媒体通道就绪")}
                </span>
                {dtmfSent ? (
                  <span className="rounded bg-gray-200/80 px-1.5 py-0.5 font-mono text-gray-700 dark:bg-gray-800 dark:text-gray-300">
                    DTMF: {dtmfSent}
                  </span>
                ) : null}
              </div>
            </div>
            <div className="flex items-center gap-2">
              {activeCall.state === "active" ? (
                <Button
                  onClick={toggleMute}
                  icon={muted ? <MicOffRegular /> : <MicRegular />}
                >
                  {muted ? t("取消静音") : t("静音")}
                </Button>
              ) : null}
              {audioStats.audioSuspended ? (
                <Button variant="primary" onClick={() => void bridgeRef.current?.unlockAudio()}>
                  {t("点击开启声音")}
                </Button>
              ) : null}
              {activeCall.media_ready && audioState !== "connected" ? (
                <Button
                  onClick={() => {
                    ensureAudioUnlocked();
                    void connectAudio(activeCall.id);
                  }}
                >
                  {t("重连语音")}
                </Button>
              ) : null}
              <Button
                variant="danger"
                loading={busyAction === "hangup"}
                onClick={() => void handleHangup(activeCall.id)}
                icon={<CallEndRegular />}
              >
                {t("挂断")}
              </Button>
            </div>
          </div>
        </div>
      ) : null}

      <div className="mx-auto max-w-sm rounded-xl border border-gray-200/80 bg-white/80 p-5 dark:border-gray-800 dark:bg-gray-900/60">
        <div className="mb-3 flex items-center gap-2">
          <Input
            value={dialNumber}
            onChange={(e) => setDialNumber(e.target.value)}
            placeholder={
              activeCall?.state === "active"
                ? t("通话中点击下方按键发送 DTMF")
                : t("输入号码（如 +12135550100）")
            }
            disabled={activeCall?.state === "active"}
            className="font-mono text-base"
          />
          {activeCall?.state !== "active" ? (
            <Button onClick={() => setDialNumber((prev) => prev.slice(0, -1))}>
              {t("退格")}
            </Button>
          ) : null}
        </div>

        <div className="grid grid-cols-3 gap-2">
          {KEYPAD.flat().map((key) => (
            <button
              key={key}
              type="button"
              onClick={() => void handleKeyPress(key)}
              className="flex h-12 items-center justify-center rounded-xl border border-gray-200 bg-gray-50 font-mono text-lg font-semibold text-gray-800 transition hover:bg-indigo-50 hover:border-indigo-300 active:scale-95 dark:border-gray-700 dark:bg-gray-800/70 dark:text-gray-100 dark:hover:bg-indigo-500/20"
            >
              {key}
            </button>
          ))}
        </div>

        {activeCall?.state !== "active" ? (
          <div className="mt-3 flex items-center gap-2">
            <Button
              onClick={() => setDialNumber((prev) => (prev.startsWith("+") ? prev : `+${prev}`))}
              className="w-16"
            >
              +
            </Button>
            <Button
              variant="primary"
              className="flex-1"
              loading={busyAction === "dial"}
              disabled={!canVoiceCall || !dialNumber.trim()}
              onClick={() => void handleDial()}
              icon={<CallRegular />}
            >
              {t("拨打")}
            </Button>
          </div>
        ) : null}
      </div>
    </div>
  );
}
