export type VoiceAudioState = "idle" | "connecting" | "connected" | "error";

export interface VoiceAudioCallbacks {
  onStateChange?: (state: VoiceAudioState, detail?: string) => void;
  onStats?: (stats: { rxFrames: number; txFrames: number; audioSuspended: boolean }) => void;
}

const WORKLET_SOURCE = `
class PcmCaptureProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this._ratio = sampleRate / 8000;
    this._phase = 0;
    this._out = new Int16Array(160);
    this._outIndex = 0;
  }

  process(inputs) {
    const input = inputs[0];
    if (!input || !input[0]) return true;
    const channel = input[0];
    let i = this._phase;
    while (i < channel.length) {
      const idx = Math.floor(i);
      const frac = i - idx;
      const s0 = channel[idx] || 0;
      const s1 = idx + 1 < channel.length ? channel[idx + 1] : s0;
      const sample = Math.max(-1, Math.min(1, s0 + (s1 - s0) * frac));
      this._out[this._outIndex++] = sample < 0 ? sample * 0x8000 : sample * 0x7fff;
      if (this._outIndex >= this._out.length) {
        const copy = new Int16Array(this._out);
        this.port.postMessage(copy.buffer, [copy.buffer]);
        this._outIndex = 0;
      }
      i += this._ratio;
    }
    this._phase = i - channel.length;
    return true;
  }
}
registerProcessor("vocat-pcm-capture", PcmCaptureProcessor);
`;

export function createUnlockedAudioContext(): AudioContext | null {
  try {
    const AudioCtx =
      window.AudioContext ||
      (window as unknown as { webkitAudioContext: typeof AudioContext }).webkitAudioContext;
    const ctx = new AudioCtx();
    if (ctx.state === "suspended") {
      void ctx.resume().catch(() => {});
    }
    return ctx;
  } catch {
    return null;
  }
}

export class VoiceAudioBridge {
  private ws: WebSocket | null = null;
  private ctx: AudioContext | null = null;
  private ownsCtx = false;
  private stream: MediaStream | null = null;
  private workletNode: AudioWorkletNode | null = null;
  private sourceNode: MediaStreamAudioSourceNode | null = null;
  private workletUrl: string | null = null;
  private nextPlayTime = 0;
  private muted = false;
  private closed = false;
  private rxFrames = 0;
  private txFrames = 0;
  private statsTimer: number | null = null;
  private readonly callbacks: VoiceAudioCallbacks;

  constructor(callbacks: VoiceAudioCallbacks = {}) {
    this.callbacks = callbacks;
  }

  setMuted(muted: boolean) {
    this.muted = muted;
  }

  async unlockAudio(): Promise<boolean> {
    if (!this.ctx) return false;
    try {
      if (this.ctx.state === "suspended") {
        await this.ctx.resume();
      }
      this.emitStats();
      return this.ctx.state === "running";
    } catch {
      return false;
    }
  }

  private emitStats() {
    this.callbacks.onStats?.({
      rxFrames: this.rxFrames,
      txFrames: this.txFrames,
      audioSuspended: this.ctx ? this.ctx.state !== "running" : false,
    });
  }

  async start(deviceId: string, callId: string, existingCtx?: AudioContext | null): Promise<void> {
    this.closed = false;
    this.rxFrames = 0;
    this.txFrames = 0;
    this.callbacks.onStateChange?.("connecting");

    let micWarning = "";
    if (navigator.mediaDevices && typeof navigator.mediaDevices.getUserMedia === "function") {
      try {
        this.stream = await navigator.mediaDevices.getUserMedia({
          audio: {
            echoCancellation: true,
            noiseSuppression: true,
            autoGainControl: true,
            channelCount: 1,
          },
        });
      } catch {
        try {
          this.stream = await navigator.mediaDevices.getUserMedia({ audio: true });
        } catch (err) {
          const reason = err instanceof Error ? err.message : "未检测到可用麦克风";
          micWarning = `仅收听模式（${reason}）`;
          this.stream = null;
        }
      }
    } else {
      micWarning = window.isSecureContext
        ? "仅收听模式（当前浏览器不支持麦克风采集）"
        : "仅收听模式（非 HTTPS/localhost 环境无法调用麦克风）";
    }

    if (this.closed) {
      this.close();
      return;
    }

    if (existingCtx && existingCtx.state !== "closed") {
      this.ctx = existingCtx;
      this.ownsCtx = false;
    } else {
      const AudioCtx =
        window.AudioContext ||
        (window as unknown as { webkitAudioContext: typeof AudioContext }).webkitAudioContext;
      this.ctx = new AudioCtx();
      this.ownsCtx = true;
    }
    // Never await resume() here: outside a user gesture Chrome/Safari may keep
    // resume() pending forever, which would block WebSocket creation!
    if (this.ctx.state === "suspended") {
      void this.ctx.resume().then(() => this.emitStats()).catch(() => {});
    }

    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = `${proto}//${window.location.host}/api/devices/${encodeURIComponent(deviceId)}/calls/media?call_id=${encodeURIComponent(callId)}`;
    const ws = new WebSocket(wsUrl);
    ws.binaryType = "arraybuffer";
    this.ws = ws;

    if (this.stream && this.ctx.audioWorklet) {
      try {
        const blob = new Blob([WORKLET_SOURCE], { type: "application/javascript" });
        this.workletUrl = URL.createObjectURL(blob);
        await this.ctx.audioWorklet.addModule(this.workletUrl);
        if (!this.closed && this.ctx && this.stream) {
          this.sourceNode = this.ctx.createMediaStreamSource(this.stream);
          this.workletNode = new AudioWorkletNode(this.ctx, "vocat-pcm-capture");
          this.workletNode.port.onmessage = (event: MessageEvent<ArrayBuffer>) => {
            if (this.closed || this.muted || !this.ws || this.ws.readyState !== WebSocket.OPEN) {
              return;
            }
            this.ws.send(event.data);
            this.txFrames++;
          };
          this.sourceNode.connect(this.workletNode);
        }
      } catch (err) {
        const reason = err instanceof Error ? err.message : "AudioWorklet 初始化失败";
        micWarning = `仅收听模式（${reason}）`;
      }
    }

    this.statsTimer = window.setInterval(() => this.emitStats(), 500);

    ws.onopen = () => {
      if (!this.closed) {
        this.callbacks.onStateChange?.("connected", micWarning);
        this.emitStats();
      }
    };

    ws.onmessage = (event: MessageEvent) => {
      if (this.closed || !(event.data instanceof ArrayBuffer)) return;
      this.rxFrames++;
      this.playPCM(event.data);
    };

    ws.onerror = () => {
      if (!this.closed) {
        this.callbacks.onStateChange?.("error", "音频 WebSocket 连接异常");
      }
    };

    ws.onclose = () => {
      if (!this.closed) {
        this.callbacks.onStateChange?.("idle");
      }
    };
  }

  private playPCM(buffer: ArrayBuffer) {
    if (!this.ctx || buffer.byteLength < 2) return;
    if (this.ctx.state === "suspended") {
      void this.ctx.resume().catch(() => {});
    }
    const view = new DataView(buffer);
    const sampleCount = Math.floor(buffer.byteLength / 2);
    const audioBuffer = this.ctx.createBuffer(1, sampleCount, 8000);
    const channel = audioBuffer.getChannelData(0);
    for (let i = 0; i < sampleCount; i++) {
      channel[i] = view.getInt16(i * 2, true) / 32768;
    }
    const source = this.ctx.createBufferSource();
    source.buffer = audioBuffer;
    source.connect(this.ctx.destination);

    const now = this.ctx.currentTime;
    if (this.nextPlayTime < now || this.nextPlayTime > now + 0.35) {
      this.nextPlayTime = now + 0.04;
    }
    source.start(this.nextPlayTime);
    this.nextPlayTime += audioBuffer.duration;
  }

  close() {
    this.closed = true;
    if (this.statsTimer !== null) {
      window.clearInterval(this.statsTimer);
      this.statsTimer = null;
    }
    if (this.workletNode) {
      this.workletNode.port.onmessage = null;
      this.workletNode.disconnect();
      this.workletNode = null;
    }
    if (this.sourceNode) {
      this.sourceNode.disconnect();
      this.sourceNode = null;
    }
    if (this.stream) {
      for (const track of this.stream.getTracks()) {
        track.stop();
      }
      this.stream = null;
    }
    if (this.ws) {
      this.ws.onopen = null;
      this.ws.onmessage = null;
      this.ws.onerror = null;
      this.ws.onclose = null;
      if (this.ws.readyState === WebSocket.OPEN || this.ws.readyState === WebSocket.CONNECTING) {
        this.ws.close();
      }
      this.ws = null;
    }
    if (this.ctx && this.ownsCtx) {
      void this.ctx.close();
    }
    this.ctx = null;
    this.ownsCtx = false;
    if (this.workletUrl) {
      URL.revokeObjectURL(this.workletUrl);
      this.workletUrl = null;
    }
    this.nextPlayTime = 0;
  }
}
