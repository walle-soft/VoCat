export type VoiceAudioState = "idle" | "connecting" | "connected" | "error";

export interface VoiceAudioStats {
  rxFrames: number;
  txFrames: number;
  audioSuspended: boolean;
  codec: string;
  sampleRate: number;
}

export interface VoiceAudioCallbacks {
  onStateChange?: (state: VoiceAudioState, detail?: string) => void;
  onStats?: (stats: VoiceAudioStats) => void;
}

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
  private captureNode: AudioWorkletNode | null = null;
  private playbackNode: AudioWorkletNode | null = null;
  private sourceNode: MediaStreamAudioSourceNode | null = null;
  private playbackFilter: BiquadFilterNode | null = null;
  private playbackGain: GainNode | null = null;
  private captureFilter: BiquadFilterNode | null = null;
  private nextPlayTime = 0;
  private muted = false;
  private closed = false;
  private rxFrames = 0;
  private txFrames = 0;
  private codec = "";
  private sampleRate = 8000;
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

  private applyAudioFormat(codec: string, sampleRate: number) {
    const rate = sampleRate >= 16000 ? 16000 : 8000;
    this.codec = codec;
    this.sampleRate = rate;
    const cutoff = rate >= 16000 ? 7000 : 3400;
    if (this.playbackFilter) {
      this.playbackFilter.frequency.value = cutoff;
    }
    if (this.captureFilter) {
      this.captureFilter.frequency.value = cutoff;
    }
    this.playbackNode?.port.postMessage({ type: "config", sampleRate: rate });
    this.captureNode?.port.postMessage({ type: "config", sampleRate: rate });
    this.emitStats();
  }

  private emitStats() {
    this.callbacks.onStats?.({
      rxFrames: this.rxFrames,
      txFrames: this.txFrames,
      audioSuspended: this.ctx ? this.ctx.state !== "running" : false,
      codec: this.codec,
      sampleRate: this.sampleRate,
    });
  }

  async start(deviceId: string, callId: string, existingCtx?: AudioContext | null): Promise<void> {
    this.closed = false;
    this.rxFrames = 0;
    this.txFrames = 0;
    this.codec = "";
    this.sampleRate = 8000;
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
    if (this.ctx.state === "suspended") {
      void this.ctx.resume().then(() => this.emitStats()).catch(() => {});
    }

    // Load AudioWorklet from same-origin static asset so strict CSP (script-src 'self') allows it.
    let workletLoaded = false;
    if (this.ctx.audioWorklet) {
      try {
        await this.ctx.audioWorklet.addModule("/voice-worklet.js");
        workletLoaded = true;
        if (!this.closed && this.ctx) {
          this.playbackNode = new AudioWorkletNode(this.ctx, "vocat-pcm-playback");
          this.playbackFilter = this.ctx.createBiquadFilter();
          this.playbackFilter.type = "lowpass";
          this.playbackFilter.frequency.value = 3400;
          this.playbackFilter.Q.value = 0.707;
          this.playbackGain = this.ctx.createGain();
          this.playbackGain.gain.value = 0.85;
          this.playbackNode.connect(this.playbackFilter);
          this.playbackFilter.connect(this.playbackGain);
          this.playbackGain.connect(this.ctx.destination);
        }
      } catch (err) {
        const reason = err instanceof Error ? err.message : "AudioWorklet 加载失败";
        micWarning = `仅收听模式（${reason}）`;
      }
    }

    if (this.closed) {
      this.close();
      return;
    }

    const proto = window.location.protocol === "https:" ? "wss:" : "ws:";
    const wsUrl = `${proto}//${window.location.host}/api/devices/${encodeURIComponent(deviceId)}/calls/media?call_id=${encodeURIComponent(callId)}`;
    const ws = new WebSocket(wsUrl);
    ws.binaryType = "arraybuffer";
    this.ws = ws;

    if (this.stream && workletLoaded && this.ctx) {
      try {
        this.sourceNode = this.ctx.createMediaStreamSource(this.stream);
        this.captureNode = new AudioWorkletNode(this.ctx, "vocat-pcm-capture");
        this.captureNode.port.onmessage = (event: MessageEvent<ArrayBuffer>) => {
          if (this.closed || this.muted || !this.ws || this.ws.readyState !== WebSocket.OPEN) {
            return;
          }
          this.ws.send(event.data);
          this.txFrames++;
        };
        this.captureFilter = this.ctx.createBiquadFilter();
        this.captureFilter.type = "lowpass";
        this.captureFilter.frequency.value = 3400;
        this.captureFilter.Q.value = 0.707;
        this.sourceNode.connect(this.captureFilter);
        this.captureFilter.connect(this.captureNode);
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
      if (this.closed) return;
      if (typeof event.data === "string") {
        try {
          const msg = JSON.parse(event.data) as {
            type?: string;
            codec?: string;
            sample_rate?: number;
          };
          if (msg.type === "config" && typeof msg.sample_rate === "number") {
            this.applyAudioFormat(msg.codec || "", msg.sample_rate);
          }
        } catch {
          // Ignore malformed control frames.
        }
        return;
      }
      if (!(event.data instanceof ArrayBuffer)) return;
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
    if (this.playbackNode) {
      this.playbackNode.port.postMessage(buffer, [buffer]);
      return;
    }
    // Fallback if AudioWorklet is not supported.
    const view = new DataView(buffer);
    const sampleCount = Math.floor(buffer.byteLength / 2);
    const audioBuffer = this.ctx.createBuffer(1, sampleCount, this.sampleRate);
    const channel = audioBuffer.getChannelData(0);
    for (let i = 0; i < sampleCount; i++) {
      channel[i] = view.getInt16(i * 2, true) / 32768;
    }
    const source = this.ctx.createBufferSource();
    source.buffer = audioBuffer;
    source.connect(this.ctx.destination);

    const now = this.ctx.currentTime;
    if (this.nextPlayTime < now || this.nextPlayTime > now + 0.35) {
      this.nextPlayTime = now + 0.06;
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
    if (this.captureNode) {
      this.captureNode.port.onmessage = null;
      this.captureNode.disconnect();
      this.captureNode = null;
    }
    if (this.playbackNode) {
      this.playbackNode.disconnect();
      this.playbackNode = null;
    }
    if (this.playbackFilter) {
      this.playbackFilter.disconnect();
      this.playbackFilter = null;
    }
    if (this.playbackGain) {
      this.playbackGain.disconnect();
      this.playbackGain = null;
    }
    if (this.captureFilter) {
      this.captureFilter.disconnect();
      this.captureFilter = null;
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
      try {
        this.ws.close();
      } catch {
        // Ignore close errors.
      }
      this.ws = null;
    }
    if (this.ctx) {
      if (this.ownsCtx) {
        void this.ctx.close().catch(() => {});
      }
      this.ctx = null;
      this.ownsCtx = false;
    }
  }
}
