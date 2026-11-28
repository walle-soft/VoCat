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
    this._acc = 0;
    this._count = 0;
    this._phase = 0;
    this._out = new Int16Array(160);
    this._outIndex = 0;
  }

  process(inputs) {
    const input = inputs[0];
    if (!input || !input[0]) return true;
    const channel = input[0];
    // Box-filter averaging across each 8kHz sample window reduces aliasing.
    for (let i = 0; i < channel.length; i++) {
      this._acc += channel[i];
      this._count++;
      this._phase += 1;
      if (this._phase >= this._ratio) {
        this._phase -= this._ratio;
        const avg = Math.max(-1, Math.min(1, this._acc / this._count));
        this._acc = 0;
        this._count = 0;
        this._out[this._outIndex++] = avg < 0 ? avg * 0x8000 : avg * 0x7fff;
        if (this._outIndex >= this._out.length) {
          const copy = new Int16Array(this._out);
          this.port.postMessage(copy.buffer, [copy.buffer]);
          this._outIndex = 0;
        }
      }
    }
    return true;
  }
}

class PcmPlaybackProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this._cap = 8000; // 1 second ring buffer at 8 kHz
    this._ring = new Float32Array(this._cap);
    this._readPos = 0;
    this._writePos = 0;
    this._available = 0;
    this._primed = false;
    this._frac = 0;
    this._step = 8000 / sampleRate;
    this._curSample = 0;
    this._nextSample = 0;
    this._hasSample = false;

    this.port.onmessage = (event) => {
      const buf = event.data;
      if (!(buf instanceof ArrayBuffer) || buf.byteLength < 2) return;
      const view = new DataView(buf);
      const n = Math.floor(buf.byteLength / 2);
      // Keep latency bounded (<260ms): drop oldest samples if queue grows too large.
      const maxBuffered = 2080;
      if (this._available + n > maxBuffered) {
        const drop = this._available + n - 800;
        if (drop > 0 && drop <= this._available) {
          this._readPos = (this._readPos + drop) % this._cap;
          this._available -= drop;
        }
      }
      for (let i = 0; i < n; i++) {
        if (this._available >= this._cap) {
          this._readPos = (this._readPos + 1) % this._cap;
          this._available--;
        }
        this._ring[this._writePos] = view.getInt16(i * 2, true) / 32768;
        this._writePos = (this._writePos + 1) % this._cap;
        this._available++;
      }
      if (!this._primed && this._available >= 480) {
        // 60ms jitter pre-buffer before starting continuous output.
        this._primed = true;
      }
    };
  }

  _popSample() {
    if (this._available <= 0) return null;
    const s = this._ring[this._readPos];
    this._readPos = (this._readPos + 1) % this._cap;
    this._available--;
    return s;
  }

  process(_inputs, outputs) {
    const out = outputs[0];
    if (!out || !out[0]) return true;
    const channel = out[0];

    if (!this._primed) {
      channel.fill(0);
      return true;
    }

    if (!this._hasSample) {
      const first = this._popSample();
      if (first === null) {
        this._primed = false;
        channel.fill(0);
        return true;
      }
      this._curSample = first;
      this._nextSample = this._popSample() ?? first;
      this._hasSample = true;
    }

    for (let i = 0; i < channel.length; i++) {
      channel[i] = this._curSample + (this._nextSample - this._curSample) * this._frac;
      this._frac += this._step;
      while (this._frac >= 1) {
        this._frac -= 1;
        this._curSample = this._nextSample;
        const next = this._popSample();
        if (next === null) {
          // Smoothly decay on brief underrun instead of hard-stepping to 0 (no clicks).
          this._nextSample = this._curSample * 0.85;
          if (Math.abs(this._nextSample) < 0.0001) {
            this._nextSample = 0;
            this._primed = false;
            this._hasSample = false;
          }
          break;
        }
        this._nextSample = next;
      }
    }
    return true;
  }
}

registerProcessor("vocat-pcm-capture", PcmCaptureProcessor);
registerProcessor("vocat-pcm-playback", PcmPlaybackProcessor);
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
  private captureNode: AudioWorkletNode | null = null;
  private playbackNode: AudioWorkletNode | null = null;
  private sourceNode: MediaStreamAudioSourceNode | null = null;
  private playbackFilter: BiquadFilterNode | null = null;
  private playbackGain: GainNode | null = null;
  private captureFilter: BiquadFilterNode | null = null;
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
    if (this.playbackNode) {
      this.playbackNode.port.postMessage(buffer, [buffer]);
      return;
    }
    // Fallback if AudioWorklet is not supported.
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
