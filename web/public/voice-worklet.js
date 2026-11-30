class PcmCaptureProcessor extends AudioWorkletProcessor {
  constructor() {
    super();
    this._configure(8000);
    this.port.onmessage = (event) => {
      const msg = event.data;
      if (msg && typeof msg === "object" && msg.type === "config" && typeof msg.sampleRate === "number") {
        this._configure(msg.sampleRate);
      }
    };
  }

  _configure(targetRate) {
    const rate = targetRate === 16000 ? 16000 : 8000;
    this._targetRate = rate;
    this._ratio = sampleRate / rate;
    this._acc = 0;
    this._count = 0;
    this._phase = 0;
    this._out = new Int16Array(Math.round(rate * 0.02)); // 20ms frame: 160 @ 8kHz, 320 @ 16kHz
    this._outIndex = 0;
  }

  process(inputs) {
    const input = inputs[0];
    if (!input || !input[0]) return true;
    const channel = input[0];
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
    this._configure(8000);

    this.port.onmessage = (event) => {
      const data = event.data;
      if (data && typeof data === "object" && !(data instanceof ArrayBuffer)) {
        if (data.type === "config" && typeof data.sampleRate === "number") {
          this._configure(data.sampleRate);
        }
        return;
      }
      const buf = data;
      if (!(buf instanceof ArrayBuffer) || buf.byteLength < 2) return;
      const view = new DataView(buf);
      const n = Math.floor(buf.byteLength / 2);
      if (this._available + n > this._maxBuffered) {
        const drop = this._available + n - this._dropTarget;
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
      if (!this._primed && this._available >= this._primeSamples) {
        this._primed = true;
      }
    };
  }

  _configure(targetRate) {
    const rate = targetRate === 16000 ? 16000 : 8000;
    this._targetRate = rate;
    this._cap = rate; // 1 second ring buffer
    this._ring = new Float32Array(this._cap);
    this._readPos = 0;
    this._writePos = 0;
    this._available = 0;
    this._primed = false;
    this._frac = 0;
    this._step = rate / sampleRate;
    this._primeSamples = Math.round(rate * 0.1); // 100ms pre-buffer
    this._maxBuffered = Math.round(rate * 0.35); // 350ms ceiling
    this._dropTarget = Math.round(rate * 0.125); // 125ms trim target
    this._curSample = 0;
    this._nextSample = 0;
    this._hasSample = false;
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
