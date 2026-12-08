function base64url(value) {
  const bytes = new TextEncoder().encode(JSON.stringify(value));
  let text = "";
  for (let i = 0; i < bytes.length; i += 8192) text += String.fromCharCode(...bytes.subarray(i, i + 8192));
  return btoa(text).replaceAll("+", "-").replaceAll("/", "_").replace(/=+$/, "");
}

export class SandboxContainer {
  #instance;
  #pending;
  #transport;
  #timeout;

  constructor({transport, images, id}) {
    this.#transport = transport;
    this.#instance = id;
    Object.defineProperty(this, "images", {value: Object.freeze({...images}), enumerable: true});
  }

  get running() { return Boolean(this.#instance || this.#pending); }

  start(options = {}) {
    if (this.running) throw new Error("Container is already running");
    if (!Object.values(this.images).includes(options.image)) throw new TypeError("Expected a configured container image");
    if (options.enableInternet === true || options.containerSnapshot !== undefined) {
      throw new TypeError("Container Internet access or snapshot restore is unavailable");
    }
    const promise = this.#transport.call("/start", {
      image: options.image,
      entrypoint: options.entrypoint,
      env: options.env,
      instance: options.instance,
    }).then(({id}) => { this.#instance = id; });
    this.#pending = promise;
    void promise.catch(() => {}).finally(() => {
      if (this.#pending === promise) this.#pending = undefined;
    });
  }

  async #requireInstance() {
    if (this.#pending) await this.#pending;
    if (!this.#instance) throw new Error("Container is stopped");
    return this.#instance;
  }

  async setInactivityTimeout(ms) {
    if (!Number.isSafeInteger(ms) || ms <= 0 || ms > 3600000) throw new TypeError("Invalid container inactivity timeout");
    this.#timeout = Math.ceil(ms / 1000);
    await this.#renew(await this.#requireInstance());
  }

  async #renew(id) {
    try {
      await this.#transport.call("/timeout", {seconds: this.#timeout}, id);
    } catch (error) {
      if (error.name === "ContainerStopped" && this.#instance === id) this.#instance = undefined;
      throw error;
    }
  }

  async destroy() {
    const id = await this.#requireInstance();
    await this.#transport.call("/destroy", {}, id);
    if (this.#instance === id) this.#instance = undefined;
  }

  async exec(argv, options = {}) {
    if (!Array.isArray(argv) || !argv.length || argv.some(a => typeof a !== "string")) throw new TypeError("Invalid container argv");
    if (options.user !== undefined || options.pty) throw new TypeError("Container user selection and PTY are unavailable");
    const id = await this.#requireInstance();
    if (this.#timeout) await this.#renew(id);
    const abort = new AbortController();
    let cancellationHandle;
    const cancellation = options.signal && new ReadableStream({
      start(controller) { cancellationHandle = controller; },
      cancel() { cancellationHandle = undefined; },
    });
    const stop = () => {
      abort.abort(options.signal.reason);
      cancellationHandle?.close();
      cancellationHandle = undefined;
    };
    options.signal?.throwIfAborted();
    options.signal?.addEventListener("abort", stop, {once: true});
    const pipe = options.stdin === "pipe" ? new TransformStream() : undefined;
    const input = pipe?.readable || options.stdin;
    let response;
    try {
      response = await this.#transport.exec(id, base64url({argv, cwd: options.cwd, env: options.env}), input, cancellation);
    } catch (error) {
      if (error.name === "ContainerStopped" && this.#instance === id) this.#instance = undefined;
      options.signal?.removeEventListener("abort", stop);
      throw error;
    }
    return processResult(response, pipe?.writable, options, abort, () => options.signal?.removeEventListener("abort", stop));
  }
}

function processResult(response, stdin, options, abort, cleanup) {
  const output = options.stdout === "ignore" ? null : new TransformStream();
  const errors = options.stderr === "ignore" || options.stderr === "combined" ? null : new TransformStream();
  const stdout = output?.writable.getWriter();
  const stderr = errors?.writable.getWriter();
  const reader = response.body.getReader();
  const cancel = () => {
    const reason = abort.signal.reason;
    void reader.cancel(reason).catch(() => {});
    void stdout?.abort(reason).catch(() => {});
    void stderr?.abort(reason).catch(() => {});
  };
  if (abort.signal.aborted) cancel();
  else abort.signal.addEventListener("abort", cancel, {once: true});
  const exitCode = (async () => {
    let pending = new Uint8Array();
    let code;
    try {
      for (;;) {
        const {done, value} = await reader.read();
        if (done) break;
        const data = new Uint8Array(pending.length + value.length);
        data.set(pending);
        data.set(value, pending.length);
        let i = 0;
        while (data.length - i >= 5) {
          const size = new DataView(data.buffer, i + 1, 4).getUint32(0);
          if (size > 65536 || code !== undefined) throw new Error("Invalid container process frame");
          if (data.length - i - 5 < size) break;
          const frame = data.slice(i + 5, i + 5 + size);
          if (data[i] === 1) await stdout?.write(frame);
          else if (data[i] === 2) await (options.stderr === "combined" ? stdout : stderr)?.write(frame);
          else if (data[i] === 3 && size === 4) code = new DataView(frame.buffer).getUint32(0);
          else throw new Error("Invalid container process frame type");
          i += 5 + size;
        }
        pending = data.slice(i);
      }
      if (pending.length || code === undefined) throw new Error("Container process stream ended early");
      await Promise.all([stdout?.close(), stderr?.close()]);
      return code;
    } catch (error) {
      await Promise.allSettled([stdout?.abort(error), stderr?.abort(error), reader.cancel(error)]);
      throw error;
    } finally {
      reader.releaseLock();
      abort.signal.removeEventListener("abort", cancel);
      cleanup();
    }
  })();
  void exitCode.catch(() => {});
  return {
    stdin,
    stdout: output?.readable,
    stderr: errors?.readable,
    exitCode,
    isPty: false,
    kill() { abort.abort(); },
    async output() {
      const [out, err, code] = await Promise.all([
        new Response(output?.readable).arrayBuffer(),
        new Response(errors?.readable).arrayBuffer(),
        exitCode,
      ]);
      return {stdout: out, stderr: err, exitCode: code};
    },
  };
}
