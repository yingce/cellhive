import { useCallback, useEffect, useMemo, useRef, useState } from 'react';

export const segment = encodeURIComponent;

export function url(path, fields = {}) {
  const query = new URLSearchParams();
  for (const [key, value] of Object.entries(fields)) {
    if (value !== '' && value != null) query.set(key, value);
  }
  return query.size ? path + '?' + query : path;
}

export const account = (namespace, path) => '/client/v4/accounts/' + segment(namespace) + path;
export const dashboard = (name, fields) => url('/v1/control/dashboard/' + name, fields);
export const control = (name, namespace, fields) => url('/v1/control/' + name, { namespace, ...fields });

export function client(token, onUnauthorized) {
  return async (path, { method = 'GET', json, body, raw = false, headers, signal } = {}) => {
    const requestHeaders = new Headers(headers);
    requestHeaders.set('Authorization', 'Bearer ' + (typeof token === 'function' ? await token() : token));
    if (json !== undefined) {
      requestHeaders.set('Content-Type', 'application/json');
      body = JSON.stringify(json);
    }
    const response = await fetch(path, {
      method, headers: requestHeaders, body, signal, cache: 'no-store', redirect: 'error',
    });
    if (!response.ok) {
      const message = await response.text();
      let detail = message.trim().slice(0, 500);
      let code;
      try {
        const payload = JSON.parse(message);
        code = typeof payload.error === 'string' ? payload.error : payload.error?.code;
        detail = payload.message || payload.error?.message || payload.errors?.[0]?.message || detail;
      } catch {
        // Some native routes return plain text.
      }
      if (response.status === 401) onUnauthorized?.();
      throw Object.assign(new Error(detail || 'Request failed (' + response.status + ')'), { code, status: response.status });
    }
    if (raw) return response;
    const payload = await response.text();
    return payload ? JSON.parse(payload) : null;
  };
}

export function useLoad(api, path) {
  const [revision, setRevision] = useState(0);
  const [result, setResult] = useState(null);
  const pending = useRef(null);
  const refresh = useCallback(() => {
    if (!path || (pending.current?.api === api && pending.current.path === path)) return;
    pending.current = { api, path };
    setRevision(current => current + 1);
  }, [api, path]);
  useEffect(() => {
    if (!path) return;
    const abort = new AbortController();
    const request = { api, path, revision };
    pending.current = request;
    const settle = outcome => {
      if (abort.signal.aborted) return;
      if (pending.current === request) pending.current = null;
      setResult({ ...request, ...outcome });
    };
    api(path, { signal: abort.signal }).then(value => settle({ value }), error => settle({ error }));
    return () => {
      abort.abort();
      if (pending.current === request) pending.current = null;
    };
  }, [api, path, revision]);
  const previous = result?.path === path && result.api === api ? result : null;
  const current = previous?.revision === revision ? previous : null;
  return { ...current, staleValue: previous?.value, loading: Boolean(path && !current), refresh };
}

export function usePagedCursor() {
  const [cursors, setCursors] = useState(['']);
  return {
    cursor: cursors.at(-1), page: cursors.length,
    reset: () => setCursors(['']),
    previous: cursors.length > 1 ? () => setCursors(current => current.slice(0, -1)) : null,
    next: value => value ? () => setCursors(current => current.at(-1) === value ? current : [...current, value]) : null,
  };
}

export function useScopedAPI(api, scope) {
  const controller = useMemo(() => new AbortController(), [api, scope]);
  useEffect(() => () => controller.abort(), [controller]);
  return useCallback(async (path, options = {}) => {
    const signal = options.signal ? AbortSignal.any([options.signal, controller.signal]) : controller.signal;
    signal.throwIfAborted();
    const response = await api(path, { ...options, signal });
    signal.throwIfAborted();
    return response;
  }, [api, controller]);
}

export function useAction() {
  const inFlight = useRef(false);
  const [pending, setPending] = useState(false);
  const [feedback, setFeedback] = useState(null);
  const run = async (task, message) => {
    if (inFlight.current) return;
    inFlight.current = true;
    setPending(true);
    setFeedback(null);
    try {
      await task();
      if (message) setFeedback({ message });
    } catch (error) {
      setFeedback({ message: error.message, error: true });
    } finally {
      inFlight.current = false;
      setPending(false);
    }
  };
  return { run, pending, feedback, clear: () => setFeedback(null) };
}

export function download(blob, name) {
  const objectURL = URL.createObjectURL(blob);
  const link = document.createElement('a');
  link.href = objectURL;
  link.download = name;
  link.click();
  setTimeout(() => URL.revokeObjectURL(objectURL), 30_000);
}

export function readSample(response, limit = 128 * 1024) {
  return new Response(response.body.pipeThrough(new TransformStream({
    start() { this.remaining = limit + 1; },
    transform(chunk, stream) {
      stream.enqueue(chunk.subarray(0, this.remaining));
      this.remaining -= chunk.length;
      if (this.remaining <= 0) stream.terminate();
    },
  }))).arrayBuffer().then(buffer => {
    const bytes = new Uint8Array(buffer);
    return textPreview(bytes.subarray(0, limit), bytes.length > limit);
  });
}

function textPreview(bytes, truncated) {
  try {
    const decoder = new TextDecoder('utf-8', { fatal: true, ignoreBOM: true });
    const text = decoder.decode(bytes, { stream: truncated });
    return { text: text.includes('\0') ? null : text, truncated };
  } catch {
    return { text: null, truncated };
  }
}

export function decodePreview(value, truncated) {
  return textPreview(Uint8Array.from(atob(value), char => char.charCodeAt(0)), truncated);
}
