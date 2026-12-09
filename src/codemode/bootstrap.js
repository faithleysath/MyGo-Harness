(({ io, emit, detach, close, decode, log, branchId, canvasId, taskId }) => {
    const stringify = JSON.stringify;
    const parse = JSON.parse;
    const objectTag = Object.prototype.toString;
    const isView = ArrayBuffer.isView;
    const call = (op, args, data, textDelivery) => io(op, stringify(args), data, textDelivery);
    const getProto = Object.getPrototypeOf;
    const hasOwn = Object.hasOwn;
    const byteProto = Uint8Array.prototype;
    const typedProto = getProto(byteProto);
    const objectProto = Object.prototype;
    // A thenable Uint8Array must still pass through normal promise resolution.
    const plainBytes = () => getProto(byteProto) === typedProto && getProto(typedProto) === objectProto
        && !hasOwn(byteProto, 'then') && !hasOwn(typedProto, 'then') && !hasOwn(objectProto, 'then');
    const chunkSize = 64 * 1024;
    const headerProto = Object.defineProperty(Object.create(null), 'get', {
        value(name) {
            const key = String(name).toLowerCase();
            if (!Object.hasOwn(this, key)) return null;
            const value = this[key];
            return Array.isArray(value) ? value.join(', ') : value;
        },
    });

    function expectOpts(opts, op) {
        if (opts === undefined) return {};
        if (opts === null || typeof opts !== 'object' || Array.isArray(opts) || isView(opts)) {
            throw new TypeError(`${op} options must be an object`);
        }
        return opts;
    }

    function formatValue(value) {
        if (typeof value === 'string') return value;
        if (value === null || typeof value !== 'object') return String(value);
        try {
            if (value instanceof Error) {
                return value.stack || `${value.name || 'Error'}: ${value.message || ''}`;
            }
            const binaryLabel = v => `${v[Symbol.toStringTag] || 'DataView'}(${v.byteLength})`;
            if (isView(value)) return binaryLabel(value);
            const json = stringify(value, (_, v) => isView(v) ? binaryLabel(v) : v);
            if (json !== undefined) return json;
            return objectTag.call(value);
        } catch {
            try { return objectTag.call(value); } catch { return '[object]'; }
        }
    }

    function writeLog(prefix, args) {
        log(prefix + args.map(formatValue).join(' '));
    }

    function reader(id) {
        let done = false;
        let reading = false;
        function finish() {
            if (!done) close(id);
            done = true;
            return { done: true };
        }
        return {
            [Symbol.asyncIterator]() { return this; },
            async return() { return finish(); },
            async next() {
                if (done) return { done: true };
                if (reading) throw new TypeError('stream read already in progress');
                reading = true;
                try {
                    const value = await call('stream.next', { id });
                    return value === null || done ? finish() : { done: false, value };
                } catch (error) {
                    if (done) return { done: true };
                    finish();
                    throw error;
                } finally {
                    reading = false;
                }
            },
        };
    }

    // Both file writes and HTTP uploads pull one chunk at a time. A sink may
    // stop accepting input early (for example, a server returning HTTP 413).
    async function pump(source, id, state) {
        let total = 0;
        while (!state.stopped) {
            const step = await source.next();
            if (state.stopped) break;
            if (step.done) {
                state.finished = true;
                await call('stream.finish', { id });
                break;
            }
            const bytes = step.value;
            if (!(bytes instanceof Uint8Array)) throw new TypeError('expected Uint8Array stream chunks');
            for (let at = 0; at < bytes.length && !state.stopped; at += chunkSize) {
                const part = bytes.subarray(at, at + chunkSize);
                if (await call('stream.write', { id }, part) === false) return total;
                total += part.length;
            }
        }
        return total;
    }

    async function consume(body, open, request) {
        const source = body[Symbol.asyncIterator]();
        const state = { stopped: false, finished: false };
        let id;
        try {
            id = await open();
            if (!request) return await pump(source, id, state);
            const response = request(id);
            try {
                return await Promise.race([response, pump(source, id, state).then(() => response)]);
            } catch (error) {
                // Header delivery can race a failing producer. Discard a response
                // handle that was opened in Rust but never reached the caller.
                response.then(reply => {
                    if (typeof reply.body === 'number') close(reply.body);
                }, () => {});
                throw error;
            }
        } finally {
            state.stopped = true;
            if (id !== undefined) close(id);
            if (!state.finished) {
                // A custom generator can be waiting on arbitrary JS. An early
                // response must not wait for that pending next() to finish.
                Promise.resolve(source.return?.()).catch(() => {});
            }
        }
    }

    // Rust packs the decoded media in one binary reply. Only content slots carry
    // ranges into it; structuredContent and resource links are ordinary JSON.
    async function mcpResult(op, args) {
        const result = await call(op, args);
        if (!Object.hasOwn(result, 'body')) return result;
        const bytes = result.body;
        delete result.body;
        const blocks = result.content ?? (result.contents ?? result.messages).map(entry => entry.content);
        for (const outer of blocks) {
            const block = outer.type === 'resource' ? outer.resource.content : outer;
            if (block.type === 'image' || block.type === 'audio' || block.type === 'video' || block.type === 'blob') {
                const [start, end] = block.data;
                block.data = bytes.subarray(start, end);
            }
        }
        return result;
    }

    async function sendRequest(op, args, body, stream) {
        const response = body?.[Symbol.asyncIterator]
            ? await consume(body, () => call('upload.open', {}), upload => call(op, { ...args, upload }))
            : await call(op, args, body);
        if (response.headers && typeof response.headers === 'object') {
            Object.setPrototypeOf(response.headers, headerProto);
        }
        response.ok = response.status >= 200 && response.status < 300;
        if (stream) {
            response.body = reader(response.body);
        } else {
            response.text = () => decode(response.body, false);
            response.json = () => parse(response.text());
        }
        return response;
    }

    function prepareRequest(headers, body) {
        let reqHeaders = headers;
        let reqBody = body;
        if (body !== undefined && body !== null && !body[Symbol.asyncIterator]
            && typeof body !== 'string' && !(body instanceof Uint8Array)) {
            if (body instanceof URLSearchParams) {
                reqBody = body.toString();
                if (headers === undefined || headers === null || (typeof headers === 'object' && !Array.isArray(headers))) {
                    const hasType = headers && Object.keys(headers).some(k => k.toLowerCase() === 'content-type');
                    if (!hasType) reqHeaders = { ...headers, 'content-type': 'application/x-www-form-urlencoded;charset=UTF-8' };
                }
                return [reqHeaders, reqBody];
            }
            if (isView(body) || body instanceof ArrayBuffer) {
                throw new TypeError('expected string, Uint8Array, URLSearchParams, async iterable, or JSON value');
            }
            const json = stringify(body);
            if (json === undefined) {
                throw new TypeError('request body cannot be serialized as JSON');
            }
            reqBody = json;
            if (headers === undefined || headers === null || (typeof headers === 'object' && !Array.isArray(headers))) {
                const hasType = headers && Object.keys(headers).some(k => k.toLowerCase() === 'content-type');
                if (!hasType) reqHeaders = { ...headers, 'content-type': 'application/json' };
            }
        }
        return [reqHeaders, reqBody];
    }

    function createNode(target) {
        if (typeof target !== 'string' || !target.trim() || target.includes('\0')) {
            throw new TypeError('node target must be a nonempty string');
        }
        const node = target;
        return Object.freeze({
            fs: Object.freeze({
                async read(path, opts) {
                    let normalized;
                    if (typeof opts === 'string') {
                        const enc = opts.toLowerCase();
                        if (enc !== 'utf8' && enc !== 'utf-8') {
                            throw new TypeError('fs.read encoding shorthand only supports "utf8"');
                        }
                        normalized = { encoding: 'utf8' };
                    } else {
                        normalized = expectOpts(opts, 'fs.read');
                        if (typeof normalized.encoding === 'string' && normalized.encoding.toLowerCase() === 'utf-8') {
                            normalized = { ...normalized, encoding: 'utf8' };
                        }
                    }
                    const { encoding, stream = false, offset, length } = normalized;
                    if (stream && encoding !== undefined) throw new TypeError('stream reads produce bytes');
                    if (stream && (offset !== undefined || length !== undefined)) {
                        throw new TypeError('offset and length require a buffered read');
                    }
                    let decoded = false;
                    const textDelivery = encoding === 'utf8' && !stream ? () => (decoded = plainBytes()) : undefined;
                    const value = await call('fs.read', { node, path, encoding, stream, offset, length }, undefined, textDelivery);
                    if (stream) return reader(value);
                    return encoding === 'utf8' && !decoded ? decode(value, false) : value;
                },
                async write(path, data, opts) {
                    const { append } = expectOpts(opts, 'fs.write');
                    if (data?.[Symbol.asyncIterator]) {
                        return consume(data, () => call('fs.write', { node, path, append, stream: true }));
                    }
                    return call('fs.write', { node, path, append }, data);
                },
                async *readDir(path = '.') { yield* reader(await call('fs.readDir', { node, path })); },
                async stat(path, opts) {
                    const { followSymlinks } = expectOpts(opts, 'fs.stat');
                    return call('fs.stat', { node, path, followSymlinks });
                },
                async realpath(path) { return call('fs.realpath', { node, path }); },
                async mkdir(path, opts) {
                    const { recursive } = expectOpts(opts, 'fs.mkdir');
                    await call('fs.mkdir', { node, path, recursive });
                },
                async rename(from, to) { await call('fs.rename', { node, from, to }); },
                async remove(path, opts) {
                    const { recursive } = expectOpts(opts, 'fs.remove');
                    await call('fs.remove', { node, path, recursive });
                },
            }),
            proc: Object.freeze({
                async exec(program, args = [], opts) {
                    const { cwd, env, stdin, timeoutMs, vfsMount } = expectOpts(opts, 'proc.exec');
                    return call('proc.exec', { node, program, args, cwd, env, timeoutMs, vfsMount }, stdin);
                },
            }),
            http: Object.freeze({
                async request(target, opts) {
                    let cfg;
                    if (typeof target === 'string' || target instanceof URL) {
                        cfg = { ...expectOpts(opts, 'http.request'), url: target instanceof URL ? target.href : target };
                    } else {
                        if (opts !== undefined) throw new TypeError('http.request takes (url, options?) or ({ url, ... })');
                        cfg = expectOpts(target, 'http.request');
                        if (cfg.url instanceof URL) cfg = { ...cfg, url: cfg.url.href };
                    }
                    const { url, method, headers, body, timeoutMs, stream = false, followRedirects = false } = cfg;
                    if (typeof stream !== 'boolean') throw new TypeError('stream must be a boolean');
                    if (typeof followRedirects !== 'boolean') throw new TypeError('followRedirects must be a boolean');
                    const [reqHeaders, reqBody] = prepareRequest(headers, body);
                    return sendRequest('http.request', { node, url, method, headers: reqHeaders, timeoutMs, stream, followRedirects }, reqBody, stream);
                },
            }),
            mcp: Object.freeze({
                async servers() { return call('mcp.servers', { node }); },
                async tools(server, opts) {
                    const { query, cursor, compact } = typeof opts === 'string' ? { query: opts } : expectOpts(opts, 'mcp.tools');
                    if (compact !== undefined && typeof compact !== 'boolean') throw new TypeError('compact must be a boolean');
                    return call('mcp.tools', { node, server, query, cursor, compact });
                },
                async call(server, tool, args = {}) { return mcpResult('mcp.call', { node, server, tool, args }); },
                async resources(server, opts) {
                    const { cursor } = expectOpts(opts, 'mcp.resources');
                    return call('mcp.resources', { node, server, cursor });
                },
                async resourceTemplates(server, opts) {
                    const { cursor } = expectOpts(opts, 'mcp.resourceTemplates');
                    return call('mcp.resourceTemplates', { node, server, cursor });
                },
                async readResource(server, uri) { return mcpResult('mcp.readResource', { node, server, uri }); },
                async prompts(server, opts) {
                    const { cursor } = expectOpts(opts, 'mcp.prompts');
                    return call('mcp.prompts', { node, server, cursor });
                },
                async getPrompt(server, name, args) { return mcpResult('mcp.getPrompt', { node, server, name, args }); },
            }),
            mygo: Object.freeze({
                async request(target, opts) {
                    let cfg;
                    if (typeof target === 'string') {
                        cfg = { ...expectOpts(opts, 'mygo.request'), path: target };
                    } else {
                        if (opts !== undefined) throw new TypeError('mygo.request takes (path, options?) or ({ path, ... })');
                        cfg = expectOpts(target, 'mygo.request');
                    }
                    const { path, method, headers, body, timeoutMs, stream = false } = cfg;
                    if (typeof stream !== 'boolean') throw new TypeError('stream must be a boolean');
                    const [reqHeaders, reqBody] = prepareRequest(headers, body);
                    return sendRequest('mygo.request', { node, path, method, headers: reqHeaders, timeoutMs, stream }, reqBody, stream);
                },
            }),
            ext: new Proxy(Object.freeze({
                async list() { return call('ext.list', { node }); },
                async describe(id) { return call('ext.describe', { node, id: String(id) }); },
            }), {
                get(target, prop, receiver) {
                    if (typeof prop !== 'string' || prop in target || prop === 'then') {
                        return Reflect.get(target, prop, receiver);
                    }
                    const extId = prop;
                    return new Proxy(Object.freeze({}), {
                        get(_, method) {
                            if (typeof method !== 'string' || method === 'then') return undefined;
                            return (...args) => call('ext.call', { node, id: extId, method, args });
                        },
                    });
                },
            }),
        });
    }

    Object.assign(globalThis, {
        vfs: Object.freeze({
            async read(path, opts) {
                const normalized = typeof opts === 'string'
                    ? { encoding: opts }
                    : expectOpts(opts, 'vfs.read');
                return call('vfs.read', { path: String(path), encoding: normalized.encoding });
            },
            async readText(path) {
                return call('vfs.read', { path: String(path), encoding: 'utf8' });
            },
            async write(path, data, opts) {
                const { mimeType } = expectOpts(opts, 'vfs.write');
                if (typeof data === 'string') {
                    return call('vfs.write', { path: String(path), mimeType, text: data });
                }
                if (data instanceof Uint8Array) {
                    return call('vfs.write', { path: String(path), mimeType }, data);
                }
                throw new TypeError('vfs.write data must be a string or Uint8Array');
            },
            async list(path = '/', opts) {
                const { recursive = false } = expectOpts(opts, 'vfs.list');
                return call('vfs.list', { path: String(path), recursive });
            },
            async glob(pattern) { return call('vfs.glob', { pattern: String(pattern) }); },
            async stat(path) { return call('vfs.stat', { path: String(path) }); },
            async mkdir(path) { return call('vfs.mkdir', { path: String(path) }); },
            async remove(path, opts) {
                const { recursive = false } = expectOpts(opts, 'vfs.remove');
                return call('vfs.remove', { path: String(path), recursive });
            },
            async copy(from, to) { return call('vfs.copy', { from: String(from), to: String(to) }); },
            async move(from, to) { return call('vfs.move', { from: String(from), to: String(to) }); },
            async snapshots(path = '/') { return call('vfs.snapshots', { path: String(path) }); },
            async snapshot(path, label) { return call('vfs.snapshot', { path: String(path), label }); },
            async restore(snapshotId) { return call('vfs.restore', { snapshotId: String(snapshotId) }); },
            async fork(snapshotId, destPath) {
                return call('vfs.fork', { snapshotId: String(snapshotId), destPath: String(destPath) });
            },
        }),
        blocks: Object.freeze({
            async kinds() { return call('blocks.kinds', {}); },
            async list(opts) {
                const { parentId, kind, query, includeSubBlocks } = expectOpts(opts, 'blocks.list');
                return call('blocks.list', { parentId, kind, query, includeSubBlocks });
            },
            async get(id) { return call('blocks.get', { id: String(id) }); },
            async readFile(id, opts) {
                const normalized = typeof opts === 'string'
                    ? { encoding: opts }
                    : expectOpts(opts, 'blocks.readFile');
                return call('blocks.readFile', { id: String(id), encoding: normalized.encoding });
            },
            async create(spec) {
                const obj = expectOpts(spec, 'blocks.create');
                if (obj.data instanceof Uint8Array) {
                    const { data, ...rest } = obj;
                    return call('blocks.create', rest, data);
                }
                return call('blocks.create', obj);
            },
            async update(id, patch) {
                const obj = expectOpts(patch, 'blocks.update');
                if (obj.data instanceof Uint8Array) {
                    const { data, ...rest } = obj;
                    return call('blocks.update', { ...rest, id: String(id) }, data);
                }
                return call('blocks.update', { ...obj, id: String(id) });
            },
            async move(id, opts) { return call('blocks.move', { ...expectOpts(opts, 'blocks.move'), id: String(id) }); },
            async remove(id) { return call('blocks.remove', { id: String(id) }); },
            async fork(id, opts) { return call('blocks.fork', { ...expectOpts(opts, 'blocks.fork'), id: String(id) }); },
            async appendMarkdown(id, markdown, opts) {
                const { afterId } = expectOpts(opts, 'blocks.appendMarkdown');
                return call('blocks.appendMarkdown', { id: String(id), markdown: String(markdown), afterId });
            },
            async place(id, opts) {
                return call('blocks.place', { ...expectOpts(opts, 'blocks.place'), id: String(id) });
            },
            async link(fromId, toId, opts) {
                const { canvasId: cid, label } = expectOpts(opts, 'blocks.link');
                return call('blocks.link', { fromId: String(fromId), toId: String(toId), canvasId: cid, label });
            },
            async unlink(fromId, toId, opts) {
                const { canvasId: cid } = expectOpts(opts, 'blocks.unlink');
                return call('blocks.unlink', { fromId: String(fromId), toId: String(toId), canvasId: cid });
            },
            async comments(id, opts) {
                const { status } = expectOpts(opts, 'blocks.comments');
                return call('blocks.comments', { id: String(id), status });
            },
            async addComment(id, opts) { return call('blocks.addComment', { ...expectOpts(opts, 'blocks.addComment'), id: String(id) }); },
            async resolveComment(commentId, reply) { return call('blocks.resolveComment', { commentId: String(commentId), reply }); },
            async refresh(id) { return call('blocks.refresh', { id: String(id) }); },
            async action(id, action, args) { return call('blocks.action', { id: String(id), action: String(action), args }); },
        }),
        cluster: Object.freeze({
            async nodes() { return call('cluster.nodes', {}); },
            node(target) { return createNode(target); },
        }),
        branch: Object.freeze({
            id: branchId,
            canvasId: canvasId || null,
            async emit(value) { return emit(value); },
        }),
        task: Object.freeze({
            id: taskId ?? null,
            async list() { return call('task.list', {}); },
            async status(id) { return call('task.status', { id }); },
            async kill(id) { return call('task.kill', { id }); },
            async renew(id, durationSeconds) { return call('task.renew', { id, durationSeconds }); },
            async detach(value) { return detach(value); },
        }),
        async sleep(ms) { await call('sleep', { ms }); },
    });
    Object.defineProperty(globalThis, 'console', {
        value: {
            log(...args) { writeLog('', args); },
            info(...args) { writeLog('', args); },
            debug(...args) { writeLog('', args); },
            warn(...args) { writeLog('warn: ', args); },
            error(...args) { writeLog('error: ', args); },
            assert(condition, ...args) {
                if (!condition) writeLog(args.length ? 'Assertion failed: ' : 'Assertion failed', args);
            },
            clear() { log(null); },
        },
        writable: true,
        configurable: true,
    });
})
