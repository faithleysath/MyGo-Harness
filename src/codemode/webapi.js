((parseUrlNative, updateUrlNative, parseParamsNative, formatParamsNative, atobNative, btoaNative, canParseNative) => {
    const objectProto = Object.prototype;
    const hasOwn = Object.hasOwn;
    const fields = ['href', 'origin', 'protocol', 'username', 'password', 'host', 'hostname', 'port', 'pathname', 'search', 'hash'];
    const resets = new WeakMap();
    const callbacks = new WeakMap();

    function makeError(msg) {
        return new TypeError(msg);
    }

    function normalizeQuery(input) {
        return input.startsWith('?') ? input.slice(1) : input;
    }

    function parseInit(init) {
        if (init === undefined || init === '') return [];
        if (typeof init === 'string') return parseParamsNative(normalizeQuery(init));
        if (Array.isArray(init) || (init !== null && typeof init === 'object' && typeof init[Symbol.iterator] === 'function')) {
            const pairs = [];
            for (const entry of init) {
                if (entry === null || typeof entry !== 'object' || typeof entry[Symbol.iterator] !== 'function') {
                    throw makeError('URLSearchParams sequence element must be iterable');
                }
                const pair = Array.from(entry);
                if (pair.length !== 2) {
                    throw makeError('URLSearchParams pair must have length 2');
                }
                pairs.push([String(pair[0]), String(pair[1])]);
            }
            return pairs;
        }
        if (init !== null && typeof init === 'object') {
            return Object.keys(init).map(k => [String(k), String(init[k])]);
        }
        return parseParamsNative(normalizeQuery(String(init)));
    }

    class URLSearchParams {
        #list;

        constructor(init = '') {
            if (arguments.length >= 2 && typeof arguments[1] === 'function') {
                callbacks.set(this, arguments[1]);
                resets.set(this, (search) => {
                    this.#list = parseParamsNative(normalizeQuery(search));
                });
                this.#list = parseParamsNative(normalizeQuery(String(init)));
            } else {
                this.#list = parseInit(init);
            }
        }

        #sync() {
            const cb = callbacks.get(this);
            if (cb) cb(this.toString());
        }

        get size() {
            return this.#list.length;
        }

        append(name, value) {
            if (arguments.length < 2) throw makeError('URLSearchParams.append requires 2 arguments');
            this.#list.push([String(name), String(value)]);
            this.#sync();
        }

        delete(name, value) {
            if (arguments.length < 1) throw makeError('URLSearchParams.delete requires at least 1 argument');
            const key = String(name);
            const hasVal = value !== undefined;
            const val = hasVal ? String(value) : '';
            this.#list = this.#list.filter(([k, v]) => !(k === key && (!hasVal || v === val)));
            this.#sync();
        }

        get(name) {
            if (arguments.length < 1) throw makeError('URLSearchParams.get requires 1 argument');
            const key = String(name);
            for (const [k, v] of this.#list) {
                if (k === key) return v;
            }
            return null;
        }

        getAll(name) {
            if (arguments.length < 1) throw makeError('URLSearchParams.getAll requires 1 argument');
            const key = String(name);
            const out = [];
            for (const [k, v] of this.#list) {
                if (k === key) out.push(v);
            }
            return out;
        }

        has(name, value) {
            if (arguments.length < 1) throw makeError('URLSearchParams.has requires at least 1 argument');
            const key = String(name);
            const hasVal = value !== undefined;
            const val = hasVal ? String(value) : '';
            return this.#list.some(([k, v]) => k === key && (!hasVal || v === val));
        }

        set(name, value) {
            if (arguments.length < 2) throw makeError('URLSearchParams.set requires 2 arguments');
            const key = String(name);
            const val = String(value);
            const next = [];
            let replaced = false;
            for (const [k, v] of this.#list) {
                if (k === key) {
                    if (!replaced) {
                        next.push([key, val]);
                        replaced = true;
                    }
                } else {
                    next.push([k, v]);
                }
            }
            if (!replaced) next.push([key, val]);
            this.#list = next;
            this.#sync();
        }

        sort() {
            this.#list.sort((a, b) => (a[0] < b[0] ? -1 : a[0] > b[0] ? 1 : 0));
            this.#sync();
        }

        *keys() {
            for (const [k] of this.#list) yield k;
        }

        *values() {
            for (const [, v] of this.#list) yield v;
        }

        *entries() {
            for (const [k, v] of this.#list) yield [k, v];
        }

        [Symbol.iterator]() {
            return this.entries();
        }

        forEach(callback, thisArg = undefined) {
            if (typeof callback !== 'function') throw makeError('callback must be a function');
            for (let i = 0; i < this.#list.length; i++) {
                const [k, v] = this.#list[i];
                callback.call(thisArg, v, k, this);
            }
        }

        toString() {
            return formatParamsNative(this.#list);
        }

        get [Symbol.toStringTag]() {
            return 'URLSearchParams';
        }
    }

    class URL {
        #state;
        #params;

        constructor(url, base = undefined) {
            if (arguments.length < 1) throw makeError('URL constructor requires at least 1 argument');
            this.#state = parseUrlNative(String(url), base === undefined ? undefined : String(base));
            this.#params = new URLSearchParams(this.#state.search, (qs) => {
                this.#state = updateUrlNative(this.#state.href, 'search', qs);
            });
        }

        static canParse(url, base = undefined) {
            if (arguments.length < 1) return false;
            try {
                const input = String(url);
                const relativeTo = base === undefined ? undefined : String(base);
                for (let i = 0; i < fields.length; i++) {
                    if (hasOwn(objectProto, fields[i])) {
                        parseUrlNative(input, relativeTo);
                        return true;
                    }
                }
                return canParseNative(input, relativeTo);
            } catch {
                return false;
            }
        }

        #setField(field, value, syncParams) {
            this.#state = updateUrlNative(this.#state.href, field, String(value));
            if (syncParams) resets.get(this.#params)(this.#state.search);
        }

        get href() { return this.#state.href; }
        set href(v) { this.#setField('href', v, true); }

        get origin() { return this.#state.origin; }

        get protocol() { return this.#state.protocol; }
        set protocol(v) { this.#setField('protocol', v, false); }

        get username() { return this.#state.username; }
        set username(v) { this.#setField('username', v, false); }

        get password() { return this.#state.password; }
        set password(v) { this.#setField('password', v, false); }

        get host() { return this.#state.host; }
        set host(v) { this.#setField('host', v, false); }

        get hostname() { return this.#state.hostname; }
        set hostname(v) { this.#setField('hostname', v, false); }

        get port() { return this.#state.port; }
        set port(v) { this.#setField('port', v, false); }

        get pathname() { return this.#state.pathname; }
        set pathname(v) { this.#setField('pathname', v, false); }

        get search() { return this.#state.search; }
        set search(v) { this.#setField('search', v, true); }

        get searchParams() { return this.#params; }

        get hash() { return this.#state.hash; }
        set hash(v) { this.#setField('hash', v, false); }

        toString() { return this.#state.href; }
        toJSON() { return this.#state.href; }
        get [Symbol.toStringTag]() { return 'URL'; }
    }

    function atob(data) {
        if (arguments.length < 1) throw makeError('atob requires 1 argument');
        return atobNative(String(data));
    }

    function btoa(data) {
        if (arguments.length < 1) throw makeError('btoa requires 1 argument');
        return btoaNative(String(data));
    }

    for (const [key, value] of [
        ['URL', URL],
        ['URLSearchParams', URLSearchParams],
        ['atob', atob],
        ['btoa', btoa],
    ]) {
        Object.defineProperty(globalThis, key, {
            value,
            writable: true,
            configurable: true,
        });
    }
})