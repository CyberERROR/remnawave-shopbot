(function () {
    const state = {
        models: [],
        results: {},
        selected: '',
        timeoutMs: 2000,
        loaded: false
    };

    let loadingPromise = null;

    const csrfToken = () => {
        if (typeof window.getCsrfToken === 'function') return window.getCsrfToken();
        const meta = document.querySelector('meta[name="csrf-token"]');
        if (meta) return meta.getAttribute('content') || '';
        const input = document.querySelector('[name="csrf_token"]');
        return input ? input.value : '';
    };

    const formatLatency = (value) => {
        const ms = Number(value);
        if (!Number.isFinite(ms) || ms <= 0) return 'n/a';
        if (ms < 10) return ms.toFixed(1).replace('.', ',') + 'мс';
        if (ms < 1000) return Math.round(ms) + 'мс';
        return (ms / 1000).toFixed(2).replace('.', ',') + 'с';
    };

    const latencyFor = (model) => {
        const result = state.results[model];
        if (!result || !result.answered || !result.latency_ms) return 'n/a';
        return formatLatency(result.latency_ms);
    };

    const refreshAll = () => {
        document.querySelectorAll('[data-ai-model-picker]').forEach((wrap) => {
            const name = wrap.querySelector('[data-ai-model-name]');
            if (name) name.textContent = state.selected || 'модель не выбрана';
            const latency = wrap.querySelector('[data-ai-model-latency]');
            if (latency) latency.textContent = '- ' + latencyFor(state.selected);
        });
    };

    const selectModel = async (model) => {
        state.selected = model;
        refreshAll();
        try {
            await fetch('/admin/gemini/settings', {
                method: 'POST',
                headers: { 'Content-Type': 'application/json', 'X-CSRFToken': csrfToken() },
                body: JSON.stringify({ model: model })
            });
        } catch (error) {
            console.debug('Не удалось сохранить модель:', error.message);
        }
    };

    const buildMenu = (wrap) => {
        const menu = wrap.querySelector('[data-ai-menu]');
        if (!menu) return;
        menu.innerHTML = '';
        if (!state.models.length) {
            const empty = document.createElement('div');
            empty.className = 'px-3 py-2 text-[11px] font-medium text-white/40';
            empty.textContent = 'Список моделей пуст — загрузите его в настройках поддержки';
            menu.appendChild(empty);
            return;
        }
        state.models.forEach((model) => {
            const item = document.createElement('button');
            item.type = 'button';
            item.className = 'flex w-full items-center justify-between gap-2 rounded-lg px-2.5 py-1.5 text-left text-[11px] font-medium transition-colors duration-150 ' + (model === state.selected ? 'bg-primary/[0.12] text-primary' : 'text-white/70 hover:bg-white/[0.06] hover:text-white');
            const name = document.createElement('span');
            name.className = 'min-w-0 flex-1 truncate';
            name.textContent = model;
            const latency = document.createElement('span');
            latency.className = 'shrink-0 font-mono text-[10px] tabular-nums text-white/35';
            latency.textContent = latencyFor(model);
            item.appendChild(name);
            item.appendChild(latency);
            item.addEventListener('click', () => {
                menu.classList.add('hidden');
                selectModel(model);
            });
            menu.appendChild(item);
        });
    };

    const build = (wrap) => {
        if (!wrap) return;
        if (wrap.dataset.aiReady !== '1') {
            wrap.classList.add('relative');
            wrap.innerHTML = '<button type="button" data-ai-toggle class="flex h-8 max-w-[220px] items-center gap-1.5 rounded-xl border border-white/[0.08] bg-white/[0.03] px-2.5 text-[11px] font-medium text-white/70 transition-colors duration-150 hover:border-white/[0.16] hover:text-white"><i data-lucide="cpu" class="h-3.5 w-3.5 shrink-0 text-white/40" aria-hidden="true"></i><span class="min-w-0 truncate" data-ai-model-name></span><span class="shrink-0 font-mono text-[10px] tabular-nums text-white/35" data-ai-model-latency></span><i data-lucide="chevron-down" class="h-3 w-3 shrink-0 text-white/30" aria-hidden="true"></i></button><div data-ai-menu class="absolute bottom-full left-0 z-[70] mb-2 hidden max-h-[260px] w-[260px] overflow-y-auto rounded-xl border border-white/[0.08] bg-[#0b0f0e]/98 p-1 shadow-2xl backdrop-blur-xl"></div>';
            wrap.dataset.aiReady = '1';
            const toggle = wrap.querySelector('[data-ai-toggle]');
            const menu = wrap.querySelector('[data-ai-menu]');
            toggle.addEventListener('click', (event) => {
                event.stopPropagation();
                const shouldOpen = menu.classList.contains('hidden');
                if (shouldOpen) buildMenu(wrap);
                menu.classList.toggle('hidden', !shouldOpen);
            });
            document.addEventListener('click', (event) => {
                if (!wrap.contains(event.target)) menu.classList.add('hidden');
            });
            if (typeof window.refreshUiIcons === 'function') window.refreshUiIcons(wrap);
        }
        refreshAll();
    };

    const load = async (force) => {
        if (state.loaded && !force) return state;
        if (loadingPromise && !force) return loadingPromise;
        loadingPromise = fetch('/admin/gemini/models', { headers: { 'Accept': 'application/json' } })
            .then((response) => (response.ok ? response.json() : null))
            .then((data) => {
                if (data && data.ok) {
                    state.models = Array.isArray(data.models) ? data.models : [];
                    state.results = data.results || {};
                    state.selected = data.selected || '';
                    state.timeoutMs = data.test_timeout_ms || 2000;
                    state.loaded = true;
                }
                return state;
            })
            .catch(() => state)
            .finally(() => {
                loadingPromise = null;
            });
        return loadingPromise;
    };

    const boot = async (container) => {
        const wrap = container || document.querySelector('[data-ai-model-picker]');
        if (wrap) build(wrap);
        await load();
        refreshAll();
    };

    const reportLatency = (model, latencyMs) => {
        if (!model) return;
        const previous = state.results[model] || {};
        state.results[model] = Object.assign({}, previous, { model: model, latency_ms: latencyMs, answered: true });
        refreshAll();
    };

    const apply = (models, results) => {
        state.models = Array.isArray(models) ? models : [];
        state.results = results || {};
        state.loaded = true;
        refreshAll();
    };

    window.AiModels = {
        boot: boot,
        load: load,
        refreshAll: refreshAll,
        reportLatency: reportLatency,
        apply: apply,
        formatLatency: formatLatency,
        state: state
    };
})();
