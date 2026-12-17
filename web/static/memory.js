// 本地记忆库页签（同源反代内嵌 `mem web`，0 AI 额度）。依赖 app.js 的 api / esc。

const memoryState = {
  loaded: false,
  status: null,
};

function renderMemoryAgentBadges(agents) {
  if (!agents) return '';
  const claude = agents.claude || {};
  const agy = agents.agy || {};
  const codex = agents.codex || {};
  const tag = (ok, text) =>
    `<span class="cron-badge ${ok ? 'on' : 'off'}" style="margin-right:6px;">${esc(text)}</span>`;
  return [
    tag(claude.native_auto_memory_off, `Claude 原生记忆: ${claude.native_auto_memory_off ? '已关闭' : '未关闭'}`),
    tag(claude.local_hook, `Claude 本地记忆Hook: ${claude.local_hook ? '已启用' : '未检测到'}`),
    tag(agy.local_hook, `AGY: 无原生隐式记忆 · 本地Hook${agy.local_hook ? '已启用' : '未检测到'}`),
    tag(codex.local_hook, `Codex 本地Hook: ${codex.local_hook ? '已启用' : '未检测到'}`),
  ].join('');
}

async function loadMemoryPage(forceReload = false) {
  const el = document.getElementById('memoryPage');
  if (!el) return;
  if (memoryState.loaded && !forceReload) return;
  el.innerHTML = '<div class="flowmap-shell"><div class="hint">正在连接本地记忆库看板 (mem web)…</div></div>';
  try {
    memoryState.status = await api('/api/memory/status');
  } catch (e) {
    memoryState.loaded = false;
    el.innerHTML = `
      <div class="flowmap-shell">
        <div class="cron-error">启动本地记忆库看板失败：${esc(e.message)}</div>
        <div style="margin-top:10px;"><button class="mini-btn" onclick="loadMemoryPage(true)">重试</button></div>
      </div>`;
    return;
  }
  memoryState.loaded = true;
  const badges = renderMemoryAgentBadges(memoryState.status?.agents);
  const ts = Date.now();
  el.innerHTML = `
    <div class="flowmap-shell" style="padding:10px 14px;">
      <div class="flowmap-toolbar" style="margin-bottom:8px;padding-bottom:8px;">
        <div class="row" style="gap:6px;flex-wrap:wrap;">
          <b>🧠 本地记忆库</b>
          <span class="hint" style="margin-right:6px;">~/agent-memory · 0 AI 额度</span>
          ${badges}
        </div>
        <div class="row" style="gap:8px;">
          <button class="mini-btn" onclick="loadMemoryPage(true)">刷新看板</button>
          <a class="mini-btn" href="/api/memory/panel" target="_blank" rel="noopener" style="text-decoration:none;">↗ 独立窗口打开</a>
        </div>
      </div>
      <iframe
        id="memoryWebFrame"
        src="/api/memory/panel?t=${ts}"
        title="本地记忆库看板"
        style="width:100%;height:calc(100vh - 185px);min-height:560px;border:1px solid var(--border);border-radius:8px;background:#f6f7f9;"
      ></iframe>
    </div>`;
}
