# AGENTS.md — mt-pipeline

个人研发流水线控制台：FastAPI 单进程（`:18900`）+ SQLite + SSE + 原生 JS 单页，按阶段调无头 `claude`/`agy`/`codex`/`mock` 改业务仓库。
架构、状态机、模块地图见 [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md)；钉钉指令见 [docs/DINGTALK_COMMANDS.md](docs/DINGTALK_COMMANDS.md)。

## 命令

- 测试：`uv run pytest -q`（纯 Python，不走 build-queue）；改前端加 `node --check web/static/app.js`
- 启动：`./run.sh >> data/server.log 2>&1`（端口占用会直接退出）
- `uv run` 会自动把 `uv.lock` 版本号同步为 `pyproject.toml`，与功能改动分开提交

## 易踩坑

- **重启会杀掉运行中的任务线程和 AI 子进程**：重启前 `curl -s --noproxy '*' http://127.0.0.1:18900/api/tasks` 确认 `is_running` 全为 false；重启需单独授权。
- `prompts.py` 模板是 f-string，正文里的 `{` `}` 要写成 `{{` `}}`。
- `config.yaml` 是本机私有配置（含 token/webhook，gitignore），不提交、不回显；新配置项加到 `config.py` 模型并给默认值，同步 `config.example.yaml`。
- 交付只能经人工闸门，走 `mr_deliver.py` 逐文件 `git add`，绝不 `git add -A`。
- 前端动态文本一律经 `esc()` 转义。
- `runner.py` / `app.py` / `app.js` 已很大：独立逻辑放新模块再薄接入。

## 测试

- 新逻辑配 `tests/test_<模块>.py`；流水线用 `mock` 引擎，不调真实 AI CLI / 钉钉 / GitLab / 禅道。
- 时间逻辑注入 `clock`、mtime 用 `os.utime` 固定，不 `sleep`。

## 提交与文档

- 提交：`feat(runner,web): 中文摘要` / `fix(...)`，正文 `-` 列要点；发版 `feat: release mt-pipeline vX.Y.Z (...)` 同步 `pyproject.toml` 与 `CHANGELOG.md`。
- 新模块/阶段/产物 → `docs/ARCHITECTURE.md`；新钉钉指令 → `docs/DINGTALK_COMMANDS.md`；用户可感知变化 → `CHANGELOG.md`。
