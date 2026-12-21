"""全局默认 AI 引擎 / 模型 / 思考强度 / 预算覆盖层（存 SQLite global_settings，不动 config.yaml，即时热生效）。"""

from __future__ import annotations

import re
import threading
from typing import Any, Dict, List, Optional

from mt_pipeline.config import AppConfig, StageEngineConfig
from mt_pipeline.db import Database

ENGINE_DEFAULTS_SETTING_KEY = "engine_defaults"
GLOBAL_ENGINE_STAGES = (
    "clarify",
    "analyze",
    "implement",
    "selftest",
    "review",
    "draft_mr",
)
VALID_ENGINES = ("claude", "agy", "codex", "mock")


def _compute_stage_baseline(config: AppConfig, stage: str) -> StageEngineConfig:
    """计算某阶段在 config.yaml 下的基线配置（clarify 未显式配置时继承 analyze 只读基线）。"""
    base = config.engines.get(stage)
    if base is not None:
        return base.model_copy(deep=True)
    if stage == "clarify":
        an = config.engines.get("analyze")
        if an is not None:
            return an.model_copy(
                update={
                    "readonly": True,
                    "timeout_sec": min(int(an.timeout_sec or 600), 600),
                    "max_tool_calls": (
                        min(int(an.max_tool_calls), 25)
                        if an.max_tool_calls
                        else 0
                    ),
                }
            )
    return StageEngineConfig()


def _stage_diff_from_baseline(
    cfg: StageEngineConfig, baseline: StageEngineConfig
) -> Dict[str, Any]:
    """仅保留相对 config.yaml 基线有变化的字段，保持持久化数据精简且可一键回归基线。"""
    diff: Dict[str, Any] = {}
    if cfg.engine != baseline.engine:
        diff["engine"] = cfg.engine
    if (cfg.model or "") != (baseline.model or ""):
        diff["model"] = cfg.model or ""
    if (cfg.effort or "") != (baseline.effort or ""):
        diff["effort"] = cfg.effort or ""
    if abs(float(cfg.max_budget_usd or 0.0) - float(baseline.max_budget_usd or 0.0)) > 1e-6:
        diff["max_budget_usd"] = float(cfg.max_budget_usd or 0.0)
    if int(cfg.max_tool_calls or 0) != int(baseline.max_tool_calls or 0):
        diff["max_tool_calls"] = int(cfg.max_tool_calls or 0)
    return diff


class GlobalEngineDefaultsManager:
    """管理基于 config.yaml 基线之上的全局默认引擎/模型/预算覆盖（线程安全、重启持久化、热生效）。"""

    def __init__(
        self,
        config: AppConfig,
        db: Database,
        *,
        model_catalog: Optional[Any] = None,
    ) -> None:
        self.config = config
        self.db = db
        self.model_catalog = model_catalog
        self._lock = threading.RLock()
        self._base_max_task_cost_usd = float(config.pipeline.max_task_cost_usd or 0.0)
        self._orig_present_stages = {
            st: (st in config.engines) for st in GLOBAL_ENGINE_STAGES
        }
        self._base_stages: Dict[str, StageEngineConfig] = {
            st: _compute_stage_baseline(config, st) for st in GLOBAL_ENGINE_STAGES
        }

    def _apply_overlay_to_config(self, overlay: Dict[str, Any]) -> None:
        raw_total = overlay.get("max_task_cost_usd")
        if raw_total is not None:
            self.config.pipeline.max_task_cost_usd = max(0.0, float(raw_total))
        else:
            self.config.pipeline.max_task_cost_usd = self._base_max_task_cost_usd

        stages_ov = overlay.get("stages") or {}
        for st in GLOBAL_ENGINE_STAGES:
            base = self._base_stages[st]
            patch = stages_ov.get(st) if isinstance(stages_ov, dict) else None
            if isinstance(patch, dict) and patch:
                merged = base.model_dump()
                for k in ("engine", "model", "effort", "max_budget_usd", "max_tool_calls"):
                    if k in patch and patch[k] is not None:
                        merged[k] = patch[k]
                self.config.engines[st] = StageEngineConfig.model_validate(merged)
            elif self._orig_present_stages.get(st):
                self.config.engines[st] = base.model_copy(deep=True)
            else:
                self.config.engines.pop(st, None)

    def apply_persisted_on_startup(self) -> None:
        """启动时将 SQLite 中已保存的全局覆盖叠加到内存配置；异常坏数据安全跳过。"""
        with self._lock:
            saved = self.db.get_setting(ENGINE_DEFAULTS_SETTING_KEY)
            if not isinstance(saved, dict):
                return
            try:
                self._apply_overlay_to_config(saved)
            except Exception:
                self._apply_overlay_to_config({})

    def get_snapshot(self) -> Dict[str, Any]:
        with self._lock:
            saved = self.db.get_setting_with_meta(ENGINE_DEFAULTS_SETTING_KEY)
            overlay = saved["value"] if (saved and isinstance(saved.get("value"), dict)) else {}
            stages_out: Dict[str, Dict[str, Any]] = {}
            any_stage_ov = False
            for st in GLOBAL_ENGINE_STAGES:
                base = self._base_stages[st]
                eff = self.config.engines.get(st) or _compute_stage_baseline(self.config, st)
                is_ov = bool(_stage_diff_from_baseline(eff, base))
                if is_ov:
                    any_stage_ov = True
                stages_out[st] = {
                    "engine": eff.engine,
                    "model": eff.model or "",
                    "effort": eff.effort or "",
                    "limit_usd": float(eff.max_budget_usd or 0.0),
                    "max_tool_calls": int(eff.max_tool_calls or 0),
                    "default_engine": base.engine,
                    "default_model": base.model or "",
                    "default_effort": base.effort or "",
                    "default_usd": float(base.max_budget_usd or 0.0),
                    "default_tool_calls": int(base.max_tool_calls or 0),
                    "overridden": is_ov,
                }
            cur_total = float(self.config.pipeline.max_task_cost_usd or 0.0)
            total_ov = abs(cur_total - self._base_max_task_cost_usd) > 1e-6
            return {
                "limit_usd": cur_total,
                "default_limit_usd": self._base_max_task_cost_usd,
                "has_override": bool(overlay) or any_stage_ov or total_ov,
                "updated_at": saved["updated_at"] if saved else "",
                "stages": stages_out,
            }

    def update(
        self,
        *,
        max_task_cost_usd: Optional[float] = None,
        stages: Optional[Dict[str, Dict[str, Any]]] = None,
    ) -> Dict[str, Any]:
        """校验并持久化全局默认设置，同时热更新内存配置（免重启立即对未覆盖任务生效）。"""
        with self._lock:
            saved = self.db.get_setting(ENGINE_DEFAULTS_SETTING_KEY)
            cur_overlay = dict(saved) if isinstance(saved, dict) else {}
            next_stages_ov: Dict[str, Dict[str, Any]] = dict(
                cur_overlay.get("stages") or {}
            )

            next_total = (
                float(max_task_cost_usd)
                if max_task_cost_usd is not None
                else float(self.config.pipeline.max_task_cost_usd or 0.0)
            )
            if next_total < 0:
                raise ValueError("全局总预算上限必须为大于等于 0 的数字（0 表示不限）")

            resolved_notes: List[str] = []
            for st, patch in (stages or {}).items():
                if st not in GLOBAL_ENGINE_STAGES:
                    raise ValueError(f"不支持配置的阶段: {st}")
                if not isinstance(patch, dict):
                    continue
                base = self._base_stages[st]
                cur_eff = self.config.engines.get(st) or _compute_stage_baseline(
                    self.config, st
                )
                merged = cur_eff.model_dump()

                if patch.get("engine") is not None:
                    eng_norm = str(patch["engine"]).strip().lower()
                    if eng_norm not in VALID_ENGINES:
                        raise ValueError(
                            f"阶段 {st} 不支持的 AI 引擎: {patch['engine']}（可选: claude / agy / codex / mock）"
                        )
                    if eng_norm != cur_eff.engine:
                        if "model" not in patch or patch.get("model") is None:
                            merged["model"] = ""
                        if "effort" not in patch or patch.get("effort") is None:
                            merged["effort"] = ""
                    merged["engine"] = eng_norm

                if "model" in patch and patch.get("model") is not None:
                    merged["model"] = str(patch["model"]).strip()

                if "effort" in patch and patch.get("effort") is not None:
                    eff_norm = str(patch["effort"]).strip().lower()
                    if eff_norm and not re.fullmatch(r"[a-z]+", eff_norm):
                        raise ValueError(f"阶段 {st} 非法的思考强度: {patch['effort']}")
                    merged["effort"] = eff_norm

                if "max_budget_usd" in patch and patch.get("max_budget_usd") is not None:
                    b_val = float(patch["max_budget_usd"])
                    if b_val < 0:
                        raise ValueError(f"阶段 {st} 单轮费用上限不能为负数")
                    merged["max_budget_usd"] = b_val

                if "max_tool_calls" in patch and patch.get("max_tool_calls") is not None:
                    tc_val = int(patch["max_tool_calls"])
                    if tc_val < 0:
                        raise ValueError(f"阶段 {st} 工具调用上限不能为负数")
                    merged["max_tool_calls"] = tc_val

                # 若指定了 agy/codex 模型名，经 CLI 目录校验并自动归一为稳定 ID；未识别直接 400 阻断
                eng_final = str(merged["engine"]).strip().lower()
                mod_final = str(merged.get("model") or "").strip()
                if (
                    self.model_catalog is not None
                    and eng_final in ("agy", "codex")
                    and mod_final
                ):
                    m_res = self.model_catalog.resolve_model(eng_final, mod_final)
                    if not m_res.get("ok"):
                        raise ValueError(
                            f"阶段 {st}：{m_res.get('error') or f'模型不可用: {mod_final}'}"
                        )
                    canonical = str(m_res.get("resolved_model") or mod_final).strip()
                    if canonical != mod_final:
                        resolved_notes.append(f"{st}: {mod_final} -> {canonical}")
                        merged["model"] = canonical

                candidate = StageEngineConfig.model_validate(merged)
                diff = _stage_diff_from_baseline(candidate, base)
                if diff:
                    next_stages_ov[st] = diff
                else:
                    next_stages_ov.pop(st, None)

            new_overlay: Dict[str, Any] = {}
            if abs(next_total - self._base_max_task_cost_usd) > 1e-6:
                new_overlay["max_task_cost_usd"] = next_total
            if next_stages_ov:
                new_overlay["stages"] = next_stages_ov

            if new_overlay:
                self.db.set_setting(ENGINE_DEFAULTS_SETTING_KEY, new_overlay)
            else:
                self.db.delete_setting(ENGINE_DEFAULTS_SETTING_KEY)
            self._apply_overlay_to_config(new_overlay)

            snap = self.get_snapshot()
            snap["normalized_models"] = resolved_notes
            return snap

    def reset_to_baseline(self) -> Dict[str, Any]:
        """清除数据库全局覆盖并立即恢复为 config.yaml 基线配置。"""
        with self._lock:
            self.db.delete_setting(ENGINE_DEFAULTS_SETTING_KEY)
            self._apply_overlay_to_config({})
            return self.get_snapshot()
