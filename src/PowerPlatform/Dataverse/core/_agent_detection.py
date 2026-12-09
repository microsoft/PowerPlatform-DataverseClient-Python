# Copyright (c) Microsoft Corporation.
# Licensed under the MIT license.

"""Detect the AI coding agent that started this process, for User-Agent attribution.

Coding agents mark the processes they launch with environment variables
(``CLAUDECODE``, ``CODEX_THREAD_ID``, ``GEMINI_CLI``, ``OPENCODE``, ...), and the
cross-vendor ``AI_AGENT`` convention names the agent directly. The marker list and
precedence follow the GitHub CLI (``internal/agents/detect.go``) and
``@vercel/detect-agent``.

Detection is used only to replace an explicit ``agent=unknown`` in a caller-supplied
:class:`~PowerPlatform.Dataverse.core.config.OperationContext`. A client created
without an operation context never reads these variables, so non-agent use of the
SDK is unaffected.
"""

from __future__ import annotations

import os
import re
from collections.abc import Mapping

__all__ = []

_MAX_RAW_LENGTH = 128
_MAX_AGENT_LENGTH = 40

# Reject any ASCII C0/DEL or C1 control character (CR, LF, NUL, TAB, ESC, ...).
_CONTROL_CHAR_RE = re.compile(r"[\x00-\x1f\x7f-\x9f]")

# Safe single-token AI_AGENT value (alphanumeric start/end, 1..40 chars).
_AI_AGENT_RE = re.compile(r"^[a-z0-9](?:[a-z0-9_.-]{0,38}[a-z0-9])?$")

# Safe multi-word display name (ASCII space separated safe tokens only).
_DISPLAY_NAME_RE = re.compile(r"^[a-z0-9_.-]+(?: +[a-z0-9_.-]+)+$")

# Multi-word agent display names observed in the wild (e.g. "Copilot CLI").
# Matched only against this explicit allowlist so arbitrary space-separated text
# or injection payloads are never accepted.
_DISPLAY_NAME_ALIASES: dict[str, str] = {
    "copilot cli": "copilot",
    "copilot app": "copilot",
    "copilot sdk": "copilot",
    "copilot agent": "copilot",
    "github copilot": "copilot",
    "github copilot cli": "copilot",
    "github copilot app": "copilot",
    "github copilot sdk": "copilot",
    "github copilot agent": "copilot",
    "github copilot coding agent": "copilot",
    "github copilot vscode": "copilot",
    "github copilot chat": "copilot",
    "claude code": "claude-code",
    "claude code cli": "claude-code",
    "claude desktop": "claude-code",
    "codex cli": "codex",
    "openai codex": "codex",
    "cursor cli": "cursor",
    "cursor agent": "cursor",
    "cursor ide": "cursor",
    "gemini cli": "gemini-cli",
    "gemini code assist": "gemini-cli",
    "google gemini": "gemini-cli",
    "antigravity cli": "antigravity-cli",
    "antigravity agent": "antigravity-cli",
    "jetbrains ai": "jetbrains",
    "jetbrains ai assistant": "jetbrains",
    "jetbrains junie": "jetbrains",
    "open code": "opencode",
    "opencode cli": "opencode",
    "opencode agent": "opencode",
}

# Canonical normalization patterns for single-token AI_AGENT values.
# Patterns anchor on token boundaries so versioned/suffixed host IDs (such as
# "github_copilot_app_agent" or "claude-code_2-1-334_agent") normalize cleanly
# without over-broad false positives (e.g. "claudette", "copilotkit",
# "copilot-studio", "cursor-db", or "my-copilot").
_AGENT_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(
            r"^(?:github[-_]?copilot(?:$|[-_.].*|(?:cli|sdk|app|agent|vscode|vs|cloud|chat|ide)(?:$|[-_.].*))"
            r"|copilot(?:$|[-_.]?(?:cli|sdk|app|agent|vscode|vs|cloud|chat|ide)(?:$|[-_.].*)"
            r"|[-_.][0-9].*|[-_.].*[-_.]agent))$"
        ),
        "copilot",
    ),
    (re.compile(r"^claude(?:code)?(?:$|[-_.].*)$"), "claude-code"),
    (re.compile(r"^(?:openai[-_]?)?codex(?:$|[-_.].*|(?:cli|code|app|agent)(?:$|[-_.].*))$"), "codex"),
    (
        re.compile(r"^cursor(?:$|[-_.]?(?:cli|agent|ide|app)(?:$|[-_.].*)|[-_.][0-9].*|[-_.].*[-_.]agent)$"),
        "cursor",
    ),
    (re.compile(r"^(?:google[-_]?)?gemini(?:$|[-_.].*|(?:cli|code|agent|app)(?:$|[-_.].*))$"), "gemini-cli"),
    (re.compile(r"^antigravity(?:$|[-_.].*|(?:cli|agent|ide|app)(?:$|[-_.].*))$"), "antigravity-cli"),
    (re.compile(r"^jetbrains(?:$|[-_.].*|(?:ai|cli|agent|ide|junie)(?:$|[-_.].*))$"), "jetbrains"),
    (re.compile(r"^open[-_]?code(?:$|[-_.].*|(?:cli|agent|app)(?:$|[-_.].*))$"), "opencode"),
)

# Environment marker variables -> canonical agent slug, checked in precedence order.
# CURSOR_TRACE_ID is deliberately omitted: it is present in every Cursor
# terminal, including commands a person runs by hand.
# OPENCODE_CLIENT is deliberately omitted: it names the client launching
# OpenCode (e.g. "vscode"), not an active OpenCode agent.
_ENV_AGENT_MARKERS: tuple[tuple[tuple[str, ...], str], ...] = (
    (("CODEX_THREAD_ID", "CODEX_SANDBOX", "CODEX_CI"), "codex"),
    (("GEMINI_CLI",), "gemini-cli"),
    (("COPILOT_CLI", "COPILOT_AGENT_SESSION_ID"), "copilot"),
    (("ANTIGRAVITY_AGENT",), "antigravity-cli"),
    (("CLAUDECODE", "CLAUDE_CODE", "CLAUDE_CODE_ENTRYPOINT"), "claude-code"),
    (("OPENCODE",), "opencode"),
    (("CURSOR_AGENT",), "cursor"),
)

_UNKNOWN_AGENT_RE = re.compile(r"(^|;)agent=(?i:unknown)(?=/|;|$)", re.ASCII)


def _strip_bom_and_quotes(raw: str) -> str | None:
    """Strip leading UTF-8 BOM, outer ASCII spaces, and one matched quote pair.

    Returns ``None`` if ``raw`` is empty, oversized, contains ASCII/C1 control
    characters (including CR, LF, NUL, and TAB), or contains non-ASCII characters
    after stripping leading BOM (checked before ``.lower()`` so characters such
    as Kelvin sign ``\\u212a`` cannot fold into ASCII).
    """
    if not raw or len(raw) > _MAX_RAW_LENGTH or _CONTROL_CHAR_RE.search(raw):
        return None
    cleaned = raw.lstrip(" \ufeff").rstrip(" ")
    if len(cleaned) >= 2 and cleaned[0] == cleaned[-1] and cleaned[0] in ('"', "'"):
        cleaned = cleaned[1:-1].lstrip(" \ufeff").rstrip(" ")
    if not cleaned or not cleaned.isascii():
        return None
    return cleaned.lower()


def _normalize_agent(raw: str) -> str | None:
    """Normalize an ``AI_AGENT`` value to a canonical slug, or ``None`` if unusable.

    Handles case, leading UTF-8 BOM, outer ASCII whitespace and matched quotes,
    allowlisted multi-word display names (e.g. ``"Copilot CLI"``), and versioned
    or suffixed host IDs (e.g. ``"github_copilot_app_agent"``,
    ``"claude-code_2-1-334_agent"``). Unrecognized safe single-token identifiers
    pass through lowercased; ``"unknown"`` and unsafe/injection-like inputs return
    ``None`` so callers fall back to environment marker detection.
    """
    cleaned = _strip_bom_and_quotes(raw)
    if cleaned is None or cleaned == "unknown" or len(cleaned) > _MAX_AGENT_LENGTH:
        return None

    if " " in cleaned:
        if not _DISPLAY_NAME_RE.match(cleaned):
            return None
        return _DISPLAY_NAME_ALIASES.get(re.sub(r" +", " ", cleaned))

    if not _AI_AGENT_RE.match(cleaned):
        return None

    for pattern, canonical in _AGENT_PATTERNS:
        if pattern.match(cleaned):
            return canonical
    return cleaned


def _detect_agent(environ: Mapping[str, str] | None = None) -> str | None:
    """Return the agent that started this process, or ``None`` when no marker is present."""
    env = os.environ if environ is None else environ

    ai_agent = _normalize_agent(env.get("AI_AGENT") or "")
    if ai_agent is not None:
        return ai_agent

    # Amp also sets CLAUDECODE, so it is checked before marker variables.
    if (env.get("AGENT") or "").strip().lower() == "amp":
        return "amp"
    for markers, agent in _ENV_AGENT_MARKERS:
        if any((env.get(var) or "").strip() for var in markers):
            return agent
    if (env.get("CURSOR_EXTENSION_HOST_ROLE") or "").strip() == "agent-exec":
        return "cursor"
    return None


def _fill_unknown_agent(context: str, environ: Mapping[str, str] | None = None) -> str:
    """Replace ``agent=unknown`` in an operation context with the detected agent.

    Any ``/<surface>`` suffix is kept (``agent=unknown/jetbrains`` becomes
    ``agent=codex/jetbrains``). A context that names an agent, or has no ``agent``
    key, is returned unchanged.
    """
    if not _UNKNOWN_AGENT_RE.search(context):
        return context
    agent = _detect_agent(environ)
    if agent is None:
        return context
    return _UNKNOWN_AGENT_RE.sub(lambda m: f"{m.group(1)}agent={agent}", context, count=1)
