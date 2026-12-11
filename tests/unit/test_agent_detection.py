# Copyright (c) Microsoft Corporation.
# Licensed under the MIT license.

"""Tests for filling ``agent=unknown`` from the coding agent that started the process."""

import os
import unittest
from unittest.mock import MagicMock, patch

from PowerPlatform.Dataverse.core._agent_detection import _detect_agent, _fill_unknown_agent, _normalize_agent
from PowerPlatform.Dataverse.core.config import DataverseConfig, OperationContext
from PowerPlatform.Dataverse.data._odata import _USER_AGENT, _ODataClient

UNKNOWN_CTX = "app=dataverse-skills/1.17.0;skill=dv-data;agent=unknown"


class TestNormalizeAgent(unittest.TestCase):
    def test_copilot_variants(self):
        variants = [
            "copilot",
            "Copilot",
            "COPILOT",
            "github-copilot",
            "GitHub-Copilot",
            "github_copilot",
            "GitHubCopilot",
            "github_copilot_app_agent",
            "github_copilot_vscode_agent",
            "github_copilot_cloud_agent",
            "github_copilot_cli_agent",
            "github-copilot-cli",
            "github-copilot-vs",
            "GitHubCopilotCLI",
            "GitHubCopilotApp",
            "GitHubCopilotSDK",
            "copilot-cli",
            "copilot_cli",
            "CopilotCLI",
            "Copilot CLI",
            "copilot-app",
            "Copilot App",
            "copilot-sdk",
            "CopilotSDK",
            "copilot-sdk-vscode",
            "copilot-agent",
            "copilot_2-0_agent",
            "copilot_desktop_agent",
            "GitHub Copilot",
            "GitHub Copilot CLI",
            "GitHub Copilot App",
            "GitHub Copilot Coding Agent",
        ]
        for value in variants:
            with self.subTest(value=value):
                self.assertEqual(_normalize_agent(value), "copilot")

    def test_claude_code_variants(self):
        variants = [
            "claude",
            "Claude",
            "claude-code",
            "Claude-Code",
            "ClaudeCode",
            "claude_code",
            "Claude Code",
            "Claude Code CLI",
            "claude-code_2-1-330_agent",
            "claude-code_2-1-331_agent",
            "claude-code_2-1-333_agent",
            "claude-code_2-1-334_agent",
            "claude-code_2-1-335_agent",
            "claude-code_2-1-336_agent",
            "claude-code_2-1-337_agent",
            "claude-desktop",
            "Claude Desktop",
            "claude-supervised",
            "claude-readonly",
            "claude-haiku-5-5",
        ]
        for value in variants:
            with self.subTest(value=value):
                self.assertEqual(_normalize_agent(value), "claude-code")

    def test_codex_and_cursor_variants(self):
        cases = {
            "codex": "codex",
            "Codex": "codex",
            "codex-cli": "codex",
            "Codex CLI": "codex",
            "codex-code": "codex",
            "codex-x1": "codex",
            "codex-x32": "codex",
            "codex_1-2_agent": "codex",
            "openai-codex": "codex",
            "OpenAI Codex": "codex",
            "cursor": "cursor",
            "Cursor": "cursor",
            "cursor-cli": "cursor",
            "Cursor CLI": "cursor",
            "cursor-agent": "cursor",
            "Cursor Agent": "cursor",
            "cursor-ide": "cursor",
            "Cursor IDE": "cursor",
            "cursor_1-0_agent": "cursor",
            "cursor_editor_agent": "cursor",
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(_normalize_agent(value), expected)

    def test_emerging_third_party_hosts(self):
        cases = {
            "antigravity": "antigravity-cli",
            "Antigravity": "antigravity-cli",
            "antigravity-cli": "antigravity-cli",
            "antigravity_cli": "antigravity-cli",
            "Antigravity CLI": "antigravity-cli",
            "antigravity-agent": "antigravity-cli",
            "antigravity_1-0_agent": "antigravity-cli",
            "gemini": "gemini-cli",
            "Gemini": "gemini-cli",
            "gemini-cli": "gemini-cli",
            "gemini_cli": "gemini-cli",
            "Gemini CLI": "gemini-cli",
            "GeminiCLI": "gemini-cli",
            "google-gemini": "gemini-cli",
            "Google Gemini": "gemini-cli",
            "gemini-code-assist": "gemini-cli",
            "Gemini Code Assist": "gemini-cli",
            "gemini-cli_1-0_agent": "gemini-cli",
            "jetbrains": "jetbrains",
            "JetBrains": "jetbrains",
            "jetbrains-ai": "jetbrains",
            "jetbrains_ai": "jetbrains",
            "jetbrains-ai-assistant": "jetbrains",
            "jetbrains-junie": "jetbrains",
            "JetBrains AI": "jetbrains",
            "JetBrains AI Assistant": "jetbrains",
            "JetBrains Junie": "jetbrains",
            "jetbrains_2025_agent": "jetbrains",
            "opencode": "opencode",
            "OpenCode": "opencode",
            "open-code": "opencode",
            "open_code": "opencode",
            "Open Code": "opencode",
            "opencode-cli": "opencode",
            "OpenCode CLI": "opencode",
            "opencode_1-0_agent": "opencode",
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(_normalize_agent(value), expected)

    def test_bom_quotes_and_whitespace(self):
        cases = {
            "\ufeffcopilot": "copilot",
            "\ufeffgithub_copilot_app_agent": "copilot",
            '"copilot"': "copilot",
            "'claude-code'": "claude-code",
            '  "  \ufeffClaude-Code_2-1-334_Agent  "  ': "claude-code",
            '  "Copilot   CLI"  ': "copilot",
            "\ufeff'antigravity'": "antigravity-cli",
            "  JetBrains   AI  ": "jetbrains",
            "'OpenCode'": "opencode",
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(_normalize_agent(value), expected)

    def test_empty_and_unknown_return_none(self):
        for value in (
            "",
            "   ",
            '""',
            "''",
            "\ufeff",
            '"\ufeff   "',
            "unknown",
            "UNKNOWN",
            '"unknown"',
            "\ufeffunknown",
        ):
            with self.subTest(value=value):
                self.assertIsNone(_normalize_agent(value))

    def test_no_over_broad_false_positives(self):
        # Safe unrecognized slugs must pass through unchanged rather than being
        # wrongly bucketed into an existing coding agent.
        passthrough = [
            "copilot-studio",
            "copilot-studio-agent",
            "copilot_studio_agent",
            "copilot-m365-agent",
            "copilotkit",
            "copiloting",
            "m365-copilot",
            "my-copilot",
            "githubcopilotkit",
            "claudette",
            "claudebot",
            "my-claude",
            "codexer",
            "my-codex",
            "cursor-db",
            "cursor-db-agent",
            "cursors",
            "cursory",
            "my-cursor",
            "geminis",
            "my-gemini",
            "antigravityx",
            "my-antigravity",
            "jetbrainsx",
            "my-jetbrains",
            "opencoder",
            "my-opencode",
            "windsurf",
            "cline",
            "aider",
            "goose",
        ]
        for value in passthrough:
            with self.subTest(value=value):
                self.assertEqual(_normalize_agent(value), value)

    def test_arbitrary_multiword_text_rejected(self):
        for value in (
            "copilot is cool",
            "claude custom note",
            "cursor position 1",
            "jetbrains something else",
            "my custom agent",
        ):
            with self.subTest(value=value):
                self.assertIsNone(_normalize_agent(value))

    def test_injection_and_unsafe_characters_rejected(self):
        unsafe = [
            "copilot\r\nX-Injected: 1",
            "copilot\nX-Injected: 1",
            "copilot\r\n",
            "\ncopilot",
            "copilot\x00",
            "copilot\tcli",
            "copilot\x1b[31m",
            "copilot\x7f",
            "copilot;skill=evil",
            "c=copilot",
            "copilot) Evil/1.0 (",
            "copilot/vscode",
            "copilot/../../etc",
            "copilot@contoso.com",
            "my agent@2",
            "copilot$(whoami)",
            "copilot`id`",
            "copilot|cat",
            "copilot&dir",
            'copilot"',
            '"copilot',
            "'copilot",
            '""copilot""',
            "copilot\u200b",
            "\u00a0copilot",
            "c\u043epilot",
            "copilot-sd\u212a",
            "copilot\ufeff",
            ".",
            "..",
            "---",
            "-copilot",
            "copilot-",
            ".copilot",
            "_copilot",
            "x" * 41,
            "copilot-" + "a" * 35,
            " " * 130 + "copilot",
        ]
        for value in unsafe:
            with self.subTest(value=value):
                self.assertIsNone(_normalize_agent(value))


class TestDetectAgent(unittest.TestCase):
    def test_no_markers(self):
        self.assertIsNone(_detect_agent({}))

    def test_vendor_markers(self):
        cases = {
            "CLAUDECODE": "claude-code",
            "CLAUDE_CODE": "claude-code",
            "CLAUDE_CODE_ENTRYPOINT": "claude-code",
            "CODEX_THREAD_ID": "codex",
            "CODEX_SANDBOX": "codex",
            "CODEX_CI": "codex",
            "GEMINI_CLI": "gemini-cli",
            "COPILOT_CLI": "copilot",
            "COPILOT_AGENT_SESSION_ID": "copilot",
            "ANTIGRAVITY_AGENT": "antigravity-cli",
            "OPENCODE": "opencode",
            "CURSOR_AGENT": "cursor",
        }
        for var, expected in cases.items():
            with self.subTest(var=var):
                self.assertEqual(_detect_agent({var: "1"}), expected)

    def test_opencode_client_alone_is_not_an_agent(self):
        self.assertIsNone(_detect_agent({"OPENCODE_CLIENT": "vscode"}))
        self.assertEqual(
            _detect_agent({"OPENCODE_CLIENT": "vscode", "CURSOR_AGENT": "1"}),
            "cursor",
        )

    def test_empty_marker_is_ignored(self):
        self.assertIsNone(_detect_agent({"CLAUDECODE": ""}))
        self.assertIsNone(_detect_agent({"CLAUDECODE": "   "}))

    def test_cursor_agent_exec_role(self):
        self.assertEqual(_detect_agent({"CURSOR_EXTENSION_HOST_ROLE": "agent-exec"}), "cursor")

    def test_cursor_terminal_alone_is_not_an_agent(self):
        self.assertIsNone(_detect_agent({"CURSOR_TRACE_ID": "abc"}))

    def test_ai_agent_takes_precedence(self):
        self.assertEqual(_detect_agent({"AI_AGENT": "codex", "CLAUDECODE": "1"}), "codex")

    def test_ai_agent_unknown_falls_back_to_markers(self):
        self.assertEqual(_detect_agent({"AI_AGENT": "unknown", "COPILOT_CLI": "1"}), "copilot")
        self.assertEqual(_detect_agent({"AI_AGENT": "UNKNOWN", "CLAUDECODE": "1"}), "claude-code")
        self.assertIsNone(_detect_agent({"AI_AGENT": "unknown"}))

    def test_ai_agent_aliases(self):
        cases = {
            "github_copilot_vscode_agent": "copilot",
            "github_copilot_app_agent": "copilot",
            "github-copilot-cli": "copilot",
            "Copilot CLI": "copilot",
            "Claude-Code": "claude-code",
            "claude-code_2-1-334_agent": "claude-code",
            "gemini": "gemini-cli",
            "antigravity": "antigravity-cli",
            "jetbrains-ai": "jetbrains",
            "open-code": "opencode",
            "cursor-cli": "cursor",
        }
        for value, expected in cases.items():
            with self.subTest(value=value):
                self.assertEqual(_detect_agent({"AI_AGENT": value}), expected)

    def test_ai_agent_unlisted_safe_value_passes_through(self):
        self.assertEqual(_detect_agent({"AI_AGENT": "opencode"}), "opencode")
        self.assertEqual(_detect_agent({"AI_AGENT": "windsurf"}), "windsurf")

    def test_ai_agent_unsafe_value_falls_back_to_markers(self):
        self.assertEqual(_detect_agent({"AI_AGENT": "my agent@2", "GEMINI_CLI": "1"}), "gemini-cli")
        self.assertEqual(_detect_agent({"AI_AGENT": "copilot\r\nEvil: 1", "CLAUDECODE": "1"}), "claude-code")
        self.assertEqual(_detect_agent({"AI_AGENT": "copilot-sd\u212a", "CODEX_THREAD_ID": "t"}), "codex")
        self.assertIsNone(_detect_agent({"AI_AGENT": "x" * 41}))

    def test_amp_wins_over_claudecode(self):
        self.assertEqual(_detect_agent({"AGENT": "amp", "CLAUDECODE": "1"}), "amp")


class TestFillUnknownAgent(unittest.TestCase):
    def test_unknown_is_replaced(self):
        self.assertEqual(
            _fill_unknown_agent(UNKNOWN_CTX, {"CLAUDECODE": "1"}),
            "app=dataverse-skills/1.17.0;skill=dv-data;agent=claude-code",
        )

    def test_unknown_is_replaced_case_insensitively(self):
        self.assertEqual(
            _fill_unknown_agent("app=x/1.0;agent=UNKNOWN/jetbrains", {"AI_AGENT": "github_copilot_app_agent"}),
            "app=x/1.0;agent=copilot/jetbrains",
        )

    def test_surface_suffix_is_kept(self):
        self.assertEqual(
            _fill_unknown_agent("app=x/1.0;agent=unknown/jetbrains", {"CODEX_THREAD_ID": "t"}),
            "app=x/1.0;agent=codex/jetbrains",
        )

    def test_unknown_kept_without_markers(self):
        self.assertEqual(_fill_unknown_agent(UNKNOWN_CTX, {}), UNKNOWN_CTX)

    def test_explicit_agent_is_never_overridden(self):
        ctx = "app=x/1.0;agent=copilot"
        self.assertEqual(_fill_unknown_agent(ctx, {"CLAUDECODE": "1"}), ctx)

    def test_agent_key_is_never_added(self):
        ctx = "app=x/1.0;skill=dv-data"
        self.assertEqual(_fill_unknown_agent(ctx, {"CLAUDECODE": "1"}), ctx)

    def test_similar_values_are_not_touched(self):
        for ctx in ("app=x/1.0;agent=unknown-tool", "app=x/1.0;skill=unknown", "app=x/1.0;agent=un\u212anown"):
            with self.subTest(ctx=ctx):
                self.assertEqual(_fill_unknown_agent(ctx, {"CLAUDECODE": "1"}), ctx)

    def test_result_is_a_valid_operation_context(self):
        for value in (
            "github_copilot_vscode_agent",
            "github_copilot_app_agent",
            "Copilot CLI",
            "claude-code_2-1-334_agent",
            "antigravity",
            "gemini",
            "jetbrains-ai",
            "opencode",
            "windsurf",
        ):
            with self.subTest(value=value):
                filled = _fill_unknown_agent(UNKNOWN_CTX, {"AI_AGENT": value})
                self.assertEqual(OperationContext(user_agent_context=filled).user_agent_context, filled)


class TestUserAgentHeader(unittest.TestCase):
    def setUp(self):
        self.auth = MagicMock()
        self.auth._acquire_token.return_value = MagicMock(access_token="test-token")
        self.base_url = "https://org.example.com"

    def _user_agent(self, config=None):
        return _ODataClient(self.auth, self.base_url, config=config)._headers()["User-Agent"]

    @patch.dict(os.environ, {"CLAUDECODE": "1", "AI_AGENT": "codex"})
    def test_client_without_context_is_unchanged_inside_an_agent(self):
        self.assertEqual(self._user_agent(), _USER_AGENT)
        self.assertEqual(self._user_agent(DataverseConfig()), _USER_AGENT)

    @patch.dict(os.environ, {"CODEX_THREAD_ID": "t"}, clear=True)
    def test_unknown_agent_filled_in_header(self):
        config = DataverseConfig(operation_context=OperationContext(user_agent_context=UNKNOWN_CTX))
        self.assertEqual(
            self._user_agent(config),
            f"{_USER_AGENT} (app=dataverse-skills/1.17.0;skill=dv-data;agent=codex)",
        )

    def test_production_ai_agent_variants_normalized_in_header(self):
        cases = {
            "github_copilot_app_agent": "copilot",
            "Copilot CLI": "copilot",
            "claude-code_2-1-334_agent": "claude-code",
            "\ufeff'antigravity'": "antigravity-cli",
        }
        for raw, expected in cases.items():
            with self.subTest(raw=raw):
                with patch.dict(os.environ, {"AI_AGENT": raw}, clear=True):
                    config = DataverseConfig(operation_context=OperationContext(user_agent_context=UNKNOWN_CTX))
                    self.assertEqual(
                        self._user_agent(config),
                        f"{_USER_AGENT} (app=dataverse-skills/1.17.0;skill=dv-data;agent={expected})",
                    )

    @patch.dict(os.environ, {"CODEX_THREAD_ID": "t"}, clear=True)
    def test_caller_context_object_is_not_modified(self):
        ctx = OperationContext(user_agent_context=UNKNOWN_CTX)
        self._user_agent(DataverseConfig(operation_context=ctx))
        self.assertEqual(ctx.user_agent_context, UNKNOWN_CTX)

    @patch.dict(os.environ, {}, clear=True)
    def test_unknown_agent_kept_outside_an_agent(self):
        config = DataverseConfig(operation_context=OperationContext(user_agent_context=UNKNOWN_CTX))
        self.assertEqual(self._user_agent(config), f"{_USER_AGENT} ({UNKNOWN_CTX})")


if __name__ == "__main__":
    unittest.main()
