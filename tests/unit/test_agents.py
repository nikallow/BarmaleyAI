import asyncio
import hashlib
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime
from typing import override
from uuid import UUID, uuid4

import pytest

from assistant.agent.context import ContextBuilder, ContextLimits
from assistant.agent.ports import ContextSession, ContextStore, ModelGateway
from assistant.domain.errors import AssistantError
from assistant.domain.identity import Authorization, Grant, Scope
from assistant.domain.json import Json, Object, encode_json
from assistant.domain.memory import Embedding, HistorySnapshot, MemoryHit, Summary
from assistant.domain.messages import ModelResponse, TextMessage, ToolCall
from assistant.domain.reminders import Reminder
from assistant.domain.tasks import Proposal
from assistant.domain.time import Deadline
from assistant.domain.tools import EffectIntent, KnownEffectStatus, OperationResult, WorkspaceRequest
from assistant.extensions.agents import WorkspaceExtensions
from assistant.tools.dispatcher import ToolDispatcher
from assistant.tools.ports import EffectJournal, EffectObserver, ProposalStore, ReminderBackend, WorkspaceBackend


class _Workspace(WorkspaceBackend):
    def __init__(self, files: dict[str, str]) -> None:
        self.files = files
        self.requests: list[WorkspaceRequest] = []
        self.truncated: set[str] = set()

    @property
    @override
    def available(self) -> bool:
        return True

    @override
    async def execute(
        self,
        scope: Scope,
        request: WorkspaceRequest,
        *,
        deadline: Deadline,
        observe: EffectObserver | None = None,
    ) -> OperationResult:
        del scope, deadline, observe
        self.requests.append(request)
        path = request.arguments["path"]
        if request.operation == "file_tree" and path == ".agents/skills":
            names = {
                candidate.split("/")[2]
                for candidate in self.files
                if candidate.startswith(".agents/skills/") and len(candidate.split("/")) >= 4
            }
            if not names:
                return OperationResult("failed", {"code": "not_found", "message": "Not found"}, cleanup="confirmed")
            entries: list[Json] = []
            for name in sorted(names):
                directory: Object = {"path": f".agents/skills/{name}", "type": "dir"}
                skill_file: Object = {"path": f".agents/skills/{name}/SKILL.md", "type": "file"}
                entries.extend((directory, skill_file))
            return OperationResult(
                "ok",
                {"root": ".agents/skills", "entries": entries, "truncated": False},
                cleanup="confirmed",
            )
        if not isinstance(path, str) or path not in self.files:
            return OperationResult("failed", {"code": "not_found", "message": "Not found"}, cleanup="confirmed")
        version = "sha256:" + hashlib.sha256(self.files[path].encode("utf-8")).hexdigest()
        return OperationResult(
            "ok",
            {
                "path": path,
                "version": version,
                "content": self.files[path],
                "total_lines": 1,
                "start_line": 1,
                "end_line": 1,
                "truncated": path in self.truncated,
            },
            cleanup="confirmed",
            truncated=path in self.truncated,
        )


class _Store(ContextStore):
    @override
    async def history(self, owner_id: str, conversation_id: UUID) -> HistorySnapshot:
        del owner_id, conversation_id
        return HistorySnapshot(0, None, ())

    @override
    async def save_summary(
        self,
        owner_id: str,
        conversation_id: UUID,
        summary: Summary,
        *,
        expected_history_seq: int,
        expected_summary_seq: int,
    ) -> bool:
        del owner_id, conversation_id, summary, expected_history_seq, expected_summary_seq
        raise AssertionError

    @override
    async def search_memories(self, scope: Scope, embedding: Embedding, *, limit: int) -> tuple[MemoryHit, ...]:
        del scope, embedding, limit
        return ()


class _Gateway(ModelGateway):
    @override
    async def complete(
        self,
        *,
        messages: Sequence[Object],
        tools: Sequence[Object],
        model: str,
        max_output: int,
        deadline: Deadline,
    ) -> ModelResponse:
        del messages, tools, model, max_output, deadline
        raise AssertionError

    @override
    async def count_tokens(
        self, *, messages: Sequence[Object], tools: Sequence[Object], model: str, deadline: Deadline
    ) -> int:
        del messages, tools, model, deadline
        return 1

    @override
    async def embed(self, *, text: str, model: str, space: str, deadline: Deadline) -> Embedding:
        del text, model, space, deadline
        raise AssertionError


class _Reminders(ReminderBackend):
    @property
    @override
    def configured(self) -> bool:
        return False

    @override
    async def list(self, owner_id: str) -> tuple[Reminder, ...]:
        del owner_id
        return ()

    @override
    async def preview(self, scope: Scope, name: str, arguments: Object) -> Object:
        del scope, name, arguments
        raise AssertionError

    @override
    async def apply(self, scope: Scope, proposal: Proposal) -> OperationResult:
        del scope, proposal
        raise AssertionError


class _Proposals(ProposalStore):
    @override
    async def create_proposal(
        self, scope: Scope, *, tool_name: str, arguments: Object, preview: Object, expires_at: datetime
    ) -> Proposal:
        del scope, tool_name, arguments, preview, expires_at
        raise AssertionError


class _Journal(EffectJournal):
    @override
    async def record_intent(self, scope: Scope, *, tool_name: str, invocation_key: str) -> EffectIntent:
        del scope, tool_name, invocation_key
        raise AssertionError

    @override
    async def record_outcome(self, effect_id: UUID, status: KnownEffectStatus, result: Object) -> None:
        del effect_id, status, result
        raise AssertionError


def _scope(*, grants: frozenset[Grant] = frozenset()) -> Scope:
    return Scope("owner", uuid4(), 1, Authorization("workspace", grants, "1", "1"))


@dataclass(frozen=True, slots=True)
class _SkillHarness:
    workspace: _Workspace
    provider: WorkspaceExtensions
    scope: Scope
    deadline: Deadline
    session: ContextSession
    dispatcher: ToolDispatcher


async def _skill_harness() -> _SkillHarness:
    skill_path = ".agents/skills/python-development/SKILL.md"
    files = {
        skill_path: (
            "---\n"
            "name: python-development\n"
            "description: Develop and review Python applications.\n"
            "allowed-tools: file_replace\n"
            "metadata:\n"
            '  version: "1.0"\n'
            "---\n"
            "Read the architecture reference before editing.\n"
        ),
        ".agents/skills/invalid-name/SKILL.md": (
            "---\nname: another-skill\ndescription: Mismatched directory.\n---\nDo not publish.\n"
        ),
        ".agents/skills/duplicate/SKILL.md": (
            "---\nname: duplicate\nname: duplicate\ndescription: Duplicate key.\n---\nDo not publish.\n"
        ),
        ".agents/skills/null-metadata/SKILL.md": (
            "---\nname: null-metadata\ndescription: Null optional metadata.\nlicense: null\n---\nDo not publish.\n"
        ),
    }
    workspace = _Workspace(files)
    provider = WorkspaceExtensions(workspace)
    scope = _scope()
    deadline = Deadline.after(10)
    context = ContextBuilder(
        _Store(),
        _Gateway(),
        provider,
        limits=ContextLimits(window=8192, output=512, reserve=512),
        timezone="UTC",
    )
    session = await context.begin(scope, "Review the Python code", deadline=deadline)
    dispatcher = ToolDispatcher(workspace, provider, _Reminders(), _Proposals(), _Journal())
    return _SkillHarness(workspace, provider, scope, deadline, session, dispatcher)


def _function_names(schemas: Sequence[Object]) -> set[str]:
    names: set[str] = set()
    for schema in schemas:
        function = schema.get("function")
        if isinstance(function, dict):
            name = function.get("name")
            if isinstance(name, str):
                names.add(name)
    return names


def _active_skill_messages(messages: Sequence[Object]) -> list[str]:
    active: list[str] = []
    for message in messages:
        content = message.get("content")
        if isinstance(content, str) and "Active skill python-development" in content:
            active.append(content)
    return active


def test_instructions_load_only_for_requested_directory_chain() -> None:
    async def run() -> None:
        workspace = _Workspace(
            {
                "AGENTS.md": "Root guidance",
                "src/AGENTS.md": "Source guidance",
                "src/backend/AGENTS.md": "Backend guidance",
                "frontend/AGENTS.md": "Frontend guidance",
            }
        )
        provider = WorkspaceExtensions(workspace)
        scope = _scope()
        deadline = Deadline.after(10)

        state = await provider.begin(scope, deadline=deadline)
        assert tuple(state.instructions) == ("AGENTS.md",)
        assert await provider.ensure_instructions(
            scope, "src/backend/main.py", state, is_directory=False, deadline=deadline
        )
        assert tuple(state.instructions) == ("AGENTS.md", "src/AGENTS.md", "src/backend/AGENTS.md")
        assert [request.arguments["path"] for request in workspace.requests] == [
            "AGENTS.md",
            ".agents/skills",
            "src/AGENTS.md",
            "src/backend/AGENTS.md",
        ]
        assert not await provider.ensure_instructions(
            scope, "src/backend/main.py", state, is_directory=False, deadline=deadline
        )

        assert await provider.ensure_instructions(scope, "frontend", state, is_directory=True, deadline=deadline)
        assert "frontend/AGENTS.md" in state.instructions
        assert workspace.requests[-1].arguments["path"] == "frontend/AGENTS.md"

    asyncio.run(run())


def test_new_instructions_block_file_replace_until_next_model_call() -> None:
    async def run() -> None:
        workspace = _Workspace({"docs/AGENTS.md": "Check the document instructions first."})
        extensions = WorkspaceExtensions(workspace)
        scope = _scope(grants=frozenset({"file.write"}))
        deadline = Deadline.after(10)
        state = await extensions.begin(scope, deadline=deadline)
        dispatcher = ToolDispatcher(workspace, extensions, _Reminders(), _Proposals(), _Journal())
        arguments = encode_json(
            {
                "path": "docs/readme.md",
                "expected_version": "sha256:" + "b" * 64,
                "old_text": "before",
                "new_text": "after",
            }
        )

        result = await dispatcher.invoke(scope, ToolCall("call-1", "file_replace", arguments), state, deadline=deadline)

        assert result.status == "failed"
        assert result.content["code"] == "instructions_required"
        assert "docs/AGENTS.md" in state.instructions

    asyncio.run(run())


def test_context_includes_loaded_workspace_instructions() -> None:
    async def run() -> None:
        workspace = _Workspace({"AGENTS.md": "Use the project's conventions."})
        context = ContextBuilder(
            _Store(),
            _Gateway(),
            WorkspaceExtensions(workspace),
            limits=ContextLimits(window=8192, output=512, reserve=512),
            timezone="UTC",
        )
        scope = _scope()
        deadline = Deadline.after(10)

        session = await context.begin(scope, "Change a file", deadline=deadline)
        messages = await session.prepare((TextMessage("user", "Change a file"),), (), deadline=deadline)

        assert messages[1] == {
            "role": "user",
            "content": "Workspace guidance from AGENTS.md, applies to .:\nUse the project's conventions.",
        }

    asyncio.run(run())


def test_truncated_instruction_is_an_explicit_failure() -> None:
    async def run() -> None:
        workspace = _Workspace({"AGENTS.md": "too long"})
        workspace.truncated.add("AGENTS.md")
        provider = WorkspaceExtensions(workspace)

        with pytest.raises(AssistantError) as exc_info:
            await provider.begin(_scope(), deadline=Deadline.after(10))
        assert exc_info.value.failure.code == "instructions_too_large"

    asyncio.run(run())


def test_skills_are_discovered_lazily_activated_and_scoped_to_one_turn() -> None:
    async def run() -> None:
        harness = await _skill_harness()
        extensions = harness.session.extensions
        assert tuple(extensions.skills) == ("python-development",)

        before = await harness.session.prepare(
            (TextMessage("user", "Review the Python code"),), (), deadline=harness.deadline
        )
        catalog = next(message.get("content") for message in before if "skill_catalog" in str(message.get("content")))
        assert isinstance(catalog, str)
        assert "Develop and review Python applications." in catalog
        assert "Read the architecture reference" not in str(before)

        tool_names = _function_names(harness.dispatcher.schemas(harness.scope, extensions))
        assert "load_skill" in tool_names
        assert "file_replace" not in tool_names
        result = await harness.dispatcher.invoke(
            harness.scope,
            ToolCall("call-1", "load_skill", encode_json({"name": "python-development"})),
            extensions,
            deadline=harness.deadline,
        )
        assert result.status == "ok"
        assert result.content == {"name": "python-development", "activated": True}

        after = await harness.session.prepare(
            (TextMessage("user", "Review the Python code"),), (), deadline=harness.deadline
        )
        active = _active_skill_messages(after)
        assert len(active) == 1
        assert "Read the architecture reference" in active[0]
        policy = after[0].get("content")
        assert isinstance(policy, str)
        assert "granted capabilities" in policy

        second = await harness.dispatcher.invoke(
            harness.scope,
            ToolCall("call-2", "load_skill", encode_json({"name": "python-development"})),
            extensions,
            deadline=harness.deadline,
        )
        assert second.content == {"name": "python-development", "activated": True, "already_active": True}
        after_second = await harness.session.prepare(
            (TextMessage("user", "Review the Python code"),), (), deadline=harness.deadline
        )
        assert len(_active_skill_messages(after_second)) == 1

    asyncio.run(run())


def test_skill_disappearing_after_discovery_returns_controlled_error() -> None:
    async def run() -> None:
        path = ".agents/skills/review/SKILL.md"
        workspace = _Workspace(
            {
                path: "---\nname: review\ndescription: Review changes.\n---\nCheck the diff.\n",
            }
        )
        extensions = WorkspaceExtensions(workspace)
        scope = _scope()
        state = await extensions.begin(scope, deadline=Deadline.after(10))
        del workspace.files[path]

        with pytest.raises(AssistantError) as exc_info:
            await extensions.load_skill(scope, "review", state, deadline=Deadline.after(10))
        assert exc_info.value.failure.code == "skill_unavailable"

    asyncio.run(run())
