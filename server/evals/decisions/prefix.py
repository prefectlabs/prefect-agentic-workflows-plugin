"""The fixed start of a decision case's conversation.

A prefix is a recorded Claude Code session: the user's prompt, the agent's
turns with their tool calls and results, and the simulated user's replies,
up to the message that starts the decision. Each run resumes a copy of it
through the Claude Agent SDK's `SessionStore`, which writes the session to a
temporary Claude config directory, so runs never read or change the
sessions in your own `~/.claude`.

A prefix is saved in `fixtures/<case>/`: `session.jsonl` has the session's
entries, one per line, and `prefix.json` has the session ID, the replies,
and the next message. The agent's working directory is a new directory in
each run, so the saved entries have `WORKSPACE` in place of the directory
where the prefix was recorded.
"""

import copy
import json
import re
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any

from claude_agent_sdk.types import SessionKey

from evals.record import Reply

WORKSPACE = "<workspace>"
SESSION_FILE = "session.jsonl"
PREFIX_FILE = "prefix.json"
PRIVATE_ATTACHMENTS = frozenset(
    {"session_context", "credential_org", "remote_session_change", "prompt_snapshot"}
)
EMAIL = re.compile(r"[\w.+-]+@[\w-]+(?:\.[\w-]+)+")
PUBLIC_ADDRESSES = frozenset({"noreply@anthropic.com"})


def replace_path(entries: list[Any], old: str, new: str) -> list[Any]:
    """Return the entries with every `old` in their text replaced by `new`."""
    text = json.dumps(entries)
    # Paths are JSON strings, so replace them as JSON encodes them.
    old_json, new_json = json.dumps(old)[1:-1], json.dumps(new)[1:-1]
    return json.loads(text.replace(old_json, new_json))


@dataclass
class Prefix:
    """A recorded conversation, and the user's message that comes next.

    `label` is the label of the rule that `message` comes from. `replies`
    are the simulated user's replies in the recorded conversation,
    so rules with `max_uses` count them. `model` is the agent's model when
    it was recorded.
    """

    session_id: str
    entries: list[Any]
    label: str
    message: str
    replies: list[Reply] = field(default_factory=list)
    model: str | None = None

    def entries_for(self, workspace: Path) -> list[Any]:
        """Return the entries with the agent's working directory set to `workspace`."""
        return replace_path(self.entries, WORKSPACE, str(workspace))

    def save(self, directory: Path) -> None:
        directory.mkdir(parents=True, exist_ok=True)
        (directory / SESSION_FILE).write_text(
            "".join(json.dumps(entry) + "\n" for entry in self.entries)
        )
        metadata = {
            "session_id": self.session_id,
            "model": self.model,
            "label": self.label,
            "message": self.message,
            "replies": [asdict(reply) for reply in self.replies],
        }
        (directory / PREFIX_FILE).write_text(json.dumps(metadata, indent=2) + "\n")

    @classmethod
    def load(cls, directory: Path) -> "Prefix":
        metadata = json.loads((directory / PREFIX_FILE).read_text())
        entries = [
            json.loads(line)
            for line in (directory / SESSION_FILE).read_text().splitlines()
            if line.strip()
        ]
        return cls(
            session_id=metadata["session_id"],
            entries=entries,
            label=metadata["label"],
            message=metadata["message"],
            replies=[Reply(**reply) for reply in metadata.get("replies", [])],
            model=metadata.get("model"),
        )


def without_private(entries: list[Any]) -> list[Any]:
    """Return the entries without the attachments that describe the person recording.

    Claude Code adds the account's email, its organization, its attribution
    settings, and a copy of the system prompt, which names local paths.
    Entries form a chain by `parentUuid`, so an entry whose parent is
    dropped gets that parent's parent.
    """
    dropped: dict[str, Any] = {}
    kept: list[Any] = []
    for entry in entries:
        attachment = entry.get("attachment") if isinstance(entry, dict) else None
        if (
            isinstance(attachment, dict)
            and attachment.get("type") in PRIVATE_ATTACHMENTS
        ):
            dropped[entry.get("uuid")] = entry.get("parentUuid")
        else:
            kept.append(copy.deepcopy(entry))
    for entry in kept:
        parent = entry.get("parentUuid") if isinstance(entry, dict) else None
        while parent in dropped:
            parent = dropped[parent]
        if isinstance(entry, dict) and "parentUuid" in entry:
            entry["parentUuid"] = parent
    return kept


def private_values(entries: list[Any], home: Path) -> list[str]:
    """Return what in the entries looks private: email addresses, the home directory,
    and organization IDs."""
    text = json.dumps(entries)
    found = [
        address
        for address in sorted(set(EMAIL.findall(text)))
        if address not in PUBLIC_ADDRESSES
    ]
    if json.dumps(str(home))[1:-1] in text:
        found.append(str(home))
    if "organizationUuid" in text:
        found.append("organizationUuid")
    return found


def recorded_entries(entries: list[Any], workspace: Path) -> list[Any]:
    """Return a recorded session's entries with `WORKSPACE` for the working directory,
    and without the attachments that describe the person recording.

    `workspace` must be the resolved path the agent ran in.
    """
    return replace_path(without_private(entries), str(workspace), WORKSPACE)


class SessionMemory:
    """A `SessionStore` that serves one session and keeps what the CLI writes.

    `load` returns `entries` for `session_id`, so the SDK resumes from them.
    `append` keeps the entries the CLI mirrors, by session ID, so a recording
    can read the session it made.
    """

    def __init__(
        self, session_id: str | None = None, entries: list[Any] | None = None
    ) -> None:
        self.session_id = session_id
        self.entries = entries or []
        self.appended: dict[str, list[Any]] = {}

    async def append(self, key: SessionKey, entries: list[Any]) -> None:
        if key.get("subpath"):
            return
        self.appended.setdefault(key["session_id"], []).extend(entries)

    async def load(self, key: SessionKey) -> list[Any] | None:
        if key.get("subpath") or key["session_id"] != self.session_id:
            return None
        return copy.deepcopy(self.entries)
