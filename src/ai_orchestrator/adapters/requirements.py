"""Client-neutral execution guarantees interpreted by each adapter profile."""

from dataclasses import dataclass

from ai_orchestrator.domain import validation as v


@dataclass(frozen=True, slots=True)
class TaskRequirements:
    """Requested guarantees; tool execution requires cleanup unless explicitly bounded.

    Disabling forced_cleanup does not establish cleanup support or permission to
    run arbitrary tools. It is reserved for explicitly bounded configurations.
    """

    needs_write: bool = False
    live_input: bool = False
    resume: bool = False
    forced_cleanup: bool = True
    repository_only_reads: bool = False
    deny_network: bool = False
    usage: bool = False

    def __post_init__(self) -> None:
        for name in self.__dataclass_fields__:
            v.boolean(getattr(self, name), name)
