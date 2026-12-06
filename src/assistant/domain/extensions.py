from dataclasses import dataclass, field


@dataclass(frozen=True, slots=True)
class Instruction:
    source: str
    applies_to: str
    text: str
    version: str


@dataclass(frozen=True, slots=True)
class Skill:
    name: str
    description: str
    path: str
    version: str


@dataclass(slots=True)
class ExtensionState:
    instructions: dict[str, Instruction] = field(default_factory=dict)
    explored_areas: set[str] = field(default_factory=set)
    skills: dict[str, Skill] = field(default_factory=dict)
    active_skills: dict[str, Instruction] = field(default_factory=dict)
