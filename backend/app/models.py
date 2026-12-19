"""Modèles Pydantic : validation des entrées et format des réponses."""
from __future__ import annotations

from enum import Enum
from typing import Any, Optional

from pydantic import BaseModel, Field, field_validator


class TaskType(str, Enum):
    GENERATE_REPORT = "GENERATE_REPORT"
    PROCESS_FILE = "PROCESS_FILE"
    SEND_NOTIFICATION = "SEND_NOTIFICATION"


class TaskStatus(str, Enum):
    PENDING = "PENDING"
    PROCESSING = "PROCESSING"
    COMPLETED = "COMPLETED"
    FAILED = "FAILED"


ALL_STATUSES = [s.value for s in TaskStatus]


class TaskCreate(BaseModel):
    """Corps de POST /tasks."""

    task: str = Field(..., min_length=1, max_length=200, description="Nom de la tâche",
                      examples=["Rapport mensuel des ventes"])
    task_type: TaskType = Field(TaskType.GENERATE_REPORT, description="Type de traitement")
    params: dict[str, Any] = Field(
        default_factory=dict,
        description=(
            "Paramètres facultatifs. Clés reconnues : duration (secondes, 0-30), "
            "simulate_failure (bool : échec systématique), fail_probability (0-1)."
        ),
        examples=[{"duration": 2, "format": "pdf"}],
    )

    @field_validator("task")
    @classmethod
    def strip_name(cls, v: str) -> str:
        v = v.strip()
        if not v:
            raise ValueError("le nom de la tâche ne peut pas être vide")
        return v

    @field_validator("params")
    @classmethod
    def check_params(cls, v: dict[str, Any]) -> dict[str, Any]:
        if len(v) > 20:
            raise ValueError("20 paramètres maximum")
        if "duration" in v:
            try:
                d = float(v["duration"])
            except (TypeError, ValueError):
                raise ValueError("duration doit être un nombre")
            if not 0 <= d <= 30:
                raise ValueError("duration doit être compris entre 0 et 30 secondes")
        if "fail_probability" in v:
            try:
                p = float(v["fail_probability"])
            except (TypeError, ValueError):
                raise ValueError("fail_probability doit être un nombre")
            if not 0 <= p <= 1:
                raise ValueError("fail_probability doit être compris entre 0 et 1")
        if "simulate_failure" in v and not isinstance(v["simulate_failure"], bool):
            raise ValueError("simulate_failure doit être un booléen")
        return v


class TaskBulkCreate(BaseModel):
    tasks: list[TaskCreate] = Field(..., min_length=1, max_length=500)


class TaskCreated(BaseModel):
    task_id: str
    status: TaskStatus
    stream_id: str


class BulkCreated(BaseModel):
    count: int
    task_ids: list[str]


class Task(BaseModel):
    task_id: str
    task: str
    task_type: str
    status: str
    params: dict[str, Any] = {}
    created_at: Optional[str] = None
    started_at: Optional[str] = None
    completed_at: Optional[str] = None
    result: Optional[Any] = None
    error: Optional[str] = None
    attempts: int = 0
    manual_retries: int = 0
    worker_id: Optional[str] = None
    stream_id: Optional[str] = None
    simulation_id: Optional[str] = None


class TaskList(BaseModel):
    items: list[Task]
    total: int
    page: int
    page_size: int
    pages: int


class TaskStats(BaseModel):
    total: int
    PENDING: int
    PROCESSING: int
    COMPLETED: int
    FAILED: int
    success_rate: Optional[float] = Field(
        None, description="COMPLETED / (COMPLETED + FAILED) en %, null si aucune tâche terminée"
    )


class TaskEvent(BaseModel):
    event_id: str
    timestamp: str
    status: str
    message: str
    worker_id: Optional[str] = None
    task_id: Optional[str] = None


class SimulationRequest(BaseModel):
    count: int = Field(100, ge=1, le=500, description="Nombre de tâches à générer")
    failure_rate: float = Field(
        0.05, ge=0, le=1,
        description="Proportion de tâches qui échouent volontairement (échec définitif)",
    )
    transient_failure_rate: float = Field(
        0.05, ge=0, le=1,
        description="Proportion de tâches avec échecs aléatoires (souvent récupérées par une nouvelle tentative)",
    )
    max_duration: float = Field(1.0, ge=0, le=10, description="Durée max simulée par tâche (s)")
