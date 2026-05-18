"""Saga pattern for orchestrating distributed transactions.

Each :class:`SagaStep` declares a forward *action* and a compensating
*compensation*.  The :class:`Saga` executor runs steps in order and, on
failure, rolls back previously completed steps in reverse — guaranteeing
eventual consistency across service boundaries.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from enum import Enum
from typing import Any, Awaitable, Callable, Optional
from uuid import uuid4

logger = logging.getLogger(__name__)

StepAction = Callable[[dict[str, Any]], Awaitable[Any]]


class SagaState(str, Enum):
    PENDING = "pending"
    RUNNING = "running"
    COMPLETED = "completed"
    COMPENSATING = "compensating"
    COMPENSATED = "compensated"
    FAILED = "failed"


@dataclass
class SagaStep:
    """A single step in a saga with forward and compensating actions."""

    name: str
    action: StepAction
    compensation: Optional[StepAction] = None
    timeout_s: float = 30.0


@dataclass
class StepResult:
    """Outcome of executing one saga step."""

    step_name: str
    success: bool
    result: Any = None
    error: Optional[str] = None
    duration_ms: float = 0.0


@dataclass
class SagaResult:
    """Aggregate outcome of the entire saga."""

    saga_id: str
    state: SagaState
    steps: list[StepResult] = field(default_factory=list)
    compensations: list[StepResult] = field(default_factory=list)
    total_duration_ms: float = 0.0


class Saga:
    """Orchestrate a sequence of distributed steps with compensations.

    Example::

        saga = Saga("create-order")
        saga.add_step(SagaStep("reserve_inventory", reserve, compensate=release))
        saga.add_step(SagaStep("charge_payment", charge, compensate=refund))
        saga.add_step(SagaStep("send_notification", notify))

        result = await saga.execute(context={"order_id": "abc-123"})
    """

    def __init__(self, name: str) -> None:
        self.name = name
        self._steps: list[SagaStep] = []

    def add_step(self, step: SagaStep) -> Saga:
        """Append a step and return *self* for chaining."""
        self._steps.append(step)
        return self

    async def execute(self, context: dict[str, Any] | None = None) -> SagaResult:
        """Run all steps; compensate in reverse on failure."""
        saga_id = uuid4().hex[:12]
        ctx = dict(context) if context else {}
        completed_steps: list[tuple[SagaStep, StepResult]] = []
        all_results: list[StepResult] = []
        start = time.monotonic()

        logger.info("Saga '%s' [%s] starting with %d steps", self.name, saga_id, len(self._steps))

        for step in self._steps:
            result = await self._run_step(step, ctx)
            all_results.append(result)

            if result.success:
                completed_steps.append((step, result))
                # Merge result into context for downstream steps.
                if isinstance(result.result, dict):
                    ctx.update(result.result)
            else:
                logger.error(
                    "Saga '%s' [%s] failed at step '%s': %s — compensating",
                    self.name,
                    saga_id,
                    step.name,
                    result.error,
                )
                compensations = await self._compensate(completed_steps, ctx)
                duration = (time.monotonic() - start) * 1000

                state = SagaState.COMPENSATED if all(
                    c.success for c in compensations
                ) else SagaState.FAILED

                return SagaResult(
                    saga_id=saga_id,
                    state=state,
                    steps=all_results,
                    compensations=compensations,
                    total_duration_ms=duration,
                )

        duration = (time.monotonic() - start) * 1000
        logger.info("Saga '%s' [%s] completed in %.1fms", self.name, saga_id, duration)

        return SagaResult(
            saga_id=saga_id,
            state=SagaState.COMPLETED,
            steps=all_results,
            total_duration_ms=duration,
        )

    # -- internals ------------------------------------------------------------

    async def _run_step(self, step: SagaStep, ctx: dict[str, Any]) -> StepResult:
        start = time.monotonic()
        try:
            import asyncio
            result = await asyncio.wait_for(step.action(ctx), timeout=step.timeout_s)
            return StepResult(
                step_name=step.name,
                success=True,
                result=result,
                duration_ms=(time.monotonic() - start) * 1000,
            )
        except Exception as exc:
            return StepResult(
                step_name=step.name,
                success=False,
                error=str(exc),
                duration_ms=(time.monotonic() - start) * 1000,
            )

    async def _compensate(
        self,
        completed: list[tuple[SagaStep, StepResult]],
        ctx: dict[str, Any],
    ) -> list[StepResult]:
        """Run compensations in reverse order."""
        results: list[StepResult] = []
        for step, _original in reversed(completed):
            if step.compensation is None:
                continue
            start = time.monotonic()
            try:
                await step.compensation(ctx)
                results.append(StepResult(
                    step_name=f"compensate:{step.name}",
                    success=True,
                    duration_ms=(time.monotonic() - start) * 1000,
                ))
                logger.info("Compensated step '%s'", step.name)
            except Exception as exc:
                results.append(StepResult(
                    step_name=f"compensate:{step.name}",
                    success=False,
                    error=str(exc),
                    duration_ms=(time.monotonic() - start) * 1000,
                ))
                logger.error("Compensation failed for step '%s': %s", step.name, exc)
        return results
