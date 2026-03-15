from __future__ import annotations

from typing import Any

from airflow.models import BaseOperator
from airflow.plugins_manager import AirflowPlugin


class CostBudgetGuardOperator(BaseOperator):
    """Fail fast when estimated run cost is above budget."""

    template_fields = ("estimated_cost_usd", "budget_usd")

    def __init__(self, estimated_cost_usd: float, budget_usd: float, **kwargs: Any) -> None:
        super().__init__(**kwargs)
        self.estimated_cost_usd = float(estimated_cost_usd)
        self.budget_usd = float(budget_usd)

    def execute(self, context: dict[str, Any]) -> None:
        if self.estimated_cost_usd > self.budget_usd:
            raise ValueError(
                f"Estimated run cost ${self.estimated_cost_usd:.2f} exceeds budget ${self.budget_usd:.2f}"
            )
        self.log.info(
            "Cost guard passed: estimated=$%.2f budget=$%.2f",
            self.estimated_cost_usd,
            self.budget_usd,
        )


class LakehousePlugin(AirflowPlugin):
    name = "lakehouse_plugin"
    operators = [CostBudgetGuardOperator]
