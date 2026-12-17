"""The five-step process: each step's output feeds the next.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

from temporalio.testing import WorkflowEnvironment

from pipeline.workflow import FiveStepProcess


async def test_five_steps_build_the_contract(env: WorkflowEnvironment, pipeline_worker: str) -> None:
    result = await env.client.execute_workflow(
        FiveStepProcess.run, {"customer": "acme"}, id="contract-test-acme", task_queue=pipeline_worker
    )
    assert result == {
        "customer": "acme",
        "customer_id": "C-ACME",
        "credit_score": 720,
        "price": 1200.0,
        "contract_id": "K-ACME-001",
        "sent": True,
    }
