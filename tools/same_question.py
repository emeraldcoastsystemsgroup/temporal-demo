"""Ask the model the same question again and again, and count its answers.

    python -m tools.same_question          ten times; another number is --times 20

The question is an incident of the Live code page, word for word the same each time, with the model's randomness turned
down to zero. It shows why a model's answer belongs in an activity, where it is asked once and written down.

Author: Roger Murphy <roger.murphy@emeraldcoastsystemsgroup.com>
Version: 1.0.0
"""

from __future__ import annotations

import argparse
import asyncio
import time
from collections import Counter

from live import advice
from live.shared import Evidence, Release

LOG = [
    "9 times: ERROR checkout failed: RuntimeError: connection pool exhausted, 10 of 10 in use, none given back",
    "INFO checkout 1.4.2 started",
]
AGES = {"1.4.2": 3_600, "1.4.1": 7_200, "1.4.0": 90_000}
"""How many seconds ago each version was released."""


async def main() -> None:
    """Ask, and print what came back."""
    parser = argparse.ArgumentParser(description="Ask the model the same question again and again.")
    parser.add_argument("--times", type=int, default=10)
    now = time.time()
    releases = [Release(version, now - seconds, "the pipeline") for version, seconds in AGES.items()]
    question = advice.as_text(Evidence(LOG, releases, []), now)
    print(f"{question}\n")
    answers: Counter[str] = Counter()
    for number in range(1, parser.parse_args().times + 1):
        fix = (await advice.ask(advice.INCIDENT_PROMPT, question, advice.ADVICE_SHAPE))["fix"]
        answers[fix] += 1
        print(f"{number:>3}. {fix}", flush=True)
    print("\n" + ", ".join(f"{fix}: {count}" for fix, count in answers.most_common()))


if __name__ == "__main__":
    asyncio.run(main())
