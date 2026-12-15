from collections.abc import Callable, Sequence
from pathlib import Path

from sqlalchemy.ext.asyncio import AsyncSession

from tests.support.v2 import TestUserSpec, seed_model, v2_test_env


def _seed_chat_model(db: AsyncSession) -> None:
    seed_model(db, provider_name="openai-local", external_id="qwen3:8b", display_name="Primary Chat")


def session_test_env(tmp_path: Path, users: Sequence[TestUserSpec], *, seed: Callable[[AsyncSession], None] = _seed_chat_model):
    return v2_test_env(tmp_path, users=users, seed=seed, seed_default_agent=True)
