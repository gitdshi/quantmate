"""Autopilot target resolution helpers (user / paper account auto-detection)."""

from __future__ import annotations

import logging
from typing import Optional

from sqlalchemy import text

from app.domains.autopilot.policies import Policies
from app.infrastructure.db.connections import connection

logger = logging.getLogger(__name__)

# Name of the dedicated paper account owned by the autopilot loop
# (SPEC-V2-005). The loop must never share an account with manual/E2E tests:
# sharing mixes PnL history and makes deployment-level evaluation meaningless.
AUTOPILOT_ACCOUNT_NAME = "Autopilot Paper"


def resolve_user_id(policies: Policies) -> int:
    """Resolve the autopilot target user (0 = first user in the system)."""
    if policies.user_id and policies.user_id > 0:
        return policies.user_id
    with connection("quantmate") as conn:
        row = conn.execute(text("SELECT id FROM users ORDER BY id ASC LIMIT 1")).fetchone()
    if not row:
        raise RuntimeError("No users found; cannot resolve autopilot user.")
    return int(row[0])


def resolve_paper_account(user_id: int, policies: Policies) -> int:
    """Resolve the dedicated autopilot paper account.

    Resolution order (SPEC-V2-005):
      1. explicit ``autopilot.paper_account_id`` (must exist and belong to user)
      2. existing active account named ``Autopilot Paper``
      3. create a fresh ``Autopilot Paper`` account

    Never falls back to "the first active account": that silently traded on
    whichever account happened to be oldest (previous E2E debris).
    """
    if policies.paper_account_id and policies.paper_account_id > 0:
        with connection("quantmate") as conn:
            row = conn.execute(
                text(
                    "SELECT id FROM paper_accounts "
                    "WHERE id = :aid AND user_id = :uid AND status = 'active'"
                ),
                {"aid": policies.paper_account_id, "uid": user_id},
            ).fetchone()
        if not row:
            raise RuntimeError(
                f"autopilot.paper_account_id={policies.paper_account_id} is not an active "
                f"paper account owned by user {user_id}"
            )
        return int(row[0])

    with connection("quantmate") as conn:
        row = conn.execute(
            text(
                "SELECT id FROM paper_accounts "
                "WHERE user_id = :uid AND name = :name AND status = 'active' "
                "ORDER BY id DESC LIMIT 1"
            ),
            {"uid": user_id, "name": AUTOPILOT_ACCOUNT_NAME},
        ).fetchone()
        if row:
            return int(row[0])

    from app.domains.trading.paper_account_service import PaperAccountService

    result = PaperAccountService().create_account(
        user_id=user_id,
        name=AUTOPILOT_ACCOUNT_NAME,
        initial_capital=1_000_000.0,
        market="CN",
    )
    if not result.get("success"):
        raise RuntimeError(f"Failed to create autopilot paper account: {result.get('error')}")
    account_id = int(result["account_id"])
    logger.info("[autopilot] created dedicated paper account %d (%s)", account_id, AUTOPILOT_ACCOUNT_NAME)
    return account_id


def get_paper_account(user_id: int, account_id: int) -> Optional[dict]:
    with connection("quantmate") as conn:
        row = conn.execute(
            text("SELECT id, initial_capital, balance, market_value FROM paper_accounts WHERE id = :aid AND user_id = :uid"),
            {"aid": account_id, "uid": user_id},
        ).fetchone()
    return dict(row._mapping) if row else None
