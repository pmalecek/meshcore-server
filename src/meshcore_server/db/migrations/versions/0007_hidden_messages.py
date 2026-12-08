"""hidden messages – smazání přijatých strojových zpráv „#~…“ (např. data meshcore-ha-link)

Revision ID: 0007
Revises: 0006
Create Date: 2026-12-08 22:30:00
"""
from typing import Sequence, Union

from alembic import op


revision: str = '0007'
down_revision: Union[str, None] = '0006'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    # nové se už neukládají (ingest._hidden); odchozí zůstávají – drží na ně odkaz fronta příkazů
    op.execute("DELETE FROM messages WHERE direction = 'in' AND text LIKE '#~%'")


def downgrade() -> None:
    pass
