"""add index ingested_at

Índice em audit_log.ingested_at para as consultas de saúde do banco feitas pelo
postgres-exporter da stack de observabilidade (volume e atraso de ingestão nos
últimos minutos). Sem ele essas consultas varreriam a tabela inteira.

Criado com CONCURRENTLY para não bloquear a gravação de novos logs enquanto o
índice é construído em tabelas já populadas.

Revision ID: c3f1a2b4d5e6
Revises: bd5884a6df5b
Create Date: 2026-12-06 14:30:00.000000

"""

from typing import Sequence, Union

from alembic import op

# revision identifiers, used by Alembic.
revision: str = 'c3f1a2b4d5e6'
down_revision: Union[str, Sequence[str], None] = 'bd5884a6df5b'
branch_labels: Union[str, Sequence[str], None] = None
depends_on: Union[str, Sequence[str], None] = None


def upgrade() -> None:
    """Upgrade schema."""
    with op.get_context().autocommit_block():
        op.create_index(
            op.f('ix_audit_log_ingested_at'),
            'audit_log',
            ['ingested_at'],
            unique=False,
            postgresql_concurrently=True,
            if_not_exists=True,
        )


def downgrade() -> None:
    """Downgrade schema."""
    with op.get_context().autocommit_block():
        op.drop_index(
            op.f('ix_audit_log_ingested_at'),
            table_name='audit_log',
            postgresql_concurrently=True,
            if_exists=True,
        )
