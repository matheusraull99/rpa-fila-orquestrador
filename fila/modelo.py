"""Estados, prioridades e estruturas de dados da fila."""

from __future__ import annotations

import dataclasses
from typing import Any

#: Estados possiveis de um item. As transicoes validas estao em ``TRANSICOES``.
ESTADOS = (
    "pendente",      # esperando entrega (ou esperando o backoff vencer)
    "em_execucao",   # entregue a um worker, com lease valido
    "concluido",     # terminal, deu certo
    "falho",         # terminal por esgotar tentativas -> DLQ
    "morto",         # terminal por veneno: derruba o worker toda vez, foi isolado
)

#: De -> para. Serve de guarda-corpo: qualquer transicao fora daqui e bug.
TRANSICOES = {
    "pendente": {"em_execucao"},
    "em_execucao": {"pendente", "concluido", "falho", "morto"},
    "concluido": set(),
    "falho": {"pendente"},   # so por reprocessamento manual da DLQ
    "morto": {"pendente"},   # so por liberacao manual do veneno
}

#: Prioridades aceitas, da mais urgente para a menos urgente.
PRIORIDADES = ("urgente", "alta", "normal", "baixa")

#: Peso numerico: quanto maior, mais cedo o item e entregue.
PESO_PRIORIDADE = {"urgente": 300, "alta": 200, "normal": 100, "baixa": 0}


def peso(prioridade: str) -> int:
    """Peso numerico de uma prioridade nomeada."""
    if prioridade not in PESO_PRIORIDADE:
        raise ValueError(f"prioridade desconhecida: {prioridade!r}")
    return PESO_PRIORIDADE[prioridade]


@dataclasses.dataclass(frozen=True)
class Item:
    """Um item da fila, como esta gravado no SQLite."""

    id: int
    chave: str
    payload: Any
    prioridade: str
    estado: str
    tentativas: int
    max_tentativas: int
    criado_em: float
    disponivel_em: float
    prazo_sla: float | None
    lease_ate: float | None
    dono: str | None
    leases_perdidos: int
    ultimo_erro: str | None
    concluido_em: float | None

    @property
    def terminal(self) -> bool:
        """Se o item ja saiu de circulacao."""
        return self.estado in ("concluido", "falho", "morto")


@dataclasses.dataclass(frozen=True)
class ItemEntregue:
    """Item entregue a um worker, com o prazo de posse (lease) junto."""

    item: Item
    lease_ate: float
    dono: str

    @property
    def id(self) -> int:
        return self.item.id

    @property
    def payload(self) -> Any:
        return self.item.payload

    @property
    def chave(self) -> str:
        return self.item.chave
