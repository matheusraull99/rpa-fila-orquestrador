"""Apoio dos testes: relogio controlado e fila temporaria em arquivo."""

from __future__ import annotations

import os
import shutil
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))


class RelogioFalso:
    """Relogio que so anda quando o teste manda. Deixa o tempo deterministico."""

    def __init__(self, inicio: float = 1_700_000_000.0) -> None:
        self.agora = inicio

    def __call__(self) -> float:
        return self.agora

    def avancar(self, segundos: float) -> float:
        self.agora += segundos
        return self.agora


class PastaTemporaria:
    """Pasta descartavel para bancos de teste."""

    def __init__(self) -> None:
        self.pasta = tempfile.mkdtemp(prefix="fila-teste-")

    def caminho(self, nome: str = "fila.db") -> str:
        return os.path.join(self.pasta, nome)

    def limpar(self) -> None:
        shutil.rmtree(self.pasta, ignore_errors=True)
