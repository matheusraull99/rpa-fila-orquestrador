"""Testes da fila: estados, transicoes, lease, backoff, DLQ, veneno e SLA."""

import unittest

from apoio import PastaTemporaria, RelogioFalso

from fila import Fila
from fila.fila import LeasePerdido, TransicaoInvalida


class TesteBasico(unittest.TestCase):
    def setUp(self):
        self.relogio = RelogioFalso()
        self.fila = Fila(relogio=self.relogio, lease_segundos=10.0)

    def test_enfileirar_e_obter_preserva_payload(self):
        ident = self.fila.enfileirar("nf-001", {"cnpj": "00.000.000/0001-00", "valor": 12.5})
        item = self.fila.obter(ident)
        self.assertEqual(item.estado, "pendente")
        self.assertEqual(item.payload["valor"], 12.5)
        self.assertEqual(item.tentativas, 0)

    def test_chave_duplicada_e_rejeitada(self):
        self.fila.enfileirar("nf-001")
        with self.assertRaises(Exception):
            self.fila.enfileirar("nf-001")

    def test_contagem_por_estado(self):
        for i in range(3):
            self.fila.enfileirar(f"nf-{i}")
        entregue = self.fila.reivindicar("w1")
        self.fila.concluir(entregue.id, "w1")
        self.assertEqual(self.fila.contagem(), {"pendente": 2, "concluido": 1})

    def test_item_com_atraso_nao_e_entregue_antes_da_hora(self):
        self.fila.enfileirar("depois", atraso=30.0)
        self.assertIsNone(self.fila.reivindicar("w1"))
        self.relogio.avancar(31)
        self.assertIsNotNone(self.fila.reivindicar("w1"))

    def test_transicao_invalida_e_barrada(self):
        with self.assertRaises(TransicaoInvalida):
            Fila._valida("concluido", "em_execucao")

    def test_historico_de_transicoes_e_registrado(self):
        ident = self.fila.enfileirar("nf-001")
        entregue = self.fila.reivindicar("w1")
        self.fila.concluir(entregue.id, "w1")
        pares = [(h["de"], h["para"]) for h in self.fila.historico(ident)]
        self.assertEqual(pares, [("pendente", "em_execucao"), ("em_execucao", "concluido")])

    def test_item_entregue_nao_sai_de_novo(self):
        self.fila.enfileirar("unico")
        self.assertIsNotNone(self.fila.reivindicar("w1"))
        self.assertIsNone(self.fila.reivindicar("w2"))

    def test_concluir_com_dono_errado_falha(self):
        self.fila.enfileirar("nf-001")
        entregue = self.fila.reivindicar("w1")
        with self.assertRaises(LeasePerdido):
            self.fila.concluir(entregue.id, "w2")


class TesteLease(unittest.TestCase):
    def setUp(self):
        self.relogio = RelogioFalso()
        self.fila = Fila(relogio=self.relogio, lease_segundos=10.0, max_leases_perdidos=2)

    def test_lease_vencido_devolve_o_item(self):
        ident = self.fila.enfileirar("nf-001")
        self.fila.reivindicar("w1")
        self.assertEqual(self.fila.obter(ident).estado, "em_execucao")
        self.relogio.avancar(11)
        devolvidos = self.fila.recuperar_leases_vencidos()
        self.assertEqual(devolvidos, [ident])
        item = self.fila.obter(ident)
        self.assertEqual(item.estado, "pendente")
        self.assertIsNone(item.dono)
        self.assertIn("lease vencido", item.ultimo_erro)

    def test_lease_valido_nao_e_recuperado(self):
        self.fila.enfileirar("nf-001")
        self.fila.reivindicar("w1")
        self.relogio.avancar(9)
        self.assertEqual(self.fila.recuperar_leases_vencidos(), [])

    def test_renovar_lease_evita_a_devolucao(self):
        ident = self.fila.enfileirar("nf-001")
        self.fila.reivindicar("w1")
        self.relogio.avancar(8)
        self.fila.renovar_lease(ident, "w1")
        self.relogio.avancar(8)
        self.assertEqual(self.fila.recuperar_leases_vencidos(), [])
        self.assertEqual(self.fila.obter(ident).estado, "em_execucao")

    def test_renovar_lease_de_outro_dono_falha(self):
        ident = self.fila.enfileirar("nf-001")
        self.fila.reivindicar("w1")
        with self.assertRaises(LeasePerdido):
            self.fila.renovar_lease(ident, "w2")

    def test_item_volta_e_e_reentregue_a_outro_worker(self):
        self.fila.enfileirar("nf-001")
        primeira = self.fila.reivindicar("w1")
        self.relogio.avancar(11)
        segunda = self.fila.reivindicar("w2")
        self.assertEqual(segunda.id, primeira.id)
        self.assertEqual(segunda.dono, "w2")
        self.assertEqual(segunda.item.tentativas, 2)


class TesteBackoff(unittest.TestCase):
    def setUp(self):
        self.relogio = RelogioFalso()
        self.fila = Fila(
            relogio=self.relogio, base_backoff=2.0, teto_backoff=30.0,
            jitter=0.2, max_tentativas=4,
        )

    def test_backoff_dobra_a_cada_tentativa(self):
        medias = []
        for tentativa in (1, 2, 3, 4):
            amostras = [self.fila.espera_do_backoff(tentativa) for _ in range(200)]
            medias.append(sum(amostras) / len(amostras))
        for anterior, atual in zip(medias, medias[1:]):
            self.assertGreater(atual, anterior * 1.5)

    def test_backoff_respeita_o_teto(self):
        for _ in range(200):
            self.assertLessEqual(self.fila.espera_do_backoff(20), 30.0 * 1.2 + 1e-9)

    def test_jitter_espalha_as_esperas(self):
        amostras = {round(self.fila.espera_do_backoff(3), 6) for _ in range(50)}
        self.assertGreater(len(amostras), 40, "sem jitter os retries batem todos juntos")
        for valor in amostras:
            self.assertGreaterEqual(valor, 8.0 * 0.8 - 1e-9)
            self.assertLessEqual(valor, 8.0 * 1.2 + 1e-9)

    def test_falha_adia_a_reentrega(self):
        ident = self.fila.enfileirar("nf-001")
        self.fila.reivindicar("w1")
        self.fila.falhar(ident, "w1", "timeout no portal")
        item = self.fila.obter(ident)
        self.assertEqual(item.estado, "pendente")
        self.assertGreater(item.disponivel_em, self.relogio.agora)
        self.assertIsNone(self.fila.reivindicar("w2"), "reentregou antes do backoff vencer")
        self.relogio.avancar(item.disponivel_em - self.relogio.agora + 0.001)
        self.assertIsNotNone(self.fila.reivindicar("w2"))


class TesteDLQ(unittest.TestCase):
    def setUp(self):
        self.relogio = RelogioFalso()
        self.fila = Fila(relogio=self.relogio, base_backoff=1.0, max_tentativas=3)

    def _queimar_tentativas(self, ident, erro="HTTP 500 no portal"):
        for _ in range(3):
            self.relogio.avancar(120)
            entregue = self.fila.reivindicar("w1")
            self.assertIsNotNone(entregue)
            estado = self.fila.falhar(ident, "w1", erro)
        return estado

    def test_esgotar_tentativas_manda_para_a_dlq(self):
        ident = self.fila.enfileirar("nf-777")
        estado = self._queimar_tentativas(ident)
        self.assertEqual(estado, "falho")
        item = self.fila.obter(ident)
        self.assertEqual(item.tentativas, 3)
        self.assertEqual(item.ultimo_erro, "HTTP 500 no portal")
        self.assertEqual([i.id for i in self.fila.dlq()], [ident])

    def test_dlq_guarda_o_historico_de_tentativas(self):
        ident = self.fila.enfileirar("nf-777")
        self._queimar_tentativas(ident)
        tentativas = self.fila.tentativas_de(ident)
        self.assertEqual([t["numero"] for t in tentativas], [1, 2, 3])
        self.assertTrue(all(t["erro"] for t in tentativas))
        self.assertGreater(tentativas[1]["espera"], tentativas[0]["espera"])

    def test_item_na_dlq_nao_volta_sozinho(self):
        ident = self.fila.enfileirar("nf-777")
        self._queimar_tentativas(ident)
        self.relogio.avancar(10_000)
        self.assertIsNone(self.fila.reivindicar("w1"))

    def test_reprocessar_devolve_da_dlq(self):
        ident = self.fila.enfileirar("nf-777")
        self._queimar_tentativas(ident)
        self.fila.reprocessar(ident, tentativas_extras=2)
        self.assertEqual(self.fila.obter(ident).estado, "pendente")
        entregue = self.fila.reivindicar("w1")
        self.assertEqual(entregue.id, ident)


class TesteVeneno(unittest.TestCase):
    def setUp(self):
        self.relogio = RelogioFalso()
        self.fila = Fila(relogio=self.relogio, lease_segundos=5.0, max_leases_perdidos=2)

    def test_item_que_derruba_o_worker_e_isolado(self):
        ident = self.fila.enfileirar("nf-veneno")
        for _ in range(2):
            self.fila.reivindicar("w1")
            self.relogio.avancar(6)
            self.fila.recuperar_leases_vencidos()
        item = self.fila.obter(ident)
        self.assertEqual(item.estado, "morto")
        self.assertEqual(item.leases_perdidos, 2)
        self.assertIn("veneno", item.ultimo_erro)
        self.assertEqual([i.id for i in self.fila.venenos()], [ident])

    def test_veneno_isolado_nao_e_mais_entregue(self):
        self.fila.enfileirar("nf-veneno")
        for _ in range(2):
            self.fila.reivindicar("w1")
            self.relogio.avancar(6)
            self.fila.recuperar_leases_vencidos()
        self.relogio.avancar(10_000)
        self.assertIsNone(self.fila.reivindicar("w2"), "veneno voltou e derruba o worker de novo")

    def test_veneno_nao_bloqueia_o_resto_da_fila(self):
        self.fila.enfileirar("nf-veneno", prioridade="urgente")
        self.fila.enfileirar("nf-boa")
        for _ in range(2):
            self.fila.reivindicar("w1")
            self.relogio.avancar(6)
            self.fila.recuperar_leases_vencidos()
        entregue = self.fila.reivindicar("w2")
        self.assertEqual(entregue.chave, "nf-boa")

    def test_envenenar_explicito_isola_na_primeira(self):
        ident = self.fila.enfileirar("nf-corrompida")
        self.fila.reivindicar("w1")
        self.fila.envenenar(ident, "w1", "payload sem campo obrigatorio")
        self.assertEqual(self.fila.obter(ident).estado, "morto")
        self.assertIsNone(self.fila.reivindicar("w1"))


class TestePrioridade(unittest.TestCase):
    def setUp(self):
        self.relogio = RelogioFalso()
        self.fila = Fila(
            relogio=self.relogio, passo_espera=10.0, pontos_espera=25,
            max_pontos_espera=400,
        )

    def test_urgente_fura_a_fila(self):
        self.fila.enfileirar("normal-1")
        self.fila.enfileirar("baixa-1", prioridade="baixa")
        self.fila.enfileirar("urgente-1", prioridade="urgente")
        self.assertEqual(self.fila.reivindicar("w1").chave, "urgente-1")

    def test_ordem_entre_prioridades(self):
        for nome in ("baixa", "normal", "alta", "urgente"):
            self.fila.enfileirar(nome, prioridade=nome)
        ordem = [self.fila.reivindicar(f"w{i}").chave for i in range(4)]
        self.assertEqual(ordem, ["urgente", "alta", "normal", "baixa"])

    def test_baixa_que_espera_demais_sobe(self):
        antiga = self.fila.enfileirar("baixa-antiga", prioridade="baixa")
        self.relogio.avancar(600)  # 10 minutos de espera
        self.fila.enfileirar("normal-nova")
        self.assertEqual(
            self.fila.reivindicar("w1").id, antiga,
            "sem anti-inanicao a fila baixa nunca roda",
        )

    def test_bonus_de_espera_tem_teto(self):
        ident = self.fila.enfileirar("baixa", prioridade="baixa")
        item = self.fila.obter(ident)
        self.relogio.avancar(1_000_000)
        self.assertEqual(self.fila.prioridade_efetiva(item), 400)

    def test_espera_curta_nao_inverte_a_ordem(self):
        self.fila.enfileirar("baixa", prioridade="baixa")
        self.relogio.avancar(20)  # 2 passos = 50 pontos, longe dos 100 da normal
        self.fila.enfileirar("normal")
        self.assertEqual(self.fila.reivindicar("w1").chave, "normal")


class TesteSLA(unittest.TestCase):
    def setUp(self):
        self.relogio = RelogioFalso()
        self.fila = Fila(relogio=self.relogio)

    def test_classifica_estourado_em_risco_e_no_prazo(self):
        self.fila.enfileirar("curto", sla_segundos=30)
        self.fila.enfileirar("medio", sla_segundos=200)
        self.fila.enfileirar("longo", sla_segundos=5000)
        self.relogio.avancar(60)
        rel = self.fila.relatorio_sla(horizonte=300)
        self.assertEqual([i.chave for i, _ in rel["estourado"]], ["curto"])
        self.assertEqual([i.chave for i, _ in rel["em_risco"]], ["medio"])
        self.assertEqual([i.chave for i, _ in rel["no_prazo"]], ["longo"])

    def test_atraso_reportado_em_segundos(self):
        self.fila.enfileirar("curto", sla_segundos=30)
        self.relogio.avancar(95)
        (_, atraso), = self.fila.relatorio_sla()["estourado"]
        self.assertAlmostEqual(atraso, 65.0)

    def test_cumprido_e_violado_apos_terminar(self):
        a = self.fila.enfileirar("no-prazo", sla_segundos=100)
        b = self.fila.enfileirar("atrasado", sla_segundos=10)
        primeiro = self.fila.reivindicar("w1")
        self.assertEqual(primeiro.id, b, "no empate, quem tem prazo mais perto sai antes")
        self.relogio.avancar(50)
        self.fila.concluir(primeiro.id, "w1")
        self.fila.concluir(self.fila.reivindicar("w1").id, "w1")
        rel = self.fila.relatorio_sla()
        self.assertEqual([i.id for i, _ in rel["cumprido"]], [a])
        self.assertEqual([i.id for i, _ in rel["violado"]], [b])

    def test_item_sem_sla_fica_fora_do_relatorio(self):
        self.fila.enfileirar("sem-sla")
        rel = self.fila.relatorio_sla()
        self.assertEqual(sum(len(v) for v in rel.values()), 0)


class TesteDurabilidade(unittest.TestCase):
    def setUp(self):
        self.pasta = PastaTemporaria()
        self.addCleanup(self.pasta.limpar)

    def test_fila_sobrevive_ao_processo(self):
        caminho = self.pasta.caminho()
        primeira = Fila(caminho, lease_segundos=1.0)
        for i in range(10):
            primeira.enfileirar(f"nf-{i:03d}")
        entregue = primeira.reivindicar("w1")
        primeira.concluir(entregue.id, "w1")
        primeira.fechar()  # simula o processo morrendo

        segunda = Fila(caminho, lease_segundos=1.0)
        self.addCleanup(segunda.fechar)
        self.assertEqual(segunda.contagem(), {"pendente": 9, "concluido": 1})
        self.assertEqual(len(segunda.historico(entregue.id)), 2)

    def test_item_preso_volta_apos_o_reinicio(self):
        caminho = self.pasta.caminho()
        relogio = RelogioFalso()
        primeira = Fila(caminho, lease_segundos=30.0, relogio=relogio)
        ident = primeira.enfileirar("nf-presa")
        primeira.reivindicar("w1")
        primeira.fechar()  # a maquina reinicia com o item em execucao

        relogio.avancar(31)
        segunda = Fila(caminho, lease_segundos=30.0, relogio=relogio)
        self.addCleanup(segunda.fechar)
        self.assertEqual(segunda.reivindicar("w9").id, ident)


if __name__ == "__main__":
    unittest.main()
