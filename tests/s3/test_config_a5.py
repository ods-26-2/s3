"""
Configuração do A5 em produção (config/a5/, 02/12/2026), que vai na
imagem do S3: o ROUTING routing-a5-4 (o mesmo do registro do A5, desde
03/12/2026) e as permissões com operador, supervisor e administrador.

Carrega os arquivos com o mesmo código do S3 e confere o que o A5
descreveu. Também confere o usuário que a verificação no broker usa.
"""

import importlib.util
import json
import unittest
from pathlib import Path

from s3.ingestion import IngestorEventos
from s3.output import serializar_alerta
from s3.permissoes import PoliticaPermissoes
from s3.routing import RoteadorAlertas
from s3.service import AlertService

import contrato
from fabricas import evento, mensagem_evento

RAIZ = Path(__file__).resolve().parents[2]
PASTA = RAIZ / "config" / "a5"


def ler(nome: str) -> dict:
    return json.loads((PASTA / nome).read_text(encoding="utf-8"))


def carregar_verificador():
    caminho = RAIZ / "tools" / "verificar_broker.py"
    spec = importlib.util.spec_from_file_location("verificar_broker", caminho)
    modulo = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(modulo)
    return modulo


class TestPermissoesA5(unittest.TestCase):

    def setUp(self):
        self.politica = PoliticaPermissoes.de_artefato(ler("permissoes-a5.json"))

    def test_quem_pode_o_que(self):
        """Reconhecer e silenciar: os três; encerrar: supervisor e administrador."""

        esperado = {
            "user:operador": {"ACKNOWLEDGE": True, "MUTE": True, "CLOSE": False},
            "user:supervisor": {"ACKNOWLEDGE": True, "MUTE": True, "CLOSE": True},
            "user:administrador": {"ACKNOWLEDGE": True, "MUTE": True, "CLOSE": True},
            "user:maria": {"ACKNOWLEDGE": False, "MUTE": False, "CLOSE": False},
        }

        for actor, acoes in esperado.items():
            for acao, pode in acoes.items():
                with self.subTest(actor=actor, acao=acao):
                    self.assertEqual(self.politica.permite(actor, acao), pode)


class TestRoutingA5(unittest.TestCase):

    def setUp(self):
        roteador = RoteadorAlertas.de_artefato(ler("routing-a5-4.json"), "routing-a5-4")
        self.service = AlertService(roteador=roteador)

    def test_capacete_vira_alerta_high_com_captura(self):
        alerta = self.service.processar_evento_roteado(
            evento(equipamento="capacete", zona_id="galpao-solda", duracao_ms=8000)
        )

        self.assertEqual(alerta.severidade, "HIGH")
        self.assertEqual(alerta.destinatarios, ["role:supervisor", "role:operador"])
        self.assertEqual(alerta.canais, ["SOUND", "SCREEN", "PUSH"])
        self.assertEqual(alerta.titulo, "EPI ausente: capacete")
        self.assertEqual(alerta.mensagem, "Pessoa sem capacete em galpao-solda há 8 s")
        self.assertTrue(alerta.captura)
        self.assertEqual(alerta.versao_roteamento, "routing-a5-4")

    def test_uncertain_gera_alerta(self):
        """min_status UNCERTAIN: evento em dúvida também vira alerta."""

        alerta = self.service.processar_evento_roteado(
            evento(status="UNCERTAIN", equipamento="capacete", zona_id="zona-cam-epi")
        )

        self.assertIsNotNone(alerta)
        self.assertEqual(alerta.titulo, "EPI ausente: capacete")

    def test_routing_a5_1_recusava_uncertain(self):
        """A anterior (min_status CONFIRMED) não gerava alerta de UNCERTAIN."""

        service = AlertService(
            roteador=RoteadorAlertas.de_artefato(ler("routing-a5-1.json"), "routing-a5-1")
        )
        self.assertIsNone(service.processar_evento_roteado(evento(status="UNCERTAIN")))


class TestEventoRealDoS2(unittest.TestCase):
    """
    Formato dos ods.s2.event reais do A5 (03/12/2026): message_id e
    event_id UUID v5, UNCERTAIN, capacete em zona-cam-epi. Antes, eram
    descartados (message_id deve ser um UUID v4).
    """

    def test_vira_alerta_com_context_e_saida_valida(self):
        roteador = RoteadorAlertas.de_artefato(ler("routing-a5-4.json"), "routing-a5-4")
        service = AlertService(roteador=roteador)
        dados = mensagem_evento(
            {
                "event_id": "d38363a7-3ee8-5c58-9149-7a210e676758",
                "status": "UNCERTAIN",
                "zone_id": "zona-cam-epi",
                "equipment_item": "capacete",
                "duration_ms": 17000,
            },
            message_id="df2d4256-bf04-5b6e-94b1-8f7fdd109d5e",
        )

        alerta = IngestorEventos(service).receber(json.dumps(dados))

        self.assertIsNotNone(alerta)
        self.assertEqual(alerta.evento_id, "d38363a7-3ee8-5c58-9149-7a210e676758")
        self.assertEqual(alerta.contexto["zone_id"], "zona-cam-epi")
        self.assertEqual(alerta.contexto["equipment_item"], "capacete")
        contrato.mensagem_alerta(serializar_alerta(alerta, sequence=0))


class TestUsuarioDaVerificacao(unittest.TestCase):
    """verificar_broker.py reconhece e encerra com um usuário que pode as duas."""

    @classmethod
    def setUpClass(cls):
        cls.verificador = carregar_verificador()

    def test_com_as_permissoes_do_a5_usa_o_supervisor(self):
        self.assertEqual(
            self.verificador.escolher_actor(ler("permissoes-a5.json")),
            "user:supervisor",
        )

    def test_com_as_de_exemplo_usa_a_maria(self):
        exemplo = json.loads(
            (RAIZ / "contratos" / "Aplicações" / "Permissões de ação (exemplo).json")
            .read_text(encoding="utf-8")
        )
        self.assertEqual(self.verificador.escolher_actor(exemplo), "user:maria")

    def test_sem_arquivo_usa_a_maria(self):
        self.assertEqual(self.verificador.escolher_actor(None), "user:maria")
        self.assertIsNone(self.verificador.ler_permissoes(str(PASTA / "nao-existe.json")))

    def test_clip_mais_recente_do_banco(self):
        """--clip ultimo: o clip_id do alerta mais novo com vídeo."""

        import tempfile
        from datetime import datetime, timedelta, timezone
        from uuid import uuid4

        from s3.alert import Alerta
        from s3.repository_sqlite import SqliteAlertRepository

        antigo = "11111111-1111-4111-8111-111111111111"
        novo = "22222222-2222-5222-9222-222222222222"
        base = datetime(2026, 12, 4, 10, 0, tzinfo=timezone.utc)

        with tempfile.TemporaryDirectory() as pasta:
            caminho = str(Path(pasta) / "s3.sqlite3")
            self.assertIsNone(self.verificador.clip_mais_recente(caminho))

            repositorio = SqliteAlertRepository(caminho)
            try:
                for minutos, clip in ((0, novo), (-5, antigo), (5, None)):
                    repositorio.salvar(Alerta(
                        alerta_id=str(uuid4()), severidade="HIGH",
                        destinatarios=["role:supervisor"], canais=["SOUND"],
                        titulo="T", mensagem="M", clip_id=clip,
                        criado_em=base + timedelta(minutes=minutos),
                    ), indexar_evento=False)
            finally:
                repositorio.fechar()

            # O mais novo (5 min) não tem vídeo; vale o de 0 min.
            self.assertEqual(self.verificador.clip_mais_recente(caminho), novo)

    def test_usuario_direto_em_actions(self):
        permissoes = {
            "members": {},
            "actions": {"ACKNOWLEDGE": ["user:ana"], "CLOSE": ["user:ana"]},
        }
        self.assertEqual(self.verificador.escolher_actor(permissoes), "user:ana")
