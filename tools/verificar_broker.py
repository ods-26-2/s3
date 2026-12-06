"""
Verificação mínima do S3 num broker real, para rodar uma vez depois da
instalação no servidor (S3.2: comunicação pelo barramento B3).

    # no servidor, com o ods-s3 ligado:
    docker exec ods-s3 python tools/verificar_broker.py --broker-oficial

Faz o papel do A5 (aplicação do VER-3), com 4 comandos e 1 consulta:
    1. lista os tópicos do S3 no broker (só leitura);
    2. cria um alerta por comando, com título "[TESTE S3]" (ods.s3.alert.command);
    3. espera o ods.s3.alert publicado pelo S3;
    4. ACKNOWLEDGE e CLOSE (como um usuário que pode as duas ações no
       arquivo de permissões do S3), para o alerta de teste não
       ficar aberto nas aplicações (ods.s3.alert_action.command);
    5. consulta o histórico (ods.s3.alerts.query).

Com --aberto, só faz os passos 1 a 3, com um alerta HIGH que fica aberto
("[TESTE S3] alerta aberto"), e mostra o alert_id: para a aplicação testar
reconhecer, silenciar e encerrar pela tela. Quem encerra é a aplicação.
Com --canais, escolhe os canais (SOUND, SCREEN, PUSH). Com --clip, o alerta
leva um clip_id (campo opcional de ods.s3.alert.command): um UUID, ou
"ultimo" para o vídeo real mais recente já ligado a um alerta no banco do S3.

Não publica em ods.s2.event: não se passa pelo S2 num broker compartilhado.
O caminho S2 → S3 é verificado quando o S2 publicar de verdade.

O broker vem de --broker ou de S3_KAFKA_BOOTSTRAP. Fora de localhost, só
roda com --broker-oficial: o broker do projeto (Jetson, ou a nuvem de testes)
é compartilhado por todos os squads.
Os consumidores leem os tópicos do começo e só consideram as mensagens deste
teste (pelo alert_id e pelo correlation_id); tudo
termina em --prazo segundos.
"""

import argparse
import json
import os
import sqlite3
import sys
import time
from uuid import uuid4

from confluent_kafka import Consumer, KafkaException, Producer
from confluent_kafka.admin import AdminClient

sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "src"))

from s3.envelope import FORMATO_UUID, agora, formatar_horario  # noqa: E402
from s3.kafka_adapter import TOPICOS_COMANDOS, TOPICOS_EVENTOS  # noqa: E402

RESPOSTAS = ("ods.s3.alert.reply", "ods.s3.alert_action.reply", "ods.s3.alerts.reply")
TOPICOS_S3 = TOPICOS_EVENTOS + TOPICOS_COMANDOS + ("ods.s3.alert",) + RESPOSTAS
SILENCIO = {"log_level": 2}
ACTOR_PADRAO = "user:maria"  # supervisora nas permissões de exemplo (contratos/)
ARQUIVO_PERMISSOES = "/config/permissoes.json"  # o da imagem do S3
BANCO_S3 = "/dados/s3.sqlite3"                  # o do contêiner do S3


def clip_mais_recente(caminho: str) -> str | None:
    """
    clip_id do alerta mais recente que tem vídeo, lido do banco do S3
    (só leitura). None se o banco não existe ou nenhum alerta tem clipe.
    """

    if not os.path.exists(caminho):
        return None
    conexao = sqlite3.connect(f"file:{caminho}?mode=ro", uri=True)
    try:
        alertas = [json.loads(d) for (d,) in conexao.execute("SELECT dados FROM alertas")]
    finally:
        conexao.close()
    com_clip = [a for a in alertas if a.get("clip_id")]
    if not com_clip:
        return None
    return max(com_clip, key=lambda a: a["criado_em"])["clip_id"]


def ler_permissoes(caminho: str) -> dict | None:
    """O arquivo de permissões do S3, se existir (dentro do contêiner)."""

    try:
        with open(caminho, encoding="utf-8") as arquivo:
            return json.load(arquivo)
    except (OSError, ValueError):
        return None


def escolher_actor(permissoes: dict | None) -> str:
    """
    Um user:<id> que pode ACKNOWLEDGE e CLOSE no arquivo de permissões,
    para a verificação não ser recusada (UNAUTHORIZED_ACTOR). Com as do
    A5, user:supervisor. Sem arquivo, ou sem ninguém que possa as duas,
    o user:maria das permissões de exemplo.
    """

    if not isinstance(permissoes, dict):
        return ACTOR_PADRAO

    membros = permissoes.get("members") or {}
    acoes = permissoes.get("actions") or {}

    def usuarios(acao: str) -> list[str]:
        lista = []
        for item in acoes.get(acao) or []:
            if isinstance(item, str) and item.startswith("user:"):
                lista.append(item)
            elif isinstance(item, str):
                lista.extend(membros.get(item) or [])
        return lista

    encerram = set(usuarios("CLOSE"))
    for usuario in usuarios("ACKNOWLEDGE"):
        if usuario in encerram:
            return usuario

    return ACTOR_PADRAO


class Falhou(Exception):
    pass


def ok(texto: str) -> None:
    print(f"  ok  {texto}", flush=True)


def comando(schema: str, payload: dict) -> dict:
    return {
        "message_type": "query" if schema.endswith(".query") else "command",
        "message_id": str(uuid4()),
        "schema": schema,
        "schema_version": "1.0",
        "producer": "A5",
        "published_at": formatar_horario(agora()),
        "target": "S3",
        "payload": payload,
    }


class Verificador:
    def __init__(self, endereco: str, prazo_s: float) -> None:
        self.endereco = endereco
        self.fim = time.monotonic() + prazo_s
        self.produtor = Producer({"bootstrap.servers": endereco, **SILENCIO})
        self.leitor = Consumer({
            "bootstrap.servers": endereco,
            "group.id": f"S3-verificacao-{uuid4()}",
            # Do começo: com "latest", num broker remoto (Jetson, 06/11/2026) o
            # fim do tópico era marcado depois que o S3 já tinha publicado o
            # alerta, e a verificação o perdia. As mensagens são filtradas pelo
            # alert_id e pelo correlation_id deste teste; as antigas não contam.
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            **SILENCIO,
        })
        self.recebidas: list[tuple[str, dict]] = []
        self.enviadas = 0

    def restante(self) -> float:
        return self.fim - time.monotonic()

    def assinar(self) -> None:
        atribuido = []
        self.leitor.subscribe(
            ["ods.s3.alert", *RESPOSTAS],
            on_assign=lambda _c, particoes: atribuido.append(particoes),
        )
        # Com "latest", só publicar depois que as partições foram atribuídas.
        while not atribuido:
            if self.restante() <= 0:
                raise Falhou("o broker não atribuiu as partições a tempo")
            self.leitor.poll(0.5)

    def publicar(self, mensagem: dict) -> dict:
        erros = []
        self.produtor.produce(
            mensagem["schema"], json.dumps(mensagem).encode("utf-8"),
            on_delivery=lambda erro, _m: erro and erros.append(erro),
        )
        if self.produtor.flush(15) or erros:
            raise Falhou(f"o broker não aceitou {mensagem['schema']}: {erros or 'sem confirmação'}")
        self.enviadas += 1
        return mensagem

    def esperar(self, topico: str, condicao, o_que: str) -> dict:
        while self.restante() > 0:
            for recebido_em, dados in self.recebidas:
                if recebido_em == topico and condicao(dados):
                    return dados
            mensagem = self.leitor.poll(min(1.0, max(self.restante(), 0.1)))
            if mensagem is None or mensagem.error():
                continue
            self.recebidas.append((mensagem.topic(), json.loads(mensagem.value())))
        raise Falhou(f"não chegou {o_que} em {topico}. O S3 está ligado e lendo este broker?")

    def resposta(self, topico: str, pedido: dict) -> dict:
        return self.esperar(
            topico, lambda r: r.get("correlation_id") == pedido["message_id"],
            f"a resposta ao {pedido['schema']}",
        )["payload"]

    def fechar(self) -> None:
        self.leitor.close()


def acao(v: Verificador, alerta_id: str, action: str, esperado: str, actor: str) -> None:
    pedido = v.publicar(comando("ods.s3.alert_action.command", {
        "alert_id": alerta_id, "action": action, "actor": actor, "reason": "verificação do broker",
    }))
    payload = v.resposta("ods.s3.alert_action.reply", pedido)
    if payload.get("state") != esperado:
        raise Falhou(f"{action}: esperava {esperado}, veio {payload.get('state') or payload.get('error')}")
    ok(f"{action} de {actor}: S3 respondeu {esperado}")


def verificar(
    v: Verificador,
    aberto: bool = False,
    actor: str = ACTOR_PADRAO,
    canais: list[str] | None = None,
    clip_id: str | None = None,
) -> None:
    print("\n[1] Tópicos do S3 no broker")
    try:
        topicos = AdminClient({"bootstrap.servers": v.endereco, **SILENCIO}).list_topics(timeout=15).topics
    except KafkaException as erro:
        raise Falhou(f"o broker não respondeu: {erro}")
    faltam = [t for t in TOPICOS_S3 if t not in topicos]
    if faltam:
        raise Falhou(f"faltam {len(faltam)} tópico(s): {', '.join(faltam)}. Pedir à TRA-1 para criar")
    ok(f"os {len(TOPICOS_S3)} tópicos existem")

    v.assinar()

    print("\n[2] Criar um alerta por comando (A5 → S3)")
    if aberto:
        pedido = {
            "title": "[TESTE S3] alerta aberto",
            "message": "Alerta de teste do S3 para a aplicação reconhecer, silenciar e encerrar",
            "severity": "HIGH",
            "recipients": ["role:supervisor"],
            "channels": canais or ["SCREEN"],
        }
        if clip_id:
            pedido["clip_id"] = clip_id
    else:
        pedido = {
            "title": "[TESTE S3] verificação do broker",
            "message": "Alerta de teste do S3; é encerrado logo em seguida",
            "severity": "LOW",
            "recipients": ["role:supervisor"],
            "channels": ["SCREEN"],
        }
    criar = v.publicar(comando("ods.s3.alert.command", pedido))
    payload = v.resposta("ods.s3.alert.reply", criar)
    if payload.get("status") != "OK":
        raise Falhou(f"o S3 recusou a criação: {payload.get('error')}")
    alerta_id = payload["alert_id"]
    ok(f"S3 respondeu OK: alert_id {alerta_id}")

    alerta = v.esperar(
        "ods.s3.alert", lambda a: a["payload"].get("alert_id") == alerta_id, "o alerta criado",
    )
    ok(f"S3 publicou o alerta em ods.s3.alert (state {alerta['payload']['state']}, sequence {alerta['sequence']})")

    if aberto:
        print(f"\nAlerta aberto (CREATED): {alerta_id}")
        if clip_id:
            print(f"Com o vídeo: clip_id {alerta['payload'].get('clip_id')}")
        print("A aplicação pode reconhecer, silenciar e encerrar esse alerta pela tela.")
        return

    print("\n[3] Comandos sobre o alerta")
    acao(v, alerta_id, "ACKNOWLEDGE", "ACKNOWLEDGED", actor)
    acao(v, alerta_id, "CLOSE", "CLOSED", actor)
    v.esperar(
        "ods.s3.alert",
        lambda a: a["payload"].get("alert_id") == alerta_id and a["payload"]["state"] == "CLOSED",
        "a republicação CLOSED",
    )
    ok("S3 republicou o alerta a cada mudança, até CLOSED")

    print("\n[4] Consulta ao histórico")
    consulta = v.publicar(comando("ods.s3.alerts.query", {"severity": "LOW", "state": "CLOSED", "limit": 100}))
    payload = v.resposta("ods.s3.alerts.reply", consulta)
    if not any(a.get("alert_id") == alerta_id for a in payload.get("alerts", [])):
        raise Falhou("o alerta de teste não veio na consulta ao histórico")
    ok("o alerta de teste está no histórico, CLOSED")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__.strip().splitlines()[0])
    parser.add_argument("--broker", help="host:porta (padrão: S3_KAFKA_BOOTSTRAP)")
    parser.add_argument("--broker-oficial", action="store_true",
                        help="confirma que é para usar um broker fora de localhost")
    parser.add_argument("--prazo", type=float, default=60, help="segundos até desistir (padrão 60)")
    parser.add_argument("--actor", help="quem reconhece e encerra (padrão: um user:<id> do "
                        "arquivo de permissões do S3 que possa as duas ações; sem ele, user:maria)")
    parser.add_argument("--canais", help="com --aberto: canais do alerta, separados por vírgula "
                        "(SOUND, SCREEN, PUSH; padrão: SCREEN)")
    parser.add_argument("--clip", help="com --aberto: clip_id do alerta (um UUID, ou 'ultimo' "
                        "para o vídeo mais recente já ligado a um alerta no banco do S3)")
    parser.add_argument("--aberto", action="store_true",
                        help="cria um alerta HIGH e o deixa aberto, para a aplicação testar as ações")
    argumentos = parser.parse_args()

    endereco = argumentos.broker or os.environ.get("S3_KAFKA_BOOTSTRAP")
    if not endereco:
        parser.error("informe --broker ou defina S3_KAFKA_BOOTSTRAP")
    locais = all(item.strip().rsplit(":", 1)[0] in ("localhost", "127.0.0.1") for item in endereco.split(","))
    if not locais and not argumentos.broker_oficial:
        parser.error(
            f"{endereco} não é local. O broker do projeto é compartilhado por todos os squads: "
            "confirme que é o broker certo e rode com --broker-oficial."
        )

    canais = None
    if argumentos.canais:
        canais = [c.strip().upper() for c in argumentos.canais.split(",") if c.strip()]
        invalidos = [c for c in canais if c not in ("SOUND", "SCREEN", "PUSH")]
        if invalidos or not canais:
            parser.error(f"canais inválidos: {', '.join(invalidos) or '(vazio)'}; use SOUND, SCREEN e/ou PUSH")
        if not argumentos.aberto:
            parser.error("--canais só vale com --aberto")
    clip_id = None
    if argumentos.clip:
        if not argumentos.aberto:
            parser.error("--clip só vale com --aberto")
        if argumentos.clip.lower() == "ultimo":
            clip_id = clip_mais_recente(BANCO_S3)
            if not clip_id:
                parser.error(f"nenhum alerta com vídeo em {BANCO_S3}")
        elif FORMATO_UUID.fullmatch(argumentos.clip):
            clip_id = argumentos.clip
        else:
            parser.error(f"--clip inválido: {argumentos.clip!r}; use um UUID ou 'ultimo'")
    print(f"Verificação do S3 no broker {endereco} (até {argumentos.prazo:.0f} s)")
    actor = argumentos.actor or escolher_actor(ler_permissoes(ARQUIVO_PERMISSOES))
    if not argumentos.aberto:
        print(f"Reconhece e encerra como {actor}")
    v = Verificador(endereco, argumentos.prazo)
    try:
        verificar(v, argumentos.aberto, actor, canais, clip_id)
    except Falhou as erro:
        print(f"\nFALHOU: {erro}")
        return 1
    finally:
        v.fechar()

    print(f"\nTudo certo: o S3 recebe e publica neste broker. "
          f"Mensagens enviadas: {v.enviadas}; recebidas: {len(v.recebidas)}.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
