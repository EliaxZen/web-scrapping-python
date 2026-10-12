import json
import re
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

PASTA = Path(__file__).parent
DADOS = PASTA.parents[2] / "dados" / "zap"
CSV = DADOS / "zapimoveis.csv"
LOG_LOCAL = DADOS / "coleta.log"
TERMINAIS = Path(
    r"C:\Users\Administrator\.cursor\projects"
    r"\c-Users-Administrator-Documents-GitHub-web-scrapping-python\terminals"
)
ESTADOS = [
    "Distrito Federal", "Acre", "Alagoas", "Amapá", "Amazonas", "Bahia", "Ceará",
    "Espírito Santo", "Goiás", "Maranhão", "Mato Grosso", "Mato Grosso do Sul",
    "Minas Gerais", "Pará", "Paraíba", "Paraná", "Pernambuco", "Piauí",
    "Rio de Janeiro", "Rio Grande do Norte", "Rio Grande do Sul", "Rondônia",
    "Roraima", "Santa Catarina", "São Paulo", "Sergipe", "Tocantins",
]
LINHA = re.compile(r"^\[(\d{2}:\d{2}:\d{2})\] (.+?) - (.*)$")
PAGINA = re.compile(r"Página (\d+) de (\d+): li (\d+) anúncios, (\d+) novos")
TOTAL = re.compile(r"Total salvo: (\d+)")
JA_TEM = re.compile(r"já tem (\d+) anúncios")
LISTA = re.compile(r"O Zap lista (\d+)")

estado = {
    "hora": "",
    "contexto": "preparando a coleta",
    "mensagem": "Aguardando o primeiro log.",
    "estado": "",
    "situacao": "",
    "detalhe": "",
    "ritmo": "rápido",
    "salvos": 0,
    "listados": 0,
    "pagina": 0,
    "paginas": 0,
    "novos": 0,
    "lidos": 0,
    "erros": 0,
    "novos_total": 0,
    "repetidos_total": 0,
    "paginas_lidas": 0,
    "tipo": "info",
    "rodando": False,
    "origem": "",
    "eventos": [],
    "serie": [],
    "paginas_recentes": [],
}


def origem_do_log():
    if LOG_LOCAL.exists() and LOG_LOCAL.stat().st_size > 0:
        idade = time.time() - LOG_LOCAL.stat().st_mtime
        if idade < 30:
            return LOG_LOCAL
    if not TERMINAIS.exists():
        return LOG_LOCAL if LOG_LOCAL.exists() else None
    escolhido = None
    melhor = -1
    for caminho in TERMINAIS.glob("*.txt"):
        try:
            cabeca = caminho.read_text(encoding="utf-8", errors="replace")[:1500]
        except OSError:
            continue
        if "zap_moveis_scrapping.py" not in cabeca:
            continue
        modificado = caminho.stat().st_mtime
        if "status: running" in cabeca and modificado > melhor:
            escolhido = caminho
            melhor = modificado
    if escolhido:
        return escolhido
    return LOG_LOCAL if LOG_LOCAL.exists() else None


class Leitor:
    def __init__(self):
        self.caminho = None
        self.pos = 0
        self.csv_pos = 0
        self.csv_linhas = 0

    def csv(self):
        if not CSV.exists():
            return 0
        tamanho = CSV.stat().st_size
        if tamanho < self.csv_pos:
            self.csv_pos = 0
            self.csv_linhas = 0
        if tamanho == self.csv_pos:
            return max(0, self.csv_linhas - 1)
        with CSV.open("rb") as arquivo:
            arquivo.seek(self.csv_pos)
            bloco = arquivo.read()
            self.csv_pos = arquivo.tell()
        self.csv_linhas += bloco.count(b"\n")
        return max(0, self.csv_linhas - 1)

    def puxar(self):
        caminho = origem_do_log()
        estado["rodando"] = False
        if caminho is None:
            estado["salvos"] = self.csv()
            return
        if caminho != self.caminho:
            self.caminho = caminho
            self.pos = 0
        estado["origem"] = caminho.name
        try:
            with caminho.open(encoding="utf-8", errors="replace") as arquivo:
                arquivo.seek(self.pos)
                texto = arquivo.read()
                self.pos = arquivo.tell()
        except OSError:
            estado["salvos"] = self.csv()
            return
        if caminho.suffix == ".txt":
            try:
                cabeca = caminho.read_text(encoding="utf-8", errors="replace")[:800]
                estado["rodando"] = "status: running" in cabeca
            except OSError:
                estado["rodando"] = False
        else:
            estado["rodando"] = time.time() - caminho.stat().st_mtime < 20
        for bruta in texto.splitlines():
            self.consumir(bruta)
        salvos_csv = self.csv()
        if salvos_csv > estado["salvos"]:
            estado["salvos"] = salvos_csv

    def consumir(self, bruta):
        achado = LINHA.match(bruta.strip())
        if not achado:
            return
        hora, contexto, mensagem = achado.groups()
        estado["hora"] = hora
        estado["contexto"] = contexto
        estado["mensagem"] = mensagem
        partes = [parte.strip() for parte in contexto.split("|")]
        if partes and partes[0] in ESTADOS:
            estado["estado"] = partes[0]
        if len(partes) > 1:
            estado["situacao"] = partes[1]
        estado["detalhe"] = partes[2] if len(partes) > 2 else ""
        if "Ritmo rápido" in mensagem or "ritmo rápido" in mensagem:
            estado["ritmo"] = "rápido"
        elif "cuidadoso" in mensagem or "cuidado" in mensagem:
            estado["ritmo"] = "cuidado"
        total = TOTAL.search(mensagem)
        if total:
            estado["salvos"] = max(estado["salvos"], int(total.group(1)))
        ja = JA_TEM.search(mensagem)
        if ja:
            estado["salvos"] = max(estado["salvos"], int(ja.group(1)))
        lista = LISTA.search(mensagem)
        if lista:
            estado["listados"] = int(lista.group(1))
        pagina = PAGINA.search(mensagem)
        tipo = "info"
        if pagina:
            tipo = "pagina"
            estado["pagina"] = int(pagina.group(1))
            estado["paginas"] = int(pagina.group(2))
            estado["lidos"] = int(pagina.group(3))
            estado["novos"] = int(pagina.group(4))
            estado["novos_total"] += estado["novos"]
            estado["repetidos_total"] += max(0, estado["lidos"] - estado["novos"])
            estado["paginas_lidas"] += 1
            estado["paginas_recentes"].append({
                "pagina": estado["pagina"],
                "novos": estado["novos"],
                "lidos": estado["lidos"],
            })
            estado["paginas_recentes"] = estado["paginas_recentes"][-36:]
        elif "divido" in mensagem:
            tipo = "corte"
        elif any(termo in mensagem for termo in ("falhou", "HTTP", "Bloqueio", "Erro ao", "erro inesperado")):
            tipo = "erro"
            estado["erros"] += 1
        elif "Começando o download" in mensagem:
            tipo = "baixa"
        estado["tipo"] = tipo
        evento = {"hora": hora, "contexto": contexto, "mensagem": mensagem, "tipo": tipo}
        estado["eventos"].append(evento)
        estado["eventos"] = estado["eventos"][-50:]
        if not estado["serie"] or estado["serie"][-1]["salvos"] != estado["salvos"] or pagina:
            estado["serie"].append({
                "hora": hora,
                "salvos": estado["salvos"],
                "novos": estado["novos_total"],
                "paginas": estado["paginas_lidas"],
            })
            estado["serie"] = estado["serie"][-80:]


LEITOR = Leitor()


class Painel(BaseHTTPRequestHandler):
    def log_message(self, formato, *args):
        return

    def do_GET(self):
        if self.path.startswith("/eventos"):
            self.send_response(200)
            self.send_header("Content-Type", "text/event-stream; charset=utf-8")
            self.send_header("Cache-Control", "no-cache")
            self.end_headers()
            try:
                while True:
                    LEITOR.puxar()
                    bloco = "data: " + json.dumps(estado, ensure_ascii=False) + "\n\n"
                    self.wfile.write(bloco.encode("utf-8"))
                    self.wfile.flush()
                    time.sleep(0.8)
            except (BrokenPipeError, ConnectionAbortedError, ConnectionResetError, OSError):
                return
            return
        if self.path not in ("/", "/index.html"):
            self.send_error(404)
            return
        html = (PASTA / "painel.html").read_bytes()
        self.send_response(200)
        self.send_header("Content-Type", "text/html; charset=utf-8")
        self.send_header("Content-Length", str(len(html)))
        self.end_headers()
        self.wfile.write(html)


if __name__ == "__main__":
    servidor = ThreadingHTTPServer(("127.0.0.1", 8765), Painel)
    print("Painel em http://127.0.0.1:8765", flush=True)
    servidor.serve_forever()
