import csv
import json
import shutil
import statistics
import sys
import time
from collections import Counter, defaultdict
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

PASTA = Path(__file__).parent
CSV = PASTA.parents[2] / "dados" / "zap" / "zapimoveis.csv"
HTML = PASTA / "apresentacao.html"
PUBLICO = PASTA / "publico"
PORTA = 8766

FAIXAS_VENDA = [
    (0, 200_000, "Até R$ 200 mil"),
    (200_000, 400_000, "R$ 200 mil a R$ 400 mil"),
    (400_000, 600_000, "R$ 400 mil a R$ 600 mil"),
    (600_000, 900_000, "R$ 600 mil a R$ 900 mil"),
    (900_000, 1_500_000, "R$ 900 mil a R$ 1,5 milhão"),
    (1_500_000, 3_000_000, "R$ 1,5 milhão a R$ 3 milhões"),
    (3_000_000, 10**12, "Acima de R$ 3 milhões"),
]
FAIXAS_ALUGUEL = [
    (0, 1_000, "Até R$ 1 mil"),
    (1_000, 2_000, "R$ 1 mil a R$ 2 mil"),
    (2_000, 3_500, "R$ 2 mil a R$ 3,5 mil"),
    (3_500, 6_000, "R$ 3,5 mil a R$ 6 mil"),
    (6_000, 12_000, "R$ 6 mil a R$ 12 mil"),
    (12_000, 10**12, "Acima de R$ 12 mil"),
]

cache = {"assinatura": None, "dados": None}
TRAVA = __import__("threading").Lock()


AMENIDADES = {
    "AIR_CONDITIONING": "Ar-condicionado",
    "AMERICAN_KITCHEN": "Cozinha americana",
    "BACKYARD": "Quintal",
    "BALCONY": "Varanda",
    "BARBECUE_GRILL": "Churrasqueira",
    "BICYCLE_RACK": "Bicicletário",
    "CABLE_TV": "TV a cabo",
    "CINEMA": "Cinema",
    "CLOSET": "Closet",
    "CONCIERGE_24H": "Portaria 24 horas",
    "COWORKING": "Coworking",
    "DECK": "Deck",
    "DINNER_ROOM": "Sala de jantar",
    "DISABLED_ACCESS": "Acesso para cadeirante",
    "ELEVATOR": "Elevador",
    "FIREPLACE": "Lareira",
    "FURNISHED": "Mobiliado",
    "GARDEN": "Jardim",
    "GATED_COMMUNITY": "Condomínio fechado",
    "GOURMET_BALCONY": "Varanda gourmet",
    "GOURMET_KITCHEN": "Cozinha gourmet",
    "GOURMET_SPACE": "Espaço gourmet",
    "GREEN_AREA": "Área verde",
    "GYM": "Academia",
    "HEATED_POOL": "Piscina aquecida",
    "HOME_OFFICE": "Escritório",
    "INTERNET_ACCESS": "Internet",
    "INTERCOM": "Interfone",
    "KITCHEN": "Cozinha",
    "LAUNDRY": "Lavanderia",
    "PARTY_HALL": "Salão de festas",
    "PETS_ALLOWED": "Aceita animais",
    "PLAYGROUND": "Playground",
    "POOL": "Piscina",
    "PRIVATE_POOL": "Piscina privativa",
    "SAUNA": "Sauna",
    "SERVICE_AREA": "Área de serviço",
    "SPORTS_COURT": "Quadra esportiva",
    "TENNIS_COURT": "Quadra de tênis",
}


def nome_amenidade(codigo):
    codigo = codigo.strip()
    if codigo in AMENIDADES:
        return AMENIDADES[codigo]
    return codigo.replace("_", " ").capitalize()


def numero(valor):
    if valor is None:
        return None
    texto = str(valor).strip().replace(",", ".")
    if not texto:
        return None
    try:
        valor = float(texto)
    except ValueError:
        return None
    if valor <= 0:
        return None
    return valor


def resumo(valores):
    if not valores:
        return None
    ordenados = sorted(valores)
    quantidade = len(ordenados)

    def ponto(fracao):
        indice = min(quantidade - 1, max(0, round((quantidade - 1) * fracao)))
        return ordenados[indice]

    return {
        "n": quantidade,
        "min": ordenados[0],
        "p25": ponto(0.25),
        "mediana": ponto(0.5),
        "media": statistics.fmean(ordenados),
        "p75": ponto(0.75),
        "max": ordenados[-1],
    }


def faixas(valores, cortes):
    contagem = Counter()
    for valor in valores:
        for inicio, fim, nome in cortes:
            if inicio <= valor < fim:
                contagem[nome] += 1
                break
    return [{"nome": nome, "total": contagem[nome]} for _, _, nome in cortes]


def faixa_comodo(valor):
    if valor is None:
        return "Não informado"
    inteiro = int(valor)
    if inteiro >= 5:
        return "5 ou mais"
    return str(inteiro)


def top(contador, limite):
    return [{"nome": nome or "Sem nome", "total": total} for nome, total in contador.most_common(limite)]


def bloco(precos, areas, metros, iptus, condominios, cortes):
    return {
        "preco": resumo(precos),
        "area": resumo(areas),
        "m2": resumo(metros),
        "iptu": resumo(iptus),
        "condominio": resumo(condominios),
        "faixas": faixas(precos, cortes),
    }


def calcular():
    transacao = Counter()
    anuncio = Counter()
    tipo = Counter()
    estado = Counter()
    cidade = Counter()
    anunciante = Counter()
    quartos = Counter()
    suites = Counter()
    banheiros = Counter()
    vagas = Counter()
    amenidade = Counter()
    bairro = Counter()
    cidades_estado = defaultdict(Counter)
    grupos = {
        "Venda": {"preco": [], "area": [], "m2": [], "iptu": [], "condominio": []},
        "Aluguel": {"preco": [], "area": [], "m2": [], "iptu": [], "condominio": []},
    }
    linhas = 0
    with CSV.open(encoding="utf-8-sig", newline="") as arquivo:
        leitor = csv.DictReader(arquivo)
        for linha in leitor:
            linhas += 1
            negocio = (linha.get("Transação") or "").strip() or "Sem transação"
            transacao[negocio] += 1
            anuncio[(linha.get("Tipo de anúncio") or "").strip() or "Sem tipo"] += 1
            tipo[(linha.get("Tipo do imóvel") or "").strip() or "Sem tipo"] += 1
            nome_estado = (linha.get("Estado") or "").strip() or "Sem estado"
            nome_cidade = (linha.get("Cidade") or "").strip() or "Sem cidade"
            estado[nome_estado] += 1
            cidade[nome_cidade] += 1
            cidades_estado[nome_estado][nome_cidade] += 1
            anunciante[(linha.get("Anunciante") or "").strip() or "Não informado"] += 1
            bairro[(linha.get("Bairro") or "").strip() or "Não informado"] += 1
            quartos[faixa_comodo(numero(linha.get("Quartos")))] += 1
            suites[faixa_comodo(numero(linha.get("Suítes")))] += 1
            banheiros[faixa_comodo(numero(linha.get("Banheiros")))] += 1
            vagas[faixa_comodo(numero(linha.get("Vagas")))] += 1
            for item in (linha.get("Amenidades") or "").split(","):
                item = item.strip()
                if item:
                    amenidade[nome_amenidade(item)] += 1
            grupo = grupos.get(negocio)
            if grupo is None:
                continue
            preco = numero(linha.get("Preço"))
            area = numero(linha.get("Área"))
            metro = numero(linha.get("M2"))
            if preco:
                grupo["preco"].append(preco)
            if area:
                grupo["area"].append(area)
            if metro:
                grupo["m2"].append(metro)
            iptu = numero(linha.get("IPTU"))
            condominio = numero(linha.get("Condomínio"))
            if iptu:
                grupo["iptu"].append(iptu)
            if condominio:
                grupo["condominio"].append(condominio)
    por_estado = []
    for nome, total in estado.most_common():
        por_estado.append({
            "nome": nome,
            "total": total,
            "cidades": top(cidades_estado[nome], 8),
        })
    return {
        "hora": time.strftime("%H:%M:%S"),
        "linhas": linhas,
        "transacao": top(transacao, 10),
        "anuncio": top(anuncio, 10),
        "tipo": top(tipo, 12),
        "estado": por_estado,
        "cidade": top(cidade, 15),
        "anunciante": top(anunciante, 15),
        "quartos": top(quartos, 8),
        "suites": top(suites, 8),
        "banheiros": top(banheiros, 8),
        "vagas": top(vagas, 8),
        "bairro": top(Counter({nome: total for nome, total in bairro.items() if nome != "Não informado"}), 12),
        "amenidade": top(amenidade, 12),
        "venda": bloco(grupos["Venda"]["preco"], grupos["Venda"]["area"], grupos["Venda"]["m2"], grupos["Venda"]["iptu"], grupos["Venda"]["condominio"], FAIXAS_VENDA),
        "aluguel": bloco(grupos["Aluguel"]["preco"], grupos["Aluguel"]["area"], grupos["Aluguel"]["m2"], grupos["Aluguel"]["iptu"], grupos["Aluguel"]["condominio"], FAIXAS_ALUGUEL),
    }


def dados():
    if not CSV.exists():
        return {"hora": time.strftime("%H:%M:%S"), "linhas": 0}
    assinatura = (CSV.stat().st_mtime, CSV.stat().st_size)
    with TRAVA:
        if cache["assinatura"] == assinatura and cache["dados"] is not None:
            return cache["dados"]
    calculado = calcular()
    with TRAVA:
        cache["assinatura"] = assinatura
        cache["dados"] = calculado
    return calculado


class Pedido(BaseHTTPRequestHandler):
    def log_message(self, formato, *args):
        return

    def _enviar(self, codigo, corpo, tipo):
        conteudo = corpo if isinstance(corpo, bytes) else corpo.encode("utf-8")
        self.send_response(codigo)
        self.send_header("Content-Type", tipo)
        self.send_header("Content-Length", str(len(conteudo)))
        self.send_header("Cache-Control", "no-store")
        self.end_headers()
        self.wfile.write(conteudo)

    def do_GET(self):
        if self.path.startswith("/dados"):
            self._enviar(200, json.dumps(dados(), ensure_ascii=False), "application/json; charset=utf-8")
            return
        if self.path.split("?", 1)[0] in ("/", "/apresentacao.html"):
            if not HTML.exists():
                self._enviar(404, "Página não encontrada", "text/plain; charset=utf-8")
                return
            self._enviar(200, HTML.read_text(encoding="utf-8"), "text/html; charset=utf-8")
            return
        self._enviar(404, "Não encontrado", "text/plain; charset=utf-8")


def publicar():
    PUBLICO.mkdir(exist_ok=True)
    conteudo = dados()
    (PUBLICO / "dados.json").write_text(json.dumps(conteudo, ensure_ascii=False), encoding="utf-8")
    shutil.copyfile(HTML, PUBLICO / "index.html")
    print(f"Site público em {PUBLICO} com {conteudo.get('linhas', 0)} imóveis.", flush=True)


if __name__ == "__main__":
    if "--publicar" in sys.argv:
        publicar()
    else:
        servidor = ThreadingHTTPServer(("127.0.0.1", PORTA), Pedido)
        print(f"Apresentação em http://127.0.0.1:{PORTA}", flush=True)
        servidor.serve_forever()
