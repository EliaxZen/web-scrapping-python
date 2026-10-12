import csv
import functools
import json
import random
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

if hasattr(sys.stdout, "reconfigure"):
    sys.stdout.reconfigure(encoding="utf-8", errors="replace")
if hasattr(sys.stderr, "reconfigure"):
    sys.stderr.reconfigure(encoding="utf-8", errors="replace")

print = functools.partial(print, flush=True)

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

PASTA = Path(__file__).parent
DADOS = PASTA.parents[2] / "dados" / "zap"
ARQUIVO_CSV = DADOS / "zapimoveis.csv"
ARQUIVO_XLSX = DADOS / "zapimoveis.xlsx"
ARQUIVO_FAIXAS = DADOS / "zap_faixas.json"

LIMITE_POR_BUSCA = 1500
TAMANHO_PAGINA = 24
PRECO_TETO = 100_000_000
RITMO_RAPIDO = (0.2, 0.5)
PAUSA_MIN = RITMO_RAPIDO[0]
PAUSA_MAX = RITMO_RAPIDO[1]
MODO = "rápido"
ACERTOS_SEGUIDOS = 0
BLOQUEIOS_SEGUIDOS = 0
PEDIDOS_DESDE_A_PAUSA = 0
PEDIDOS_ATE_PAUSA_LONGA = random.randint(8, 14)
TRAVA = threading.Lock()
FAIXAS = {}
SESSAO_EXTRA = None
PROXIES = []
INDICE_PROXY = 0
ARQUIVO_PROXIES = PASTA / "proxies.txt"

NEGOCIOS = {"SALE": "Venda", "RENTAL": "Aluguel"}
TIPOS_ANUNCIO = {"USED": "Usado", "DEVELOPMENT": "Lançamento"}
ESTADOS = [
    "Distrito Federal",
    "Acre",
    "Alagoas",
    "Amapá",
    "Amazonas",
    "Bahia",
    "Ceará",
    "Espírito Santo",
    "Goiás",
    "Maranhão",
    "Mato Grosso",
    "Mato Grosso do Sul",
    "Minas Gerais",
    "Pará",
    "Paraíba",
    "Paraná",
    "Pernambuco",
    "Piauí",
    "Rio de Janeiro",
    "Rio Grande do Norte",
    "Rio Grande do Sul",
    "Rondônia",
    "Roraima",
    "Santa Catarina",
    "São Paulo",
    "Sergipe",
    "Tocantins",
]
TIPOS_IMOVEL = {
    "APARTMENT": "Apartamento",
    "HOME": "Casa",
    "RESIDENTIAL_ALLOTMENT_LAND": "Terreno / Lote",
    "COMMERCIAL_ALLOTMENT_LAND": "Terreno comercial",
    "ALLOTMENT_LAND": "Terreno / Lote",
    "BUSINESS": "Ponto comercial",
    "OFFICE": "Sala comercial",
    "FARM": "Fazenda / Sítio / Chácara",
    "HOTEL": "Hotel / Motel / Pousada",
    "SHED_DEPOSIT_WAREHOUSE": "Galpão / Depósito / Armazém",
    "BUILDING": "Prédio",
    "COMMERCIAL_BUILDING": "Prédio",
    "PARKING_SPACE": "Garagem",
    "FLOOR": "Andar / Laje",
    "CONDOMINIUM": "Casa de condomínio",
    "PENTHOUSE": "Cobertura",
    "FLAT": "Flat",
    "LOFT": "Loft",
    "KITNET": "Kitnet",
    "STUDIO": "Studio",
    "VILLAGE_HOUSE": "Casa de vila",
    "TWO_STORY_HOUSE": "Sobrado",
    "COMMERCIAL_PROPERTY": "Casa comercial",
}
COLUNAS = [
    "Id",
    "Transação",
    "Tipo de anúncio",
    "Tipo do imóvel",
    "Título",
    "Subtítulo",
    "Link",
    "Preço",
    "IPTU",
    "Condomínio",
    "Área",
    "Quartos",
    "Suítes",
    "Banheiros",
    "Vagas",
    "Andar",
    "M2",
    "Bairro",
    "Rua",
    "Número",
    "CEP",
    "Cidade",
    "Estado",
    "Latitude",
    "Longitude",
    "Anunciante",
    "CRECI",
    "WhatsApp",
    "Aceita permuta",
    "Vídeo",
    "Nome do condomínio",
    "Amenidades",
    "Descrição",
]
CAMPOS_BUSCA = (
    "search(totalCount,result(listings("
    "listing(id,usableAreas,totalAreas,bathrooms,bedrooms,parkingSpaces,suites,"
    "unitTypes,unitSubTypes,amenities,pricingInfos,address,whatsappNumber,"
    "condominiumName,unitFloor),"
    "account(id,name,licenseNumber))))"
)
API = "https://glue-api.zapimoveis.com.br/v2/listings"
API_LOCAIS = "https://glue-api.zapimoveis.com.br/v3/locations"
SITE = "https://www.zapimoveis.com.br/"
CACHE_BAIRROS = {}
MAX_PREFIXOS_POR_CIDADE = 30
MAX_PAGINAS_LOCAL = 3
CONTEXTO = "preparando a coleta"
MOTIVOS_HTTP = {
    403: "o Zap bloqueou o acesso",
    429: "o Zap limitou a quantidade de consultas",
    500: "erro interno no Zap",
    502: "o Zap está instável",
    503: "o Zap está instável",
}


def situacao(negocio, tipo_anuncio):
    return f"{NEGOCIOS.get(negocio, negocio)} / {TIPOS_ANUNCIO.get(tipo_anuncio, tipo_anuncio)}"


def definir_contexto(estado, negocio, tipo_anuncio, detalhe=""):
    global CONTEXTO
    texto = f"{estado} | {situacao(negocio, tipo_anuncio)}"
    if detalhe:
        texto += f" | {detalhe}"
    CONTEXTO = texto


def log(mensagem):
    linha = f"[{time.strftime('%H:%M:%S')}] {CONTEXTO} - {mensagem}"
    print(linha)
    try:
        with (DADOS / "coleta.log").open("a", encoding="utf-8") as arquivo:
            arquivo.write(linha + "\n")
    except OSError:
        pass


def reais(valor):
    return f"R$ {int(valor):,}".replace(",", ".")


def descrever_erro(erro):
    if isinstance(erro, requests.Timeout):
        return f"o Zap demorou demais para responder ({erro})"
    if isinstance(erro, requests.ConnectionError):
        return f"a conexão caiu ({erro})"
    return f"{type(erro).__name__}: {erro}"


def carregar_proxies():
    global PROXIES
    if not ARQUIVO_PROXIES.exists():
        PROXIES = []
        return 0
    linhas = []
    for linha in ARQUIVO_PROXIES.read_text(encoding="utf-8").splitlines():
        linha = linha.strip()
        if linha and not linha.startswith("#"):
            linhas.append(linha)
    PROXIES = linhas
    return len(PROXIES)


def proxy_da_vez():
    global INDICE_PROXY
    if not PROXIES:
        return None
    with TRAVA:
        endereco = PROXIES[INDICE_PROXY % len(PROXIES)]
        INDICE_PROXY += 1
    return {"http": endereco, "https": endereco}


def criar_sessao():
    sessao = requests.Session()
    repetir = Retry(
        total=3,
        connect=3,
        read=3,
        backoff_factor=1,
        status_forcelist=(502, 503, 504),
        allowed_methods=frozenset(["GET"]),
        respect_retry_after_header=True,
    )
    adaptador = HTTPAdapter(max_retries=repetir)
    sessao.mount("https://", adaptador)
    sessao.mount("http://", adaptador)
    sessao.headers.update({
        "User-Agent": (
            "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
            "AppleWebKit/537.36 (KHTML, like Gecko) "
            "Chrome/131.0.0.0 Safari/537.36"
        ),
        "Accept": "application/json, text/plain, */*",
        "Accept-Language": "pt-BR,pt;q=0.9,en-US;q=0.8,en;q=0.7",
        "Origin": "https://www.zapimoveis.com.br",
        "Referer": "https://www.zapimoveis.com.br/venda/imoveis/df+brasilia/",
        "x-domain": "www.zapimoveis.com.br",
        "sec-ch-ua": '"Google Chrome";v="131", "Chromium";v="131", "Not_A Brand";v="24"',
        "sec-ch-ua-mobile": "?0",
        "sec-ch-ua-platform": '"Windows"',
        "sec-fetch-dest": "empty",
        "sec-fetch-mode": "cors",
        "sec-fetch-site": "same-site",
    })
    try:
        sessao.get(SITE, timeout=30, headers={"Accept": "text/html,application/xhtml+xml"}, proxies=proxy_da_vez())
    except requests.RequestException as erro:
        log(f"Não consegui abrir a página inicial do Zap. {descrever_erro(erro)}")
    return sessao


def pausa():
    global PEDIDOS_DESDE_A_PAUSA, PEDIDOS_ATE_PAUSA_LONGA
    with TRAVA:
        espera_curta = random.uniform(PAUSA_MIN, PAUSA_MAX)
        espera_longa = None
        if MODO == "cuidado":
            PEDIDOS_DESDE_A_PAUSA += 1
            if PEDIDOS_DESDE_A_PAUSA >= PEDIDOS_ATE_PAUSA_LONGA:
                espera_longa = random.uniform(8, 18)
                PEDIDOS_DESDE_A_PAUSA = 0
                PEDIDOS_ATE_PAUSA_LONGA = random.randint(8, 14)
    time.sleep(espera_curta)
    if espera_longa is None:
        return
    log(f"Ritmo cuidadoso. Pausa de {espera_longa:.0f}s para o Zap parar de bloquear.")
    time.sleep(espera_longa)


def registrar_acerto():
    global ACERTOS_SEGUIDOS, BLOQUEIOS_SEGUIDOS, PAUSA_MIN, PAUSA_MAX, MODO
    with TRAVA:
        ACERTOS_SEGUIDOS += 1
        BLOQUEIOS_SEGUIDOS = 0
        if MODO == "rápido":
            return
        if ACERTOS_SEGUIDOS < 12:
            return
        ACERTOS_SEGUIDOS = 0
        PAUSA_MIN = max(RITMO_RAPIDO[0], round(PAUSA_MIN * 0.6, 2))
        PAUSA_MAX = max(RITMO_RAPIDO[1], round(PAUSA_MAX * 0.6, 2))
        voltou = PAUSA_MAX <= RITMO_RAPIDO[1]
        if voltou:
            MODO = "rápido"
            PAUSA_MIN, PAUSA_MAX = RITMO_RAPIDO
        pausa_min = PAUSA_MIN
        pausa_max = PAUSA_MAX
    if voltou:
        log("O Zap voltou a responder. Ritmo rápido de novo, cerca de 0,2 a 0,5s entre consultas.")
        return
    log(f"O Zap voltou a responder. Acelerando: espera de {pausa_min:.1f} a {pausa_max:.1f}s.")


def registrar_bloqueio(codigo):
    global ACERTOS_SEGUIDOS, BLOQUEIOS_SEGUIDOS, PAUSA_MIN, PAUSA_MAX, MODO
    with TRAVA:
        if codigo not in (403, 429):
            return
        ACERTOS_SEGUIDOS = 0
        BLOQUEIOS_SEGUIDOS += 1
        if BLOQUEIOS_SEGUIDOS < 2:
            isolado = True
            entrou = False
        else:
            isolado = False
            entrou = MODO != "cuidado"
            MODO = "cuidado"
            PAUSA_MIN = min(6, PAUSA_MIN + 0.7)
            PAUSA_MAX = min(12, PAUSA_MAX + 1.2)
        pausa_min = PAUSA_MIN
        pausa_max = PAUSA_MAX
    if isolado:
        log("Bloqueio isolado. Mantenho o ritmo rápido e só espero esta tentativa.")
        return
    if entrou:
        log(f"Bloqueios seguidos. Ritmo cuidadoso: uma consulta por vez, espera de {pausa_min:.1f} a {pausa_max:.1f}s.")
        return
    log(f"Ainda há bloqueio. Aumentei a espera para {pausa_min:.1f} a {pausa_max:.1f}s.")


def primeiro(valores):
    if isinstance(valores, list) and valores:
        valor = valores[0]
        return None if valor in ("", None) else valor
    return None


def numero(valor):
    if valor in (None, ""):
        return None
    try:
        return int(float(valor))
    except (TypeError, ValueError):
        return None


def nome_tipo(listing):
    codigo = primeiro(listing.get("unitTypes")) or primeiro(listing.get("unitSubTypes"))
    if not codigo:
        return None
    return TIPOS_IMOVEL.get(codigo, str(codigo).replace("_", " ").title())


def precos(listing, negocio):
    infos = listing.get("pricingInfos") or []
    info = next((item for item in infos if item.get("businessType") == negocio), None)
    if info is None and infos:
        info = infos[0]
    if not info:
        return None, None, None
    iptu = info.get("yearlyIptu")
    if iptu in (None, ""):
        iptu = info.get("iptu")
    return numero(info.get("price")), numero(iptu), numero(info.get("monthlyCondoFee"))


def renovar_sessao(sessao):
    try:
        sessao.cookies.clear()
        sessao.get(SITE, timeout=30, headers={"Accept": "text/html,application/xhtml+xml"}, proxies=proxy_da_vez())
    except requests.RequestException as erro:
        log(f"Não renovei a sessão do navegador. {descrever_erro(erro)}")


def consultar(sessao, url, params):
    ultimo_erro = None
    for tentativa in range(8):
        pausa()
        try:
            proxies = proxy_da_vez()
            if proxies:
                sessao.cookies.clear()
            resposta = sessao.get(url, params=params, timeout=40, proxies=proxies)
            if resposta.status_code == 404:
                return None
            if resposta.status_code in (403, 429, 500, 502, 503):
                registrar_bloqueio(resposta.status_code)
                espera = min(90, 8 * (2 ** tentativa))
                motivo = MOTIVOS_HTTP.get(resposta.status_code, "resposta inesperada do Zap")
                log(
                    f"Tentativa {tentativa + 1} de 8 falhou: HTTP {resposta.status_code}, {motivo}. "
                    f"Vou esperar {espera}s e tentar de novo. Ritmo atual: {MODO}."
                )
                time.sleep(espera + random.uniform(0, 3))
                if resposta.status_code in (403, 429):
                    renovar_sessao(sessao)
                ultimo_erro = requests.HTTPError(f"HTTP {resposta.status_code}")
                continue
            resposta.raise_for_status()
            registrar_acerto()
            return resposta.json()
        except (requests.ConnectionError, requests.Timeout) as erro:
            ultimo_erro = erro
            espera = min(90, 8 * (2 ** tentativa))
            log(f"Tentativa {tentativa + 1} de 8 falhou: {descrever_erro(erro)}. Nova tentativa em {espera}s.")
            time.sleep(espera)
            renovar_sessao(sessao)
        except (requests.RequestException, ValueError) as erro:
            ultimo_erro = erro
            espera = min(90, 8 * (2 ** tentativa))
            log(f"Tentativa {tentativa + 1} de 8 falhou: {descrever_erro(erro)}. Nova tentativa em {espera}s.")
            time.sleep(espera)
    log(f"Desisti desta consulta depois de 8 tentativas. Último erro: {descrever_erro(ultimo_erro) if ultimo_erro else 'desconhecido'}.")
    return None


def contar(sessao, params):
    dados = consultar(sessao, API, {**params, "size": 1, "from": 0, "includeFields": "search(totalCount)"})
    if not dados or "search" not in dados:
        return None
    return int((dados.get("search") or {}).get("totalCount") or 0)


def buscar_pagina(sessao, params, inicio, tamanho):
    dados = consultar(
        sessao,
        API,
        {**params, "from": inicio, "size": tamanho, "includeFields": CAMPOS_BUSCA},
    )
    if not dados or "search" not in dados:
        return None
    return ((dados.get("search") or {}).get("result") or {}).get("listings") or []


def link_do_anuncio(anuncio_id):
    return f"https://www.zapimoveis.com.br/imovel/id-{anuncio_id}/"


def montar_linha(item, transacao, tipo_anuncio):
    listing = item.get("listing") or {}
    account = item.get("account") or {}
    endereco = listing.get("address") or {}
    ponto = endereco.get("point") or {}
    preco, iptu, condominio = precos(listing, transacao)
    area = numero(primeiro(listing.get("usableAreas")) or primeiro(listing.get("totalAreas")))
    rua = endereco.get("street") or None
    bairro = endereco.get("neighborhood") or None
    cidade = endereco.get("city") or None
    subtitulo = ", ".join(parte for parte in (bairro, cidade) if parte) or None
    amenidades = listing.get("amenities") or []
    linha = {
        "Id": listing.get("id"),
        "Transação": NEGOCIOS.get(transacao, transacao),
        "Tipo de anúncio": TIPOS_ANUNCIO.get(tipo_anuncio, tipo_anuncio),
        "Tipo do imóvel": nome_tipo(listing),
        "Título": rua or bairro,
        "Subtítulo": subtitulo,
        "Link": link_do_anuncio(listing.get("id")) if listing.get("id") else None,
        "Preço": preco,
        "IPTU": iptu,
        "Condomínio": condominio,
        "Área": area,
        "Quartos": numero(primeiro(listing.get("bedrooms"))),
        "Suítes": numero(primeiro(listing.get("suites"))),
        "Banheiros": numero(primeiro(listing.get("bathrooms"))),
        "Vagas": numero(primeiro(listing.get("parkingSpaces"))),
        "Andar": numero(listing.get("unitFloor")),
        "M2": round(preco / area, 2) if preco and area else None,
        "Bairro": bairro,
        "Rua": rua,
        "Número": endereco.get("streetNumber") or None,
        "CEP": endereco.get("zipCode") or None,
        "Cidade": cidade,
        "Estado": endereco.get("state") or None,
        "Latitude": ponto.get("lat"),
        "Longitude": ponto.get("lon"),
        "Anunciante": account.get("name") or None,
        "CRECI": account.get("licenseNumber") or None,
        "WhatsApp": listing.get("whatsappNumber") or None,
        "Aceita permuta": None,
        "Vídeo": None,
        "Nome do condomínio": listing.get("condominiumName") or None,
        "Amenidades": ", ".join(amenidades) if amenidades else None,
        "Descrição": None,
    }
    return linha


class Gravador:
    def __init__(self, caminho):
        self.caminho = caminho
        self.ids = set()
        existe = caminho.exists() and caminho.stat().st_size > 0
        if existe:
            with caminho.open(encoding="utf-8-sig", newline="") as arquivo:
                linhas = list(csv.DictReader(arquivo))
            alterou = False
            for linha in linhas:
                if linha.get("Id") and not linha.get("Link"):
                    linha["Link"] = link_do_anuncio(linha["Id"])
                    alterou = True
            if alterou:
                with caminho.open("w", encoding="utf-8-sig", newline="") as arquivo:
                    writer = csv.DictWriter(arquivo, fieldnames=COLUNAS, extrasaction="ignore")
                    writer.writeheader()
                    writer.writerows(linhas)
            for linha in linhas:
                if linha.get("Id"):
                    self.ids.add(linha["Id"])
        self.arquivo = caminho.open("a", encoding="utf-8-sig", newline="")
        self.writer = csv.DictWriter(self.arquivo, fieldnames=COLUNAS, extrasaction="ignore")
        if not existe:
            self.writer.writeheader()
        self.novos = 0

    def adicionar(self, linha):
        anuncio_id = str(linha.get("Id") or "")
        if not anuncio_id or anuncio_id in self.ids:
            return False
        try:
            self.writer.writerow({coluna: "" if linha.get(coluna) is None else linha.get(coluna) for coluna in COLUNAS})
            self.ids.add(anuncio_id)
            self.novos += 1
            if self.novos % 20 == 0:
                self.arquivo.flush()
            return True
        except OSError as erro:
            log(f"Não gravei o anúncio {anuncio_id} no CSV. {descrever_erro(erro)}")
            return False

    def fechar(self):
        arquivo = getattr(self, "arquivo", None)
        if arquivo is None or arquivo.closed:
            return
        arquivo.flush()
        arquivo.close()


def chave_faixa(params):
    partes = [
        params.get("addressState") or "",
        params.get("business") or "",
        params.get("listingType") or "",
        str(params.get("priceMin", "")),
        str(params.get("priceMax", "")),
        params.get("addressCity") or "",
        params.get("addressNeighborhood") or "",
    ]
    return "|".join(partes)


def carregar_faixas():
    global FAIXAS
    if not ARQUIVO_FAIXAS.exists():
        FAIXAS = {}
        return 0
    try:
        conteudo = json.loads(ARQUIVO_FAIXAS.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        FAIXAS = {}
        return 0
    FAIXAS = conteudo if isinstance(conteudo, dict) else {}
    return len(FAIXAS)


def marcar_faixa(params, total):
    FAIXAS[chave_faixa(params)] = {"total": int(total)}
    try:
        temporario = ARQUIVO_FAIXAS.with_suffix(".json.tmp")
        temporario.write_text(json.dumps(FAIXAS, ensure_ascii=False), encoding="utf-8")
        temporario.replace(ARQUIVO_FAIXAS)
    except OSError as erro:
        log(f"Não gravei o ponto de retomada. {descrever_erro(erro)}")


def faixa_coberta(params, total):
    registro = FAIXAS.get(chave_faixa(params))
    if not isinstance(registro, dict):
        return False
    return int(registro.get("total") or 0) >= int(total)


def aplicar_pagina(anuncios, gravador, params, pagina, paginas, vistos):
    if anuncios is None:
        return "falha"
    if not anuncios:
        log(f"Página {pagina} veio vazia. Encerrei esta faixa.")
        return "vazia"
    if vistos is not None:
        for item in anuncios:
            endereco = ((item.get("listing") or {}).get("address") or {})
            cidade = endereco.get("city") or ""
            bairro = endereco.get("neighborhood") or ""
            if cidade and bairro:
                chave = (cidade, bairro)
                vistos[chave] = vistos.get(chave, 0) + 1
    novos = 0
    for item in anuncios:
        try:
            linha = montar_linha(item, params["business"], params["listingType"])
        except Exception as erro:
            log(f"Ignorei um anúncio com dado inválido. {descrever_erro(erro)}")
            continue
        if not linha["Id"] or str(linha["Id"]) in gravador.ids:
            continue
        if gravador.adicionar(linha):
            novos += 1
    repetidos = len(anuncios) - novos
    log(
        f"Página {pagina} de {paginas}: li {len(anuncios)} anúncios, "
        f"{novos} novos e {repetidos} que já estavam no arquivo. "
        f"Total salvo: {len(gravador.ids)}."
    )
    return "ok"


def paginar(sessao, gravador, params, total, vistos=None):
    inicio = 0
    limite = min(total, LIMITE_POR_BUSCA)
    paginas = max(1, (limite + TAMANHO_PAGINA - 1) // TAMANHO_PAGINA)
    falhas_seguidas = 0
    while inicio < limite:
        tamanho = min(TAMANHO_PAGINA, limite - inicio)
        pagina = inicio // TAMANHO_PAGINA + 1
        with TRAVA:
            paralelo = MODO == "rápido" and SESSAO_EXTRA is not None and inicio + tamanho < limite
        if paralelo:
            tamanho_seguinte = min(TAMANHO_PAGINA, limite - (inicio + tamanho))
            with ThreadPoolExecutor(max_workers=2) as executor:
                futuro = executor.submit(buscar_pagina, sessao, params, inicio, tamanho)
                futuro_seguinte = executor.submit(
                    buscar_pagina, SESSAO_EXTRA, params, inicio + tamanho, tamanho_seguinte
                )
                primeira = futuro.result()
                segunda = futuro_seguinte.result()
            lote = [(primeira, pagina, tamanho), (segunda, pagina + 1, tamanho_seguinte)]
        else:
            try:
                anuncios = buscar_pagina(sessao, params, inicio, tamanho)
            except Exception as erro:
                log(f"Página {pagina} de {paginas} não foi lida. {descrever_erro(erro)}")
                anuncios = None
            lote = [(anuncios, pagina, tamanho)]
        for anuncios, numero_pagina, tamanho_lote in lote:
            try:
                estado = aplicar_pagina(anuncios, gravador, params, numero_pagina, paginas, vistos)
            except Exception as erro:
                log(f"Página {numero_pagina} de {paginas} não foi lida. {descrever_erro(erro)}")
                estado = "falha"
            if estado == "falha":
                falhas_seguidas += 1
                log(
                    f"Página {numero_pagina} de {paginas} falhou "
                    f"({falhas_seguidas} vezes seguidas). Vou tentar a mesma página de novo."
                )
                if falhas_seguidas >= 4:
                    log("Pulei o restante desta faixa. As páginas seguintes ficam para a próxima execução.")
                    return False
                break
            falhas_seguidas = 0
            if estado == "vazia":
                return True
            inicio += tamanho_lote
        else:
            continue
        continue
    return True


def obter_total(sessao, params):
    for tentativa in range(4):
        try:
            total = contar(sessao, params)
        except Exception as erro:
            log(f"Erro ao contar os anúncios. {descrever_erro(erro)}")
            total = None
        if total is not None:
            return total
        log(f"A contagem não voltou. Tentativa {tentativa + 1} de 4.")
        time.sleep(10 * (tentativa + 1))
    return None


def coletar_faixa(sessao, gravador, base, preco_min, preco_max):
    detalhe = f"preço de {reais(preco_min)} até {reais(preco_max)}"
    definir_contexto(base["addressState"], base["business"], base["listingType"], detalhe)
    params = {**base, "priceMin": preco_min, "priceMax": preco_max}
    total = obter_total(sessao, params)
    if total is None:
        log("Não consegui contar esta faixa de preço. Sigo para a próxima.")
        return
    if total <= 0:
        log("Nenhum anúncio nesta faixa de preço.")
        return
    if total > LIMITE_POR_BUSCA and preco_min < preco_max:
        log(f"{total} anúncios. O Zap só libera {LIMITE_POR_BUSCA} por busca, então divido esta faixa no meio.")
        meio = (preco_min + preco_max) // 2
        coletar_faixa(sessao, gravador, base, preco_min, meio)
        coletar_faixa(sessao, gravador, base, meio + 1, preco_max)
        return
    if total > LIMITE_POR_BUSCA:
        log(
            f"{total} anúncios no mesmo preço. O Zap só libera {LIMITE_POR_BUSCA} por busca. "
            "Vou separar esta cidade por bairro."
        )
        coletar_por_bairro(sessao, gravador, params, total)
        return
    if faixa_coberta(params, total):
        log(f"{total} anúncios. Esta faixa já foi salva e o Zap não aumentou a quantidade. Pulando.")
        return
    log(f"{total} anúncios. Esta faixa cabe numa busca. Começando o download.")
    if paginar(sessao, gravador, params, total):
        marcar_faixa(params, total)


def consultar_bairros(sessao, consulta, negocio, tipo_anuncio, estado, cidade):
    chave = (estado, cidade, negocio, tipo_anuncio, consulta.casefold())
    if chave in CACHE_BAIRROS:
        return CACHE_BAIRROS[chave]
    achados = {}
    inicio = 0
    tamanho = 40
    for _ in range(MAX_PAGINAS_LOCAL):
        dados = consultar(
            sessao,
            API_LOCAIS,
            {
                "businessType": negocio,
                "listingType": tipo_anuncio,
                "portal": "ZAP",
                "size": tamanho,
                "from": inicio,
                "q": consulta,
            },
        )
        if not dados:
            break
        locais = (((dados.get("neighborhood") or {}).get("result") or {}).get("locations") or [])
        for local in locais:
            endereco = local.get("address") or {}
            if endereco.get("state") != estado or endereco.get("city") != cidade:
                continue
            nome = endereco.get("neighborhood") or ""
            if nome and nome not in achados:
                achados[nome] = endereco.get("locationId") or ""
        if len(locais) < tamanho:
            break
        inicio += tamanho
    CACHE_BAIRROS[chave] = achados
    return achados


def completar_bairros(sessao, params, cidade, sementes):
    estado = params["addressState"]
    negocio = params["business"]
    tipo_anuncio = params["listingType"]
    achados = {bairro: "" for bairro in sementes}
    fila = {}
    consultados = set()
    for bairro in sementes:
        if len(bairro) >= 3:
            fila.setdefault(bairro[:3].casefold(), bairro[:3])
    while fila and len(consultados) < MAX_PREFIXOS_POR_CIDADE:
        chave = next(iter(fila))
        prefixo = fila.pop(chave)
        if chave in consultados:
            continue
        consultados.add(chave)
        try:
            encontrados = consultar_bairros(sessao, prefixo, negocio, tipo_anuncio, estado, cidade)
        except Exception as erro:
            log(f"A busca de bairros por '{prefixo}' em {cidade} falhou. {descrever_erro(erro)}")
            continue
        for nome, location_id in encontrados.items():
            if location_id or nome not in achados:
                achados[nome] = location_id
            if len(nome) < 3:
                continue
            novo = nome[:3].casefold()
            if novo in consultados or novo in fila:
                continue
            if len(consultados) + len(fila) >= MAX_PREFIXOS_POR_CIDADE:
                continue
            fila[novo] = nome[:3]
    return achados


def coletar_por_bairro(sessao, gravador, params, total):
    vistos = {}
    paginar(sessao, gravador, params, total, vistos)
    if not vistos:
        log("Nenhum anúncio desta leva trouxe bairro. Fico com os primeiros 1500.")
        return
    por_cidade = {}
    for cidade, bairro in vistos:
        por_cidade.setdefault(cidade, set()).add(bairro)
    for cidade, sementes in por_cidade.items():
        definir_contexto(
            params["addressState"],
            params["business"],
            params["listingType"],
            f"{cidade} | preço de {reais(params['priceMin'])}",
        )
        log(f"A primeira leva mostrou {len(sementes)} bairros em {cidade}. Vou completar a lista na busca de localidades.")
        try:
            bairros = completar_bairros(sessao, params, cidade, sementes)
        except Exception as erro:
            log(f"Não completei os bairros de {cidade}. {descrever_erro(erro)}")
            continue
        if not bairros:
            log(f"A busca de localidades não devolveu bairros de {cidade}.")
            continue
        log(f"{cidade}: {len(bairros)} bairros para consultar.")
        for bairro, location_id in sorted(bairros.items()):
            definir_contexto(
                params["addressState"],
                params["business"],
                params["listingType"],
                f"{cidade} | {bairro} | {reais(params['priceMin'])}",
            )
            params_bairro = {
                **params,
                "addressCity": cidade,
                "addressNeighborhood": bairro,
            }
            if location_id:
                params_bairro["addressLocationId"] = location_id
            total_bairro = obter_total(sessao, params_bairro)
            if total_bairro is None:
                log("Não consegui contar este bairro. Sigo para o próximo.")
                continue
            if total_bairro <= 0:
                continue
            ja_vistos = vistos.get((cidade, bairro), 0)
            if total_bairro <= ja_vistos or (total_bairro <= LIMITE_POR_BUSCA and faixa_coberta(params_bairro, total_bairro)):
                log(f"{total_bairro} anúncios. Este bairro já está no arquivo. Pulando.")
                continue
            if total_bairro > LIMITE_POR_BUSCA:
                log(
                    f"{total_bairro} anúncios. Ainda passa de {LIMITE_POR_BUSCA} neste bairro. "
                    f"Baixo os primeiros {LIMITE_POR_BUSCA}."
                )
            else:
                log(f"{total_bairro} anúncios. A primeira leva tinha {ja_vistos}. Baixando o bairro inteiro.")
            if paginar(sessao, gravador, params_bairro, total_bairro) and total_bairro <= LIMITE_POR_BUSCA:
                marcar_faixa(params_bairro, total_bairro)


def coletar_busca(sessao, gravador, base):
    definir_contexto(base["addressState"], base["business"], base["listingType"])
    log("Contando quantos anúncios existem nesta busca.")
    total = obter_total(sessao, base)
    if total is None:
        log("Não consegui contar. Sigo para a próxima combinação de estado e tipo.")
        return
    if total <= 0:
        log("Nenhum anúncio encontrado.")
        return
    log(f"O Zap lista {total} anúncios. Já temos {len(gravador.ids)} no arquivo.")
    if total <= LIMITE_POR_BUSCA:
        if faixa_coberta(base, total):
            log(f"{total} anúncios. Esta busca já foi salva e o Zap não aumentou a quantidade. Pulando.")
            return
        log("A quantidade cabe numa busca. Começando o download.")
        if paginar(sessao, gravador, base, total):
            marcar_faixa(base, total)
        return
    log(f"São mais que {LIMITE_POR_BUSCA}. Vou separar por faixa de preço para alcançar o restante.")
    coletar_faixa(sessao, gravador, base, 0, PRECO_TETO)


def exportar_excel():
    if not ARQUIVO_CSV.exists():
        return
    if ARQUIVO_CSV.stat().st_size > 80_000_000:
        log("O CSV ficou grande demais para virar Excel com conforto. Use o CSV.")
        return
    df_imovel = pd.read_csv(ARQUIVO_CSV, dtype=str)
    if len(df_imovel) > 1_000_000:
        log("O Excel não comporta mais de 1 milhão de linhas. Use o CSV.")
        return
    df_imovel.to_excel(ARQUIVO_XLSX, index=False)
    log(f"Planilha Excel salva em {ARQUIVO_XLSX}.")


def main():
    global SESSAO_EXTRA
    sessao = criar_sessao()
    SESSAO_EXTRA = criar_sessao()
    gravador = None
    try:
        gravador = Gravador(ARQUIVO_CSV)
        salvas = carregar_faixas()
        enderecos = carregar_proxies()
        log(f"Retomando a coleta. O arquivo já tem {len(gravador.ids)} anúncios. {salvas} faixas já concluídas podem ser puladas.")
        if enderecos:
            log(f"Vou alternar {enderecos} endereços de saída, um por consulta.")
        else:
            log("Sem lista de endereços. As consultas saem pelo IP desta máquina.")
        log("Ritmo rápido: duas páginas ao mesmo tempo. Se o Zap bloquear, volto para uma página por vez e desacelero.")
        log(f"Vou percorrer {len(ESTADOS)} estados, em venda e aluguel, anúncio usado e lançamento.")
        for estado in ESTADOS:
            for negocio in NEGOCIOS:
                for tipo_anuncio in TIPOS_ANUNCIO:
                    try:
                        coletar_busca(
                            sessao,
                            gravador,
                            {
                                "categoryPage": "RESULT",
                                "business": negocio,
                                "listingType": tipo_anuncio,
                                "addressState": estado,
                            },
                        )
                    except Exception as erro:
                        definir_contexto(estado, negocio, tipo_anuncio)
                        log(f"A busca inteira parou por um erro inesperado. {descrever_erro(erro)} Vou seguir para a próxima.")
                        sessao = criar_sessao()
                        SESSAO_EXTRA = criar_sessao()
    finally:
        if gravador is not None:
            try:
                gravador.fechar()
            except OSError as erro:
                log(f"Não fechei o CSV. {descrever_erro(erro)}")
    log(f"Coleta encerrada. CSV em {ARQUIVO_CSV}.")
    try:
        exportar_excel()
    except Exception as erro:
        log(f"Não gerei o Excel. {descrever_erro(erro)} O CSV permanece salvo.")


if __name__ == "__main__":
    main()
