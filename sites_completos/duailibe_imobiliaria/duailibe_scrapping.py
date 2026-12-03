import json
import logging
import re

import pandas as pd
import requests

# Configuração de logging
logging.basicConfig(level=logging.INFO)

# O site novo (Next.js) entrega todos os imóveis da imobiliária no JSON da página;
# o filtro de aluguel/venda é feito no navegador, então filtramos aqui.
url = "https://duailibeimobiliaria.com.br/imoveis?businessType=rent"
url_base = "https://duailibeimobiliaria.com.br"


def limpar_preco(preco):
    # "R$ 1.700,00" -> 1700.0 (ignora os centavos)
    preco_limpo = re.sub(r"[^\d]", "", (preco or "").split(",")[0])
    return float(preco_limpo) if preco_limpo else None


def numero(valor):
    achado = re.search(r"\d+", str(valor or ""))
    return int(achado.group()) if achado else 0


resposta = requests.get(url, timeout=30)
resposta.raise_for_status()
script = re.search(r'<script id="__NEXT_DATA__"[^>]*>(.*?)</script>', resposta.text, re.S)
imoveis = json.loads(script.group(1))["props"]["pageProps"]["data"]["property_info"]
logging.info(f"Total de imóveis na página: {len(imoveis)}")

data = []
for imovel in imoveis:
    if not (imovel.get("business_type") or {}).get("rent"):
        continue
    valores = imovel.get("values") or {}
    caracteristicas = imovel.get("characteristics") or {}
    areas = imovel.get("areas") or {}
    local = imovel.get("location") or {}

    preco_venda_num = limpar_preco(valores.get("rent"))
    area_num = float(numero(areas.get("useful") or areas.get("total")))

    # Somente adicionar o imóvel se o preço for válido
    if preco_venda_num:
        data.append(
            {
                "Título": imovel.get("display_title") or imovel.get("name"),
                "Link": f"{url_base}/imovel/{imovel.get('code')}",
                "Endereço": ", ".join(p for p in (local.get("address"), local.get("city")) if p),
                "Descrição": imovel.get("subcategory") or imovel.get("category"),
                "Preço Venda": preco_venda_num,
                "Preço Condomínio": limpar_preco(valores.get("condominium_tax")) or 0,
                "Preço IPTU": limpar_preco(valores.get("iptu_tax")) or 0,
                "Área": area_num,
                "Quartos": numero(caracteristicas.get("bedrooms")),
                "Suíte": numero(caracteristicas.get("suites")),
                "Banheiros": numero(caracteristicas.get("bathrooms")),
                "Vagas": numero(caracteristicas.get("garages")),
                "M2 Venda": preco_venda_num / area_num if area_num != 0 else 0,
            }
        )

# Criar o DataFrame
df = pd.DataFrame(data)

# Reordenar as colunas
colunas = [
    "Título",
    "Link",
    "Endereço",
    "Descrição",
    "Preço Venda",
    "Preço Condomínio",
    "Preço IPTU",
    "Área",
    "Quartos",
    "Suíte",
    "Banheiros",
    "Vagas",
    "M2 Venda",
]
df = df[colunas]

# Remover imóveis que possuem preço de venda inválido (zero ou nulo)
df = df[df["Preço Venda"] > 0]

# Salvar em um arquivo Excel
df.to_excel("imoveis_duailibe_aluguel.xlsx", index=False)

logging.info("Dados salvos com sucesso!")
