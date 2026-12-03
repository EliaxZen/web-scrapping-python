import json
import logging
import re

import pandas as pd
import requests

# Configuração do logging
logging.basicConfig(level=logging.INFO)

# O site novo (Next.js) entrega os imóveis de cada página no payload self.__next_f
url = "https://www.pereirafeitosa.com.br/venda?pagina={}"
url_base = "https://www.pereirafeitosa.com.br"
max_paginas = 100


def extrair_itens_pagina(pagina):
    resposta = requests.get(url.format(pagina), timeout=30)
    resposta.raise_for_status()
    partes = re.findall(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)</script>', resposta.text, re.S)
    payload = ''.join(json.loads('"' + parte + '"') for parte in partes)
    inicio = payload.find('"pages":[')
    if inicio < 0:
        return []
    paginas, _ = json.JSONDecoder().raw_decode(payload, inicio + len('"pages":'))
    return [item for p in paginas for item in (p.get('data') or {}).get('items', [])]


def valor(medida):
    return (medida or {}).get('value')


def extrair_dados_e_adicionar(itens, dados_imoveis):
    for item in itens:
        try:
            contrato = (item.get('contracts') or [{}])[0]
            preco_centavos = valor(contrato.get('price'))  # o site guarda o preço em centavos
            endereco = item.get('address') or {}
            dados_imoveis.append({
                'Link': url_base + item['url'],
                'Preço': preco_centavos / 100 if preco_centavos else None,
                'Título': item.get('title'),
                'Endereço': ', '.join(p for p in (endereco.get('neighborhood'), endereco.get('city'), endereco.get('state')) if p),
                'Descrição': item.get('description'),
                'Quartos': item.get('bedrooms') or item.get('rooms'),  # "rooms" = salas em imóveis comerciais
                'Suítes': item.get('suites'),
                'Banheiros': item.get('bathrooms'),
                'Vagas': item.get('garage'),
                'Área': valor(item.get('usefulArea')) or valor(item.get('privateArea')) or valor(item.get('totalArea')),
            })
        except Exception as e:
            logging.error(f"Erro ao extrair dados do imóvel: {e}")


dados_imoveis = []
for pagina in range(1, max_paginas + 1):
    itens = extrair_itens_pagina(pagina)
    logging.info(f"Página {pagina}: {len(itens)} imóveis")
    if not itens:
        break
    extrair_dados_e_adicionar(itens, dados_imoveis)

df = pd.DataFrame(dados_imoveis)

# Verificar se dados foram extraídos
if df.empty:
    logging.error("Nenhum imóvel foi encontrado ou extraído.")
else:
    # Remover imóveis com preço ou área iguais a 0, inexistentes, nulos ou vazios
    df = df[(df['Preço'] > 0) & (df['Área'] > 0)]

    # Preencher valores ausentes nas colunas numéricas com 0
    colunas_numericas = ['Preço', 'Quartos', 'Suítes', 'Banheiros', 'Vagas', 'Área']
    df[colunas_numericas] = df[colunas_numericas].fillna(0).astype(int)

    # Salvar os dados em um arquivo Excel
    df.to_excel('imoveis_pereira_feitosa.xlsx', index=False)
    logging.info("Dados salvos no arquivo 'imoveis_pereira_feitosa.xlsx'.")
