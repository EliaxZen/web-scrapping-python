import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from bs4 import BeautifulSoup
import pandas as pd
import re
import json
import time
import logging
import concurrent.futures
from tqdm import tqdm
from pathlib import Path

# Configuração de logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Headers customizados
HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/58.0.3029.110 Safari/537.3',
    'Referer': 'https://www.auxiliadorapredial.com.br/',
}

def configurar_sessao():
    """Configura a sessão de requests com headers customizados."""
    session = requests.Session()
    session.headers.update(HEADERS)
    retry_strategy = Retry(
        total=3,
        backoff_factor=1,
        status_forcelist=[429, 500, 502, 503, 504],
        allowed_methods=["HEAD", "GET", "OPTIONS"]
    )
    adapter = HTTPAdapter(max_retries=retry_strategy, pool_connections=100, pool_maxsize=100)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session

def extrair_dados_pagina(sessao, pagina):
    """Extrai o conteúdo HTML de uma página específica."""
    url = f'https://www.auxiliadorapredial.com.br/comprar/residencial/rs+porto-alegre?page={pagina}'
    try:
        response = sessao.get(url)
        response.raise_for_status()
        return response.content
    except requests.exceptions.RequestException as e:
        logging.error(f'Erro ao acessar a página {pagina}: {e}')
        return None

def parsear_imovel(imovel):
    """Extrai informações de um imóvel a partir do JSON da listagem."""
    try:
        endereco = imovel.get('endereco') or {}
        bairro = (endereco.get('bairro') or {}).get('nome')
        cidade = (endereco.get('cidade') or {}).get('nome')
        rua = ' '.join(str(p) for p in (endereco.get('tipoEndereco'), endereco.get('logradouro'), endereco.get('numero')) if p)
        return {
            'Link': imovel.get('link'),
            'Preço': (imovel.get('valores') or {}).get('valor'),
            'Título': rua or None,
            'Subtítulo': ', '.join(p for p in (bairro, cidade) if p) or None,
            'Metro Quadrado': imovel.get('areaPrivativa') or imovel.get('areaTotal'),
            'Quartos': imovel.get('dormitorios'),
            'Vagas': imovel.get('vagas'),
            'Banheiros': imovel.get('banheiros'),
            'Descrição': (imovel.get('categoria') or {}).get('nome'),
            'Endereço': rua or None,
            'Suítes': imovel.get('suites'),
            'Amenidades': [c.get('nome') for c in imovel.get('caracteristicaImovel') or []],
        }
    except (AttributeError, TypeError) as e:
        logging.warning(f'Erro ao extrair dados do imóvel: {e}')
        return None

def processar_conteudo_pagina(conteudo):
    """Lê os imóveis do payload do Next.js (self.__next_f) embutido na página."""
    html = conteudo.decode('utf-8', errors='ignore')
    partes = re.findall(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)</script>', html, re.S)
    payload = ''.join(json.loads('"' + p + '"') for p in partes)
    inicio = payload.find('"initialData":')
    if inicio < 0:
        return []
    imoveis, _ = json.JSONDecoder().raw_decode(payload, inicio + len('"initialData":'))
    data = [parsear_imovel(imovel) for imovel in imoveis if isinstance(imovel, dict)]
    return [item for item in data if item]

def main():
    """Função principal que executa o scraping e processa os dados."""
    inicio = time.time()

    # Usando context manager para garantir que a sessão seja fechada corretamente
    with configurar_sessao() as sessao:
        todos_dados = []

        # Extrair dados das páginas
        with concurrent.futures.ThreadPoolExecutor(max_workers=20) as executor:
            futures = {executor.submit(extrair_dados_pagina, sessao, pagina): pagina for pagina in range(1, 5)}  # Reduzindo para 5 páginas para teste
            for future in tqdm(concurrent.futures.as_completed(futures), total=len(futures), desc="Processando páginas"):
                conteudo = future.result()
                if conteudo:
                    todos_dados.extend(processar_conteudo_pagina(conteudo))

        # Filtrando dados nulos
        todos_dados = [dados for dados in todos_dados if dados]

        # Criação do DataFrame inicial
        df_imovel = pd.DataFrame(todos_dados)

        # Tratamento das amenidades
        todas_amenidades = set(amenidade for sublist in df_imovel['Amenidades'] for amenidade in sublist)
        for amenidade in todas_amenidades:
            df_imovel[amenidade] = df_imovel['Amenidades'].apply(lambda x: 1 if amenidade in x else 0)
        df_imovel.drop(columns=['Amenidades'], inplace=True)

        # Função para limpar e converter colunas numéricas
        def limpar_converter_coluna(coluna):
            if coluna in df_imovel.columns:
                df_imovel[coluna] = pd.to_numeric(df_imovel[coluna], errors='coerce').fillna(0)

        # Limpeza e conversão das colunas numéricas
        colunas_numericas = ['Preço', 'Metro Quadrado', 'Quartos', 'Vagas', 'Banheiros', 'Suítes']
        for coluna in colunas_numericas:
            limpar_converter_coluna(coluna)

        # Salvando DataFrame final em Excel
        df_imovel.to_excel('imoveis_auxiliadora_predial.xlsx', index=False, engine='openpyxl')

    fim = time.time()
    logging.info(f'Tempo total de execução: {fim - inicio:.2f} segundos')

if __name__ == '__main__':
    main()
