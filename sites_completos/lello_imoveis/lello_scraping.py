import requests
from bs4 import BeautifulSoup
import pandas as pd
import re
import json
import time
import logging
import concurrent.futures
from pathlib import Path
from tqdm import tqdm

# Configuração de logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Headers customizados
HEADERS = {
    'User-Agent': 'Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, Gecko) Chrome/58.0.3029.110 Safari/537.3',
    'Referer': 'https://www.lelloimoveis.com.br',
}

# Configuração da sessão
def configure_session():
    session = requests.Session()
    session.headers.update(HEADERS)
    return session

# Extração dos dados da página
def extract_page_data(session, url):
    try:
        response = session.get(url)
        response.raise_for_status()
        return response.content
    except requests.exceptions.RequestException as e:
        logging.error(f'Erro ao acessar a URL {url}: {e}')
        return None

# Parser do imóvel (o site passou a entregar os anúncios no JSON do Next.js)
def parse_imovel(imovel, html=''):
    try:
        titulo = imovel.get('endereco')
        href = re.search(r'"(/imovel/%s/[^"]*)"' % imovel.get('idImovel'), html)
        link = 'https://www.lelloimoveis.com.br' + href.group(1) if href else None
        bairro = imovel.get('bairro')
        cidade = imovel.get('cidade')
        tipo = imovel.get('tipoImovel')
        preco = imovel.get('valorVenda')
        condominio = imovel.get('previsaoCondominio') or 0
        area = imovel.get('metragemPrincipal')
        quarto = imovel.get('quantidadeDormitorios')
        banheiro = imovel.get('quantidadeBanheiros')
        vaga = imovel.get('quantidadeVagas')

        logging.debug(f'Título: {titulo}, Bairro: {bairro}, Cidade: {cidade}, Link: {link}, Preço: {preco}, Condomínio: {condominio}, Área: {area}, Quarto: {quarto}, Banheiro: {banheiro}, Vaga: {vaga}, Tipo: {tipo}')

        if titulo and bairro and cidade and preco and area:
            preco_value = float(preco)
            area_value = float(area)
            return [titulo, bairro, cidade, link, preco_value, condominio, area_value, quarto, banheiro, vaga, tipo]
    except Exception as e:
        logging.error(f'Erro ao parsear imóvel: {e}')
    return None

# Processamento do conteúdo da página
def process_page_content(content):
    site = BeautifulSoup(content, 'html.parser')
    script = site.find('script', id='__NEXT_DATA__')
    if not script:
        return []
    html = content.decode('utf-8', errors='ignore')
    imoveis = json.loads(script.string)['props']['pageProps'].get('initialPaginatedRealties', {}).get('list', [])
    data = [parse_imovel(imovel, html) for imovel in imoveis]
    return [item for item in data if item]

def main():
    inicio = time.time()
    session = configure_session()
    all_data = []

    # URLs para os imóveis comerciais e residenciais
    urls = [
        ('https://www.lelloimoveis.com.br/venda/comercial/{}-pagina/', 189),
        ('https://www.lelloimoveis.com.br/venda/residencial/{}-pagina/', 813)
    ]
    
    with concurrent.futures.ThreadPoolExecutor(max_workers=10) as executor:
        # Lista para armazenar futuros
        futures = []
        
        # Adiciona todas as combinações de URLs e páginas à lista de futuros
        for url_template, num_pages in urls:
            for page in range(1, num_pages + 1):
                url = url_template.format(page)
                futures.append(executor.submit(extract_page_data, session, url))
        
        # Processa os resultados com uma barra de progresso
        for future in tqdm(concurrent.futures.as_completed(futures), total=len(futures), desc="Processando páginas"):
            content = future.result()
            if content:
                all_data.extend(process_page_content(content))

    df_imovel = pd.DataFrame(all_data, columns=['Título', 'Bairro', 'Cidade', 'Link', 'Preço', 'Condomínio', 'Área', 'Quarto', 'Banheiro', 'Vaga', 'Tipo'])

    # Converte as colunas para valores numéricos, preenchendo com NaN onde não for possível
    df_imovel['Preço'] = pd.to_numeric(df_imovel['Preço'], errors='coerce')
    df_imovel['Condomínio'] = pd.to_numeric(df_imovel['Condomínio'], errors='coerce')
    df_imovel['Área'] = pd.to_numeric(df_imovel['Área'], errors='coerce')
    df_imovel['Quarto'] = pd.to_numeric(df_imovel['Quarto'], errors='coerce')
    df_imovel['Banheiro'] = pd.to_numeric(df_imovel['Banheiro'], errors='coerce')
    df_imovel['Vaga'] = pd.to_numeric(df_imovel['Vaga'], errors='coerce')

    # Adiciona nova coluna 'M2' e calcula a divisão
    df_imovel['M2'] = df_imovel['Preço'] / df_imovel['Área']

    # Remove linhas onde 'Preço' ou 'Área' são 0, nulos ou vazios
    df_imovel.dropna(subset=['Preço', 'Área'], inplace=True)
    df_imovel = df_imovel[(df_imovel['Preço'] != 0) & (df_imovel['Área'] != 0)]
    
    # Substitui os valores vazios por 0 nas colunas especificadas
    colunas_para_preencher = ["Preço", "Condomínio", "Área", "Quarto", "Banheiro", "Vaga", "M2"]
    df_imovel[colunas_para_preencher] = df_imovel[colunas_para_preencher].fillna(0)

    # Escreve o DataFrame para um arquivo Excel
    arquivo_saida = Path(__file__).resolve().parents[2] / "dados" / "lello" / "lello_venda_07_2024.xlsx"
    arquivo_saida.parent.mkdir(parents=True, exist_ok=True)
    df_imovel.to_excel(arquivo_saida, index=False)

    fim = time.time()
    tempo_total_segundos = fim - inicio
    horas = int(tempo_total_segundos // 3600)
    tempo_total_segundos %= 3600
    minutos = int(tempo_total_segundos // 60)
    segundos = int(tempo_total_segundos % 60)

    logging.info(f'O script demorou {horas} horas, {minutos} minutos e {segundos} segundos para ser executado.')

if __name__ == '__main__':
    main()
