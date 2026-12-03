import pandas as pd
import re
import logging
from tqdm import tqdm
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.chrome.options import Options
from webdriver_manager.chrome import ChromeDriverManager
from selenium.common.exceptions import NoSuchElementException, TimeoutException
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
import time

# Configuração do logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

# Configuração do Selenium com WebDriver Manager
options = Options()
options.add_argument("--headless")  # Executar em modo headless
options.add_argument("--disable-gpu")  # Desabilitar GPU
options.add_argument("--no-sandbox")  # Adicionar opções de segurança
options.add_argument("--disable-dev-shm-usage")  # Adicionar opções de segurança
service = Service(ChromeDriverManager().install())

# Função para configurar e criar um driver
def create_driver():
    return webdriver.Chrome(service=service, options=options)

driver = create_driver()
driver.implicitly_wait(10)  # Espera implícita

# Função para extrair e limpar informações de cada imóvel (layout novo do site: cards "a.card")
def extrair_informacoes(imovel):
    try:
        titulo = imovel.find_element(By.CLASS_NAME, "card-title").text.strip()
        endereco = imovel.find_element(By.CLASS_NAME, "card-loc").text.strip()
        codigo = re.sub(r'\D', '', imovel.find_element(By.CLASS_NAME, "card-code").text)

        preco_str = imovel.find_element(By.CLASS_NAME, "card-price").text.strip().replace("R$", "").split(",")[0].replace(".", "").strip()  # "4.000,00" -> 4000
        if not preco_str.isdigit():
            logging.warning(f"Imóvel sem preço encontrado: {titulo}")
            return None

        # Specs: "2 quartos", "1 suíte", "1 vaga", "55 m²"
        area, quartos, vagas = 0, 0, 0
        for spec in imovel.find_elements(By.CSS_SELECTOR, ".card-specs span"):
            texto = spec.text.strip().lower()
            numero = re.search(r'[\d.,]+', texto)
            if not numero:
                continue
            valor = numero.group().replace(".", "").replace(",", ".")
            if "m²" in texto:
                area = float(valor)
            elif "quarto" in texto:
                quartos = int(float(valor))
            elif "vaga" in texto:
                vagas = int(float(valor))

        return {
            "Título": titulo,
            "Endereço": endereco,
            "Código": codigo,
            "Preço": preco_str,
            "Área (m²)": area,
            "Quartos": quartos,
            "Vagas": vagas,
            "Link": imovel.get_attribute("href"),
        }
    except NoSuchElementException as e:
        logging.error(f"Erro ao extrair informações de um imóvel: {e}")
        return None

# Função para realizar o scraping das páginas
def fazer_scraping(url_base, num_paginas):
    lista_imoveis = []

    for page in tqdm(range(1, num_paginas + 1), desc="Scraping páginas", unit="página"):
        driver.get(f"{url_base}&pagina={page}")
        imoveis = driver.find_elements(By.CSS_SELECTOR, "a.card")
        if not imoveis:
            logging.warning("Nenhum imóvel encontrado. Finalizando scraping.")
            break

        for imovel in imoveis:
            info_imovel = extrair_informacoes(imovel)
            if info_imovel:
                lista_imoveis.append(info_imovel)
            else:
                logging.warning("Imóvel não possui informações completas ou válidas.")

    logging.info(f"Total de imóveis extraídos: {len(lista_imoveis)}")
    return lista_imoveis

# URL base do site
url_base = "https://www.casa63.com.br/busca?finalidade=aluguel"

# Número de cliques no botão de próxima página (defina um valor adequado)
num_paginas = 3

# Realiza o scraping
dados_imoveis = fazer_scraping(url_base, num_paginas)

# Fechar o driver do Selenium
driver.quit()

# Verificar se dados foram extraídos
if not dados_imoveis:
    logging.info("Nenhum dado foi extraído.")
else:
    # Cria um DataFrame com os dados dos imóveis
    df = pd.DataFrame(dados_imoveis)

    # Mostrar as primeiras linhas do DataFrame para verificação
    logging.info("Dados extraídos:")
    logging.info(df.head())

    # Preencher valores vazios nas colunas numéricas com 0
    df.fillna({
        'Preço': 0,
        'Área (m²)': 0,
        'Quartos': 0,
        'Vagas': 0
    }, inplace=True)

    # Converter colunas numéricas para tipos apropriados
    df['Preço'] = pd.to_numeric(df["Preço"], errors='coerce')
    df['Área (m²)'] = pd.to_numeric(df["Área (m²)"], errors='coerce')
    df['Quartos'] = pd.to_numeric(df["Quartos"], errors='coerce')
    df['Vagas'] = pd.to_numeric(df["Vagas"], errors='coerce')
    df['Código'] = pd.to_numeric(df["Código"], errors='coerce')

    # Remove imóveis com preço igual a 0
    df = df[df['Preço'] > 0]
    df = df[df['Área (m²)'] > 0]

    # Criar a coluna M2 como resultado da divisão entre Preço e Área
    df['M2'] = df['Preço'] / df['Área (m²)']
    df['M2'] = df['M2'].fillna(0)  # Preencher valores vazios com 0

    # Mostrar as primeiras linhas do DataFrame para verificação após tratamento
    logging.info("Dados após tratamento:")
    logging.info(df.head())

    # Salva os dados em um arquivo Excel
    df.to_excel("casa_63_aluguel.xlsx", index=False)

    logging.info("Scraping concluído e dados salvos em imoveis.xlsx")
