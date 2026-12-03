import time
import re
import pandas as pd
from selenium import webdriver
from selenium.webdriver.chrome.service import Service
from webdriver_manager.chrome import ChromeDriverManager
from selenium.webdriver.common.by import By
from selenium.webdriver.common.action_chains import ActionChains
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.common.exceptions import NoSuchElementException, TimeoutException, StaleElementReferenceException
from tqdm import tqdm
import logging

# Configuração do logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')

def configurar_driver():
    opcoes = webdriver.ChromeOptions()
    opcoes.add_argument('--headless')
    opcoes.add_argument('--disable-gpu')
    opcoes.add_argument('--no-sandbox')
    opcoes.add_argument('--disable-dev-shm-usage')
    driver = webdriver.Chrome(service=Service(ChromeDriverManager().install()), options=opcoes)
    return driver

def aceitar_cookies(driver):
    try:
        botao_cookies = WebDriverWait(driver, 10).until(
            EC.element_to_be_clickable((By.ID, "closeCookie"))
        )
        botao_cookies.click()
    except (NoSuchElementException, TimeoutException):
        pass

def extrair_dados_imovel(elemento_imovel):
    # Layout novo do site (Imoview): cards ".card_imovel_style" dentro de um <a>
    try:
        link = elemento_imovel.find_element(By.XPATH, "./ancestor::a").get_attribute("href")
        tipo = elemento_imovel.find_element(By.CLASS_NAME, "card-title").text
        endereco = elemento_imovel.find_element(By.CSS_SELECTOR, ".container-endereco .card-text").text

        partes_endereco = [parte.strip() for parte in endereco.split("|")]
        bairro, cidade = partes_endereco if len(partes_endereco) == 2 else (endereco, None)
        estado = "TO"

        area = quartos = suites = banheiros = vagas = None
        for info in elemento_imovel.find_elements(By.CLASS_NAME, "container-icon"):
            texto = info.get_attribute("textContent").lower()
            numero = re.search(r'[\d.,]+', texto)
            valor = numero.group().replace(".", "").split(",")[0] if numero else 0
            if 'm²' in texto:
                area = valor
            elif 'quarto' in texto:
                quartos = valor
            elif 'suíte' in texto:
                suites = valor
            elif 'banho' in texto or 'banheiro' in texto:
                banheiros = valor
            elif 'vaga' in texto:
                vagas = valor

        preco_elemento = elemento_imovel.find_element(By.CLASS_NAME, "preco-imovel-card")
        preco = re.search(r'\d+', preco_elemento.text.replace(".", "").replace(",", "."))
        preco = preco.group() if preco else 0

        return {
            "Link": link,
            "Tipo": tipo,
            "Bairro": bairro,
            "Cidade": cidade,
            "Estado": estado,
            "Área (m²)": area,
            "Quartos": quartos,
            "Suítes": suites,
            "Banheiros": banheiros,
            "Vagas": vagas,
            "Preço (R$)": preco
        }
    except (NoSuchElementException, TimeoutException, AttributeError, StaleElementReferenceException) as e:
        logging.error(f"Erro ao extrair dados do imóvel: {e}")
        return None

def extrair_imoveis(driver, url, max_paginas=200):
    imoveis = []
    links_vistos = set()
    for pagina in range(1, max_paginas + 1):
        driver.get(f"{url}?&pagina={pagina}")
        if pagina == 1:
            aceitar_cookies(driver)
        try:
            WebDriverWait(driver, 15).until(EC.presence_of_element_located((By.CLASS_NAME, "card_imovel_style")))
        except TimeoutException:
            break
        elementos_imoveis = driver.find_elements(By.CLASS_NAME, "card_imovel_style")
        logging.info(f"Página {pagina}: {len(elementos_imoveis)} imóveis.")

        novos = 0
        for elemento_imovel in tqdm(elementos_imoveis, desc=f"Extraindo imóveis da página {pagina}", unit="imóvel"):
            dados = extrair_dados_imovel(elemento_imovel)
            if dados and dados["Link"] not in links_vistos:
                links_vistos.add(dados["Link"])
                imoveis.append(dados)
                novos += 1
        if not novos:  # página vazia ou repetida: acabou a listagem
            break

    return imoveis

url = "https://www.valeimoveisto.com.br/aluguel/"

driver = configurar_driver()

logging.info(f"Iniciando extração de imóveis de {url}.")
imoveis = extrair_imoveis(driver, url)
logging.info(f"Extração de imóveis concluída. Total extraído: {len(imoveis)}")

driver.quit()

df = pd.DataFrame(imoveis)

def tratar_dados(df):
    if df.empty:
        logging.warning("DataFrame está vazio.")
        return df

    df = df.fillna(0)  # Preenche valores NaN com 0
    cols_numericas = ["Área (m²)", "Quartos", "Suítes", "Banheiros", "Vagas", "Preço (R$)"]
    for col in cols_numericas:
        df[col] = pd.to_numeric(df[col], errors='coerce').fillna(0).astype(int)
    
    # Remover imóveis com preço ou área igual a 0
    df = df[(df["Área (m²)"] > 0) & (df["Preço (R$)"] > 0)]
    
    return df

df = tratar_dados(df)

if not df.empty:
    df['M2'] = df.apply(lambda row: row['Preço (R$)'] / row['Área (m²)'] if row['Área (m²)'] > 0 else 0, axis=1)

df.to_excel("vale_imoveis_aluguel.xlsx", index=False)

logging.info("Processo concluído e dados salvos em 'vale_imoveis_venda.xlsx'.")
