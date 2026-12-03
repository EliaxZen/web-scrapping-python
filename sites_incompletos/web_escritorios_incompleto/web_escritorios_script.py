import os
import logging
import pandas as pd
import random
from typing import List
from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.chrome.service import Service
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from selenium.common.exceptions import (
    NoSuchElementException,
    TimeoutException,
    ElementClickInterceptedException,
)
from webdriver_manager.chrome import ChromeDriverManager
from datetime import datetime
import time
import re
from bs4 import BeautifulSoup

# Configuração do logger
logging.basicConfig(
    level=logging.INFO, format="%(asctime)s - %(levelname)s - %(message)s"
)
logger = logging.getLogger()

# Configurações globais
CONFIGURACOES = {
    "Venda - Escritórios": "https://webescritorios.com.br/comprar/",
    "Venda - Industriais": "https://webindustrial.com.br/comprar/",
    "Aluguel - Escritórios": "https://webescritorios.com.br/alugar/",
    "Aluguel - Industriais": "https://webindustrial.com.br/alugar/",
}


def configurar_driver(headless=True):
    """Configura o WebDriver para o Selenium."""
    options = webdriver.ChromeOptions()
    options.add_argument("--disable-blink-features=AutomationControlled")
    options.add_argument("--disable-infobars")
    options.add_argument("--disable-dev-shm-usage")
    options.add_argument("--no-sandbox")
    options.add_argument("--disable-extensions")
    options.add_argument("--start-maximized")
    options.add_argument(
        "user-agent=Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/96.0.4664.110 Safari/537.36"
    )
    if headless:
        options.add_argument("--headless")
    service = Service(ChromeDriverManager().install())
    return webdriver.Chrome(service=service, options=options)


def carregar_pagina(driver: webdriver.Chrome, url: str) -> bool:
    """Carrega uma página e tenta resolver problemas de carregamento."""
    max_retentativas = 3
    for tentativa in range(max_retentativas):
        try:
            driver.get(url)
            time.sleep(random.uniform(2, 4))  # Simula comportamento humano
            return True
        except Exception as e:
            logger.warning(
                f"Erro ao carregar a página (tentativa {tentativa + 1}/{max_retentativas}): {e}"
            )
            time.sleep(random.uniform(2, 5))
    logger.error("Falha ao carregar a página após múltiplas tentativas.")
    return False


def clicar_no_proximo(driver: webdriver.Chrome, proxima: int) -> bool:
    """Clica no botão com o número da próxima página (a paginação é feita no navegador)."""
    botoes = driver.find_elements(By.XPATH, f"//button[normalize-space()='{proxima}']")
    if not botoes:
        logger.info("Botão da próxima página não encontrado ou sem mais páginas.")
        return False
    primeiro_antes = driver.find_element(By.CSS_SELECTOR, "article a[href*='/imovel/']").get_attribute("href")
    driver.execute_script("arguments[0].click();", botoes[0])
    try:
        WebDriverWait(driver, 15).until(
            lambda d: d.find_element(By.CSS_SELECTOR, "article a[href*='/imovel/']").get_attribute("href") != primeiro_antes
        )
    except (TimeoutException, NoSuchElementException):
        logger.info("A lista não mudou depois do clique. Fim das páginas.")
        return False
    time.sleep(random.uniform(1, 2))
    return True


def processar_pagina(driver: webdriver.Chrome, categoria: str, tipo_transacao: str):
    """Processa a página atual do Selenium e retorna os dados extraídos."""
    resultados = []
    try:
        conteudo_html = driver.page_source
        resultados = processar_pagina_html(conteudo_html, categoria, tipo_transacao)
    except Exception as e:
        logger.error(f"Erro ao processar a página com Selenium: {e}")
    return resultados


def processar_pagina_html(conteudo_html, categoria, tipo_transacao):
    """Processa o HTML de uma página e retorna os dados extraídos."""
    resultados = []
    try:
        soup = BeautifulSoup(conteudo_html, "html.parser")
        elementos = [a for a in soup.select("article") if a.select_one("a[href*='/imovel/']")]
        for elemento in elementos:
            informacoes = extrair_informacoes_imovel_html(
                elemento, categoria, tipo_transacao
            )
            if informacoes:
                resultados.append(informacoes)
    except Exception as e:
        logger.error(f"Erro ao processar a página: {e}")
    return resultados


def normalizar_numero(valor):
    """Normaliza valores numéricos (preço, área)."""
    try:
        valor = re.sub(r"[^\d,.-]", "", valor)  # Remove caracteres não numéricos
        valor = valor.replace(".", "").replace(",", ".")  # Formato numérico padrão
        return float(valor) if valor else 0  # Converte para float
    except ValueError:
        return 0  # Retorna 0 em caso de erro


def extrair_informacoes_imovel_html(elemento, categoria, tipo_transacao):
    """Extrai informações de um card <article> do layout novo.

    Linhas do card: tipo, local, transação, nome do edifício, "12.807,00 m²", "R$ 45,00/m² locação".
    """
    try:
        linhas = [linha for linha in elemento.get_text("\n", strip=True).split("\n") if linha]
        texto = " ".join(linhas)
        area_achada = re.search(r"([\d.]+,?\d*)\s*m²", texto)
        preco_achado = re.search(r"R\$\s*([\d.]+,?\d*)(\s*/m²)?", texto)
        area = normalizar_numero(area_achada.group(1)) if area_achada else 0
        preco = normalizar_numero(preco_achado.group(1)) if preco_achado else 0
        preco_por_m2 = preco if preco_achado and preco_achado.group(2) else (preco / area if area > 0 else 0)
        if preco_achado and preco_achado.group(2):  # o site mostra o valor por m²
            preco = preco * area

        return {
            "Categoria": categoria,
            "Transação": tipo_transacao,
            "Título": linhas[3] if len(linhas) > 3 else linhas[0],
            "Descrição": " | ".join(linhas[:2]),
            "Preço": preco,
            "Área (m²)": area,
            "Preço por M2": preco_por_m2,
            "Link": elemento.select_one("a[href*='/imovel/']")["href"],
        }
    except Exception as e:
        logger.error(f"Erro ao extrair informações: {e}")
        return None


def salvar_para_excel(dados, nome_arquivo):
    """Salva os dados coletados em um arquivo Excel."""
    df = pd.DataFrame(dados)
    with pd.ExcelWriter(nome_arquivo, engine="xlsxwriter") as writer:
        df.to_excel(writer, index=False, sheet_name="Dados Imóveis")
        for idx, coluna in enumerate(df.columns):
            max_largura = max(df[coluna].astype(str).apply(len).max(), len(coluna)) + 2
            writer.sheets["Dados Imóveis"].set_column(idx, idx, max_largura)


def coletar_dados(categoria, url):
    """Executa o scraping de todas as páginas com Selenium."""
    driver = configurar_driver(headless=True)
    resultados = []
    try:
        if carregar_pagina(driver, url):
            tipo_transacao = "Venda" if "comprar" in url else "Aluguel"
            pagina_atual = 1
            while True:
                logger.info(f"Processando página {pagina_atual}")
                resultados.extend(processar_pagina(driver, categoria, tipo_transacao))
                if not clicar_no_proximo(driver, pagina_atual + 1):
                    break
                pagina_atual += 1
    finally:
        driver.quit()
    return resultados


def principal():
    """Função principal para iniciar o scraping."""
    pasta_saida = os.path.join(os.getcwd(), "imoveis_scraped_selenium")
    os.makedirs(pasta_saida, exist_ok=True)
    data_hoje = datetime.now().strftime("%Y-%m-%d")

    for categoria, url in CONFIGURACOES.items():
        logger.info(f"Iniciando scraping para categoria: {categoria}")
        dados_categoria = coletar_dados(categoria, url)
        if dados_categoria:
            tipo_transacao, tipo_imovel = categoria.split(" - ")
            nome_arquivo = (
                f"{tipo_imovel.lower()}_{tipo_transacao.lower()}_{data_hoje}.xlsx"
            )
            caminho_arquivo = os.path.join(pasta_saida, nome_arquivo)
            salvar_para_excel(dados_categoria, caminho_arquivo)

    logger.info("Scraping completo.")


if __name__ == "__main__":
    principal()
