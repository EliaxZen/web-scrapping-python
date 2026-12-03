from selenium import webdriver
from selenium.webdriver.common.by import By
from selenium.webdriver.chrome.service import Service as ChromeService
from webdriver_manager.chrome import ChromeDriverManager
from selenium.webdriver.chrome.options import Options
import pandas as pd
import time
import re

# Configurar opções do Chrome
chrome_options = Options()
chrome_options.add_argument("--headless")  # Executar em modo headless (sem interface gráfica)
chrome_options.add_argument("--disable-gpu")
chrome_options.add_argument("--no-sandbox")

# Configurar o driver do Chrome
service = ChromeService(ChromeDriverManager().install())
driver = webdriver.Chrome(service=service, options=chrome_options)

# URL base com a variável de paginação
base_url = "https://www.vogelhausimoveis.com.br/imoveis/venda/canoas/-/-/-?filtros&min=0&max=8500000&ordem=desc-valor&pagination={}"

# Quantidade máxima de páginas para scraping
max_pages = 49

# Lista para armazenar dados extraídos
imoveis = []

# Função para limpar dados numéricos
def limpar_dados(dado):
    return re.sub(r'\D', '', dado)  # Remove todos os caracteres não numéricos

# Função para extrair informações de um imóvel
# As classes do site são CSS modules com hash que muda a cada deploy: buscar pelo prefixo do nome.
# Os cards vêm em dois layouts (CardApartament e CardApartamentHorizontal), por isso o parse é pelo texto.
def extrair_info(imovel):
    try:
        links = imovel.find_elements(By.TAG_NAME, 'a')
        if not links:  # o seletor por prefixo também pega o contêiner da lista, que não é um card
            return None
        link = links[0].get_attribute('href')  # já vem absoluto
        texto = imovel.text

        precos = re.findall(r'R\$\s*([\d.]+)', texto)
        preco = limpar_dados(precos[-1]) if precos else None  # com desconto, o último é o preço atual

        tipo_imovel_tag = imovel.find_elements(By.CSS_SELECTOR, "[class*='CardApartament_txt'], [class*='_property_type']")
        tipo_imovel = tipo_imovel_tag[0].text.strip() if tipo_imovel_tag else None

        endereco_tag = imovel.find_elements(By.CSS_SELECTOR, "[class*='CardApartament_address'], [class*='_location_badge']")
        endereco = endereco_tag[-1].text.strip() if endereco_tag else None  # no card horizontal o 1º badge é o tipo de negócio

        def numero(padrao):
            achado = re.search(padrao, texto, re.IGNORECASE)
            return int(achado.group(1)) if achado else 0

        quartos = numero(r'(\d+)\s*Quartos?')
        suites = numero(r'(\d+)\s*Su[íi]tes?')
        banheiros = numero(r'(\d+)\s*Banheiros?')
        vagas = numero(r'(\d+)\s*Vagas?')
        area_achada = re.search(r'([\d.]+)(?:,\d+)?\s*m²', texto)
        area = limpar_dados(area_achada.group(1)) if area_achada else 0

        return {
            'Link': link,
            'Preco': preco,
            'Tipo_imovel': tipo_imovel,
            'Endereco': endereco,
            'Quartos': quartos,
            'Suites': suites,
            'Vagas': vagas,
            'Banheiros': banheiros,
            'Area': area
        }
    except Exception as e:
        print(f"Erro ao extrair informações: {e}")
        return None

# Função principal de scraping
def scrape_vogelhaus(pages):
    for page in range(1, pages + 1):
        print(f"Scraping página {page}...")
        try:
            driver.get(base_url.format(page))
            time.sleep(3)  # Espera para garantir que a página carregue completamente

            # Selecionando todos os cards de imóveis
            imoveis_divs = driver.find_elements(By.CSS_SELECTOR, "[class*='ListPiecesProperties_card']")
            print(f"Número de imóveis encontrados na página {page}: {len(imoveis_divs)}")

            for imovel in imoveis_divs:
                info = extrair_info(imovel)
                if info:
                    imoveis.append(info)

            # Pausa para evitar sobrecarga no servidor
            time.sleep(2)

        except Exception as e:
            print(f"Erro ao acessar a página {page}: {e}")
            break

# Executando o scraping
scrape_vogelhaus(max_pages)

# Fechar o driver
driver.quit()

# Verificando se a lista de imóveis contém dados
if imoveis:
    # Convertendo a lista de imóveis para um DataFrame do pandas
    df = pd.DataFrame(imoveis)

    # Convertendo colunas numéricas para inteiros ou floats
    df['Preco'] = pd.to_numeric(df['Preco'], errors='coerce')
    df['Quartos'] = pd.to_numeric(df['Quartos'], errors='coerce')
    df['Suites'] = pd.to_numeric(df['Suites'], errors='coerce')
    df['Vagas'] = pd.to_numeric(df['Vagas'], errors='coerce')
    df['Banheiros'] = pd.to_numeric(df['Banheiros'], errors='coerce')
    df['Area'] = pd.to_numeric(df['Area'], errors='coerce')

    # Removendo linhas onde Preco ou Area sejam 0, nulos ou vazios
    df = df.dropna(subset=['Preco', 'Area'])
    df = df[(df['Preco'] != 0) & (df['Area'] != 0)]

    # Adicionar nova coluna 'M2' e calcular a divisão
    df['M2'] = df['Preco'] / df['Area']
    
    # Salvando os dados em um arquivo Excel
    df.to_excel('Imoveis_Vogelhaus.xlsx', index=False)
    print("Dados salvos em 'Imoveis_Vogelhaus.xlsx'")
else:
    print("Nenhum dado foi extraído.")
