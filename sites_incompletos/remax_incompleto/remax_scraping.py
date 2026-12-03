from selenium import webdriver
from selenium.webdriver.chrome.service import Service as ChromeService
from selenium.webdriver.common.by import By
from selenium.webdriver.support.ui import WebDriverWait
from selenium.webdriver.support import expected_conditions as EC
from webdriver_manager.chrome import ChromeDriverManager
import pandas as pd
import time

# Configurar o driver do Selenium (o site novo carrega sem proxy)
service = ChromeService(executable_path=ChromeDriverManager().install())
options = webdriver.ChromeOptions()
options.add_argument('--headless')  # Executar em modo headless
options.add_argument('--no-sandbox')
options.add_argument('--disable-dev-shm-usage')
driver = webdriver.Chrome(service=service, options=options)

# URL inicial: venda (TransactionTypeUID=261) no estado de São Paulo (Province=9523)
url = 'https://www.remax.com.br/listings?Province=9523&ProvinceNM=9523-S%C3%A3o+Paulo&ListingClass=-1&TransactionTypeUID=261'
driver.get(url)

lista_de_imoveis = []

# Definir o número de páginas para processar
num_paginas = 9


def atributo(imovel, rotulo):
    # Atributos vêm como aria-label: "Dormitórios: 4", "Banheiros: 4", "Ambientes Totais 11", "Área M² 300,30"
    elementos = imovel.find_elements(By.CSS_SELECTOR, f'[aria-label^="{rotulo}"] p')
    return elementos[0].get_attribute('textContent').strip() if elementos else None


def texto(imovel, testid):
    elementos = imovel.find_elements(By.CSS_SELECTOR, f'[data-testid="{testid}"]')
    return elementos[0].text.strip() if elementos else None


for pagina in range(1, num_paginas + 1):
    print(f'Processando página: {pagina}')

    try:
        # Esperar os imóveis carregarem
        WebDriverWait(driver, 15).until(
            EC.presence_of_element_located((By.CSS_SELECTOR, 'div.listing-card'))
        )
        time.sleep(3)  # a lista é renderizada de novo logo após carregar (evita stale element)

        # Coletar os imóveis da página
        imoveis = driver.find_elements(By.CSS_SELECTOR, 'div.listing-card')
        primeiro_link = None

        for imovel in imoveis:
            try:
                link = imovel.find_element(By.CSS_SELECTOR, 'a[data-testid="listing-card-info-link"]').get_attribute('href')
                primeiro_link = primeiro_link or link
                tipo_imovel = texto(imovel, 'listing-card-property-type')
                endereco = texto(imovel, 'listing-card-address')
                titulo = f'{tipo_imovel} - {endereco}'
                preco = texto(imovel, 'card-first-price')
                area = atributo(imovel, 'Área')
                area = area.split(',')[0] if area else None  # "300,30" -> 300
                quartos = atributo(imovel, 'Dormitórios')
                banheiros = atributo(imovel, 'Banheiros')
                ambientes_totais = atributo(imovel, 'Ambientes Totais')

                # Adicionando informações na lista de imóveis
                lista_de_imoveis.append([
                    titulo, link, preco, tipo_imovel, area, quartos, banheiros, ambientes_totais
                ])

            except Exception as e:
                print(f"Erro ao processar imóvel: {e}")

        if pagina == num_paginas:
            break

        # Clicar no botão para a próxima página e esperar a lista mudar
        next_button = driver.find_element(By.CSS_SELECTOR, 'button[aria-label="Go to next page"]')
        driver.execute_script("arguments[0].click();", next_button)
        WebDriverWait(driver, 15).until(
            lambda d: d.find_element(By.CSS_SELECTOR, 'a[data-testid="listing-card-info-link"]').get_attribute('href') != primeiro_link
        )

    except Exception as e:
        print(f"Erro ao processar página {pagina}: {e}")
        break

# Fechar o navegador
driver.quit()

# Criar DataFrame
df_imovel = pd.DataFrame(lista_de_imoveis, columns=['Título', 'Link', 'Preço', 'Tipo Imóvel', 'Área', 'Quartos', 'Banheiros', 'Ambientes Totais'])

# Remover duplicatas com base na coluna 'Link'
df_imovel = df_imovel.drop_duplicates(subset='Link')

# Função para limpar e converter colunas numéricas
def limpar_conversao_numerica(coluna):
    return pd.to_numeric(coluna.str.replace(r'\D', '', regex=True), errors='coerce')

# Aplicar função de limpeza nas colunas numéricas
df_imovel['Preço'] = limpar_conversao_numerica(df_imovel['Preço'])
df_imovel['Área'] = limpar_conversao_numerica(df_imovel['Área'])
df_imovel['Quartos'] = limpar_conversao_numerica(df_imovel['Quartos'])
df_imovel['Banheiros'] = limpar_conversao_numerica(df_imovel['Banheiros'])
df_imovel['Ambientes Totais'] = limpar_conversao_numerica(df_imovel['Ambientes Totais'])

# Remover imóveis sem preço ou área
df_imovel = df_imovel.dropna(subset=['Preço', 'Área'])

# Adicionar coluna M2
df_imovel['M2'] = df_imovel['Preço'] / df_imovel['Área']

# Exibir DataFrame final
print(df_imovel)

# Salvar DataFrame em um arquivo Excel
df_imovel.to_excel('remax_imoveis.xlsx', index=False)
print("Arquivo Excel salvo com sucesso.")
