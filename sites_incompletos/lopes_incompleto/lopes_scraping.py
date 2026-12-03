import requests
from bs4 import BeautifulSoup
import pandas as pd

lista_de_imoveis = []
links_processados = set()

for pagina in range(1, 10):
    print(f'Processando página: {pagina}')
    url = f'https://www.lopes.com.br/busca/venda/br/sp/sao-paulo/pagina/{pagina}?estagio=real_estate&estagio=real_estate_parent&placeId=ChIJ0WGkg4FEzpQRrlsz_whLqZs'
    resposta = requests.get(url)
    conteudo = resposta.content

    site = BeautifulSoup(conteudo, 'html.parser')
    imoveis = site.select('div.card')  # layout novo: classes sem "ng-star-inserted" e sem ícones lps-icon-*

    for imovel in imoveis:
        try:
            link_elem = imovel.find('a')
            link = 'https://www.lopes.com.br' + link_elem['href']
            if link in links_processados:
                continue

            img = link_elem.find('img', alt=True)
            tipo_imovel_elem = imovel.find('h2', class_='type')
            tipo_imovel = tipo_imovel_elem.text.strip() if tipo_imovel_elem else None
            titulo = (img['alt'] if img else None) or tipo_imovel

            preco_elem = imovel.find('p', class_='price')
            preco = preco_elem.text.strip() if preco_elem else None

            localizacao_elem = imovel.find('span', class_='location')
            localizacao = localizacao_elem.text.strip() if localizacao_elem else None

            # Atributos: "128m²", "3 quartos", "3 banheiros", "1 vaga"
            area = quartos = banheiros = garagens = None
            atributos = imovel.find('ul', class_='attributes')
            for item in atributos.find_all('li') if atributos else []:
                texto = item.text.strip().lower()
                if 'm²' in texto:
                    area = texto.replace('m²', '')
                elif 'quarto' in texto:
                    quartos = texto
                elif 'banheiro' in texto:
                    banheiros = texto
                elif 'vaga' in texto:
                    garagens = texto

            lista_de_imoveis.append([
                titulo, link, preco, tipo_imovel, localizacao, area, quartos, banheiros, garagens
            ])

            # Adicionar o link ao conjunto de links processados
            links_processados.add(link)
        except Exception as e:
            print(f"Erro ao processar imóvel: {e}")

# Criar DataFrame
df_imovel = pd.DataFrame(lista_de_imoveis, columns=[
    'Título', 'Link', 'Preço', 'Tipo Imóvel', 'Localização', 'Área', 'Quartos', 'Banheiros', 'Garagens'
])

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
df_imovel['Garagens'] = limpar_conversao_numerica(df_imovel['Garagens'])

# Remover imóveis sem preço ou área
df_imovel = df_imovel.dropna(subset=['Preço', 'Área'])

# Adicionar coluna M2
df_imovel['M2'] = df_imovel['Preço'] / df_imovel['Área']

# Exibir DataFrame final
print(df_imovel)

# Salvar DataFrame em um arquivo Excel
df_imovel.to_excel('lopes_imoveis.xlsx', index=False)
print(resposta)
