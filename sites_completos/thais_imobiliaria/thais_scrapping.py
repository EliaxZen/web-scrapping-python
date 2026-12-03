import json
import re

import pandas as pd
import requests
from tqdm import tqdm
from distrito_federal_setor import setores
from pathlib import Path

URL_BUSCA = "https://thaisimobiliaria.com.br/busca?finalidade=aluguel&page={}"
URL_BASE = "https://thaisimobiliaria.com.br"

def extrair_setor(titulo):
    palavras = titulo.split()
    palavras_upper = [palavra.upper() for palavra in palavras]
    for palavra in palavras_upper:
        if palavra in setores:
            return palavra
    return "OUTRO"

def extrair_imoveis_pagina(pagina):
    """O site novo (Next.js) traz os imóveis da página no payload self.__next_f, um objeto por "Codigo"."""
    resposta = requests.get(URL_BUSCA.format(pagina), timeout=30)
    resposta.raise_for_status()
    partes = re.findall(r'self\.__next_f\.push\(\[1,"(.*?)"\]\)</script>', resposta.text, re.S)
    payload = "".join(json.loads('"' + parte + '"') for parte in partes)
    decoder = json.JSONDecoder()
    imoveis = {}
    for achado in re.finditer(r'\{"Codigo":"', payload):
        imovel = decoder.raw_decode(payload, achado.start())[0]
        imoveis.setdefault(imovel["Codigo"], imovel)
    links = dict(re.findall(r'href="(/imovel/[^"]*-([A-Z]+\d+))"', resposta.text))
    links = {codigo: link for link, codigo in links.items()}
    return [(imovel, URL_BASE + links.get(codigo, f"/imovel/{codigo}")) for codigo, imovel in imoveis.items()]

def scrape_imoveis(num_paginas):
    lista_de_imoveis = []
    for pagina in tqdm(range(1, num_paginas + 1), desc="Páginas"):
        imoveis = extrair_imoveis_pagina(pagina)
        if not imoveis:
            break
        for imovel, link in imoveis:
            if imovel.get("Status") != "Aluguel" or link in [i[2] for i in lista_de_imoveis]:
                continue
            titulo_text = ", ".join(p for p in (imovel.get("Endereco"), imovel.get("Bairro"), imovel.get("Cidade")) if p)
            preco = imovel.get("ValorLocacaoPromocional") or imovel.get("ValorLocacao")
            metro_text = imovel.get("AreaPrivativa") or imovel.get("AreaTotal")
            lista_de_imoveis.append([
                titulo_text, imovel.get("Categoria"), link, preco, metro_text,
                imovel.get("Dormitorios") or 0, imovel.get("Suites") or 0,
                imovel.get("TotalBanheiros") or 0, imovel.get("Vagas") or 0,
                extrair_setor(titulo_text),
            ])
    return lista_de_imoveis

def salvar_excel(dataframe):
    arquivo_saida = Path(__file__).resolve().parents[2] / "dados" / "thais_imobiliaria" / "thais_imobiliaria_aluguel.xlsx"
    arquivo_saida.parent.mkdir(parents=True, exist_ok=True)
    dataframe.to_excel(arquivo_saida, index=False)

def main(num_paginas):
    lista_de_imoveis = scrape_imoveis(num_paginas)

    df_imovel = pd.DataFrame(
        lista_de_imoveis,
        columns=["Título", "Tipo", "Link", "Preço", "Metro Quadrado", "Quarto", "Suite", "Banheiro", "Vaga", "Setor"]
    )

    df_imovel["Preço"] = pd.to_numeric(df_imovel["Preço"], errors="coerce")
    df_imovel["Metro Quadrado"] = pd.to_numeric(df_imovel["Metro Quadrado"], errors="coerce")
    df_imovel["Quarto"] = pd.to_numeric(df_imovel["Quarto"], errors="coerce")
    df_imovel["Suite"] = pd.to_numeric(df_imovel["Suite"], errors="coerce")
    df_imovel["Banheiro"] = pd.to_numeric(df_imovel["Banheiro"], errors="coerce")
    df_imovel["Vaga"] = pd.to_numeric(df_imovel["Vaga"], errors="coerce")

    if df_imovel.isnull().values.any():
        print("Existem valores nulos no DataFrame. Lidar com eles conforme necessário.")

    df_imovel["M2"] = df_imovel["Preço"] / df_imovel["Metro Quadrado"]
    df_imovel[["Quarto", "Suite", "Banheiro", "Vaga", "M2"]] = df_imovel[["Quarto", "Suite", "Banheiro", "Vaga", "M2"]].fillna(0)

    salvar_excel(df_imovel)

    print(df_imovel)

if __name__ == "__main__":
    NUM_PAGINAS = 5  # 12 imóveis por página
    main(NUM_PAGINAS)
