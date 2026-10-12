# web-scrapping-python

Scripts de coleta de anúncios de imóveis. Cada site tem a própria pasta. As planilhas ficam separadas dos scripts.

## Pastas

- `sites_completos/` — coletas que já rodaram até o fim. Uma pasta por imobiliária ou portal.
- `sites_incompletos/` — coletas ainda em ajuste. A do Zap fica em `zap_imoveis_incompleto` e grava o CSV nessa mesma pasta.
- `dados/` — planilhas geradas, uma pasta por site. `dados/setores/` guarda a lista de setores do Distrito Federal e de Goiás.
- `testes/` — experimentos. `olx` e `geolocalizacao`.

Os scripts que antes salvavam em outro computador agora gravam em `dados/`.
