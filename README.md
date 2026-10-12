# web-scrapping-python

Scripts de coleta de anúncios de imóveis. Cada site tem a própria pasta. As planilhas ficam separadas dos scripts.

## Pastas

- `sites_completos/` — coletas que já rodaram até o fim. Uma pasta por imobiliária ou portal.
- `sites_incompletos/` — coletas ainda em ajuste. Os scripts do Zap ficam em `zap_imoveis_incompleto`.
- `dados/` — planilhas e arquivos gerados, uma pasta por site. A coleta do Zap fica em `dados/zap`. `dados/setores/` guarda a lista de setores do Distrito Federal e de Goiás.
- `testes/` — experimentos. `olx` e `geolocalizacao`.

Os scripts que antes salvavam em outro computador agora gravam em `dados/`.
