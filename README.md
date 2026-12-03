# ⚡ Motor Preditivo Horário de Carga Elétrica & Auditoria Renovável — Brasil (MLOps V2.0)

Pipeline autônomo de **previsão horária de carga elétrica** e **auditoria termo-higrométrica e de geração renovável (Eólica e Solar FV)** cobrindo as **5 regiões geográficas** e as **27 Unidades da Federação (UFs)** do Brasil.

Desenvolvido por **Anderson Martins Lorenzoni** no âmbito do **Projeto Integrador II — Curso Superior de Tecnologia em Eletrônica Industrial (IFSC)**.

> 🌐 **Portal Interativo (GitHub Pages):** `https://lorenzonia.github.io/brazil-grid-load-forecast-mlops/` *(atualizado automaticamente todos os dias via GitHub Actions)*

---

## 🎯 Visão Geral

O sistema integra bases oficiais do **ONS**, indicadores socioeconômicos e geográficos do **IBGE** e séries meteorológicas horárias ponderadas do **Open-Meteo**, operando ponta a ponta sem servidor back-end dedicado:

* **Descoberta automática de polos geo-industriais** (até 8 municípios por UF) via APIs SIDRA e Malhas do IBGE.
* **Motor preditivo híbrido horário** baseado em Ensemble (**Random Forest + XGBoost**) com **ponderação temporal exponencial** e **Filtro de Kalman 1D causal** calibrado fora da amostra.
* **Benchmark operacional oficial** contra a **Carga de Energia Programada do ONS** (API semi-horária agregada em 1h) e contra o **Baseline Sazonal Ingênuo (Lag-168h)**.
* **Governança de Congelamento Duplo no AWS S3**, travando tanto as previsões emitidas quanto a Carga Programada do ONS antes da consolidação, com proteção explícita contra sobrescrita acidental (`ALLOW_BOOTSTRAP_MEMORIA=false`).
* **Auditoria estadual de clima e renováveis (27 UFs)** em 200 DPI + **Portal Web SPA Interativo** (Plotly.js em 4 abas) + **Boletim Executivo SMTP**.

---

## 🏗️ Arquitetura do Pipeline MLOps

```text
0_config_polos_ibge_v2.py   ──▶  Malha geo-industrial (IBGE SIDRA + Malhas / Open-Meteo Geo)
            │
            ▼
1_auto_cross_data_v2.py     ──▶  Carga ONS + Clima em lotes + RF/XGB Ponderado + Kalman 1D OOS + S3
            │
            ▼
2_analise_geracao_v2.py     ──▶  Geração Eólica/Solar ONS Tipo 2 + Clima 27 UFs + Painéis 200 DPI
            │
            ▼
3_notificador_smtp_v2.py    ──▶  Portal SPA Interativo (index.html / GitHub Pages) + E-mail SMTP
```

### Módulos do Repositório

| Arquivo | Responsabilidade |
| :--- | :--- |
| `pipeline_core_v2.py` | Biblioteca compartilhada: carregamento seguro de configuração (`Env Vars > config_local.json`), relógio operacional em `America/Sao_Paulo` (`agora_brt`), escrita local atômica (CSV/JSON), sincronização S3 com tratamento de 404 vs. erro transitório, backoff HTTP (`429`/`5xx`), calendário ponderado por UF (`peso_geo`), conversão semi-horária ONS (`UTC -> BRT`) e reindexação em grade horária contínua. |
| `0_config_polos_ibge_v2.py` | Consulta a API SIDRA/IBGE (população e VAB industrial) e a API de Malhas Geográficas para eleger até 8 polos por UF, calcular `peso_uf` e `peso_geo` com fórmula unificada e particionar em lotes de até 12 cidades para o Open-Meteo. |
| `1_auto_cross_data_v2.py` | Motor preditivo multi-região (Sul, Sudeste, Centro-Oeste, Nordeste e Norte). Mescla Archive e Forecast com prioridade estrita `Archive > Forecast`, gera 27 features causais, treina o ensemble ponderado, aplica o Filtro de Kalman 1D OOS, gerencia a Memória Congelada S3 e renderiza os painéis regionais em 200 DPI. |
| `2_analise_geracao_v2.py` | Processa `GERACAO_USINA-2` (ONS Tipo 2) e o Open-Meteo Forecast (vento a 100 m, irradiação, nebulosidade, temperatura, umidade e chuva) com validação horária (`Peso_Ok >= 0.99`), gerando painéis triplos indicativos para as 27 UFs com horizonte alinhado 1:1 à Carga Programada do ONS. |
| `3_notificador_smtp_v2.py` | Compila o portal web interativo (`DATA_SET_V2/index.html` com Plotly.js em 4 abas), o preview local e envia o boletim executivo por e-mail via SMTP. |
| `.github/workflows/mlops_pipeline.yml` | Orquestração diária automática (`15:00 UTC / 12:00 BRT`) e manual (`workflow_dispatch`), além do deploy automático no GitHub Pages. |

---

## 🧠 Modelagem e Rigor Metodológico

* **Ensemble Tabular Ponderado (27 features):** 40% `RandomForestRegressor` (300 árvores) + 60% `XGBRegressor` (450 estimadores, com fallback nativo em `HistGradientBoostingRegressor`), treinados com `sample_weight` exponencial de **meia-vida de 180 dias** sobre séries históricas contínuas (> 2 anos).
* **Calendário Operativo Ponderado por UF:** feriados nacionais e estaduais das 27 UFs ponderados por `peso_geo`, evitando que feriados locais zerem a carga regional.
* **Filtro de Kalman 1D Causal (Fora da Amostra):** acompanha o resíduo médio diário OOS (`Carga_MW - Pred_Base_OOS`), ignorando dias atípicos (peso de feriado/ponte ≥ 35% ou Carnaval). O ruído de medição (`sigma_R`) é estimado via MAD robusto exclusivamente sobre resíduos OOS anteriores ao corte, com razão fixa `Q/R = 0,25²` (ganho estacionário `K ≈ 0,22`) e clipping em `±2,5 sigma_R`. Para o horizonte futuro, o estado do Kalman é calibrado sobre uma janela OOS recente de 7 dias para evitar dupla correção sobre o modelo de produção.
* **Avaliação Out-of-Sample (720h / 30 dias):** calcula MAPE 24h, MAE, RMSE e MAPE Ponta (`18h–21h`) sobre a Memória Congelada S3 (complementada por holdout temporal estritamente causal sem vazamento de P65/P25 ou `sigma_R`), reportando separadamente a cobertura congelada S3 e a cobertura oficial da Carga Programada ONS.
* **Submercado SE/CO:** como o ONS publica Sudeste/Centro-Oeste de forma agregada, a série é desagregada proporcionalmente ao score geo-industrial dos polos mapeados em cada região.
* **Caráter Indicativo da Aba 2 (Renováveis):** as projeções futuras estaduais de Eólica (lei de potência `v^2.5` do vento a 100 m, com teto em 115% do pico histórico recente) e Solar FV têm caráter indicativo. Eventuais descontinuidades no marco de corte refletem a transição entre geração real despachada (sujeita a *curtailment*, restrições de transmissão e manutenção) e potencial meteorológico nos polos urbanos/industriais, sendo preservadas sem suavização artificial.

---

## 🚀 Execução Local

### 1. Pré-requisitos e Instalação

```bash
python -m venv .venv
# Windows (PowerShell):
.venv\Scripts\Activate.ps1
# Linux / macOS:
source .venv/bin/activate

pip install --upgrade pip
pip install -r requirements.txt
```

### 2. Configuração Local (Opcional)

O repositório não versiona credenciais nem caches (`config_local.json` e `DATA_SET_V2/` estão no `.gitignore`).
Para rodar localmente com S3 ou SMTP, copie o arquivo modelo e preencha apenas os campos desejados:

```bash
cp config_local.example.json config_local.json
```

> Sem `AWS_BUCKET_NAME` preenchido, o pipeline roda 100% em disco local (`DATA_SET_V2/`). Sem credenciais `EMAIL_*`, o Script 3 roda em modo *dry-run* gerando apenas o `index.html` e o preview HTML.

### 3. Executando o Pipeline

Para testar rapidamente apenas na **Região Sul** (PowerShell):

```powershell
$env:ONS_SUBSISTEMA="SUL"
python 0_config_polos_ibge_v2.py
python 1_auto_cross_data_v2.py
python 2_analise_geracao_v2.py
python 3_notificador_smtp_v2.py
Remove-Item Env:ONS_SUBSISTEMA
```

Para rodar no **Brasil inteiro (5 Regiões / 27 UFs)**:

```bash
python 0_config_polos_ibge_v2.py
python 1_auto_cross_data_v2.py
python 2_analise_geracao_v2.py
python 3_notificador_smtp_v2.py
```

Após a execução, abra `DATA_SET_V2/index.html` no navegador.

---

## ⚙️ Automação no GitHub Actions

O workflow `.github/workflows/mlops_pipeline.yml` executa diariamente às **15:00 UTC (12:00 BRT)** e suporta disparo manual (`workflow_dispatch`) com dois controles:

* `atualizar_ibge` (`false` por padrão): força o recálculo completo das malhas nas APIs do IBGE (Script 0).
* `allow_bootstrap_memoria` (`false` por padrão): autoriza a criação inicial da Memória Congelada no S3 a partir do zero (usar apenas no 1º bootstrap).

### Secrets Necessários no Repositório

| Secret | Descrição |
| :--- | :--- |
| `AWS_ACCESS_KEY_ID` | Chave de acesso IAM com permissão de leitura/escrita no bucket S3 |
| `AWS_SECRET_ACCESS_KEY` | Chave secreta IAM correspondente |
| `AWS_REGION` | Região AWS do bucket (ex.: `us-east-1`, `sa-east-1`) |
| `AWS_BUCKET_NAME` | Nome do bucket S3 do Data Lake V2 |
| `AWS_S3_PREFIX_V2` | Prefixo de pasta no S3 (ex.: `energia_brasil_v2`) |
| `SMTP_SERVER` | Servidor SMTP (ex.: `smtp.gmail.com`) |
| `SMTP_PORT` | Porta SMTP (`587` para STARTTLS ou `465` para SSL) |
| `EMAIL_REMETENTE` | Endereço de e-mail remetente |
| `EMAIL_SENHA` | Senha de aplicativo (App Password) do provedor SMTP |
| `EMAIL_DESTINATARIO` | Destinatário(s) separados por vírgula |

---

## 📚 Fontes de Dados e Créditos

* **ONS (Operador Nacional do Sistema Elétrico — Dados Abertos):** Curva de Carga Horária (`CURVA_CARGA`), Carga de Energia Programada (`apicarga.ons.org.br/prd/cargaprogramada`) e Geração por Usina (`GERACAO_USINA-2`).
* **IBGE:** API SIDRA (Estimativas Populacionais / Censo e PIB/VAB Municipal) e API de Malhas Geográficas.
* **Open-Meteo:** Historical Weather API, Weather Forecast API e Geocoding API (licença **CC BY 4.0** para uso não comercial).

---

## 👤 Autor

**Anderson Martins Lorenzoni**
Instituto Federal de Santa Catarina (IFSC) — Florianópolis/SC
