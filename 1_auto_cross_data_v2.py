"""
=============================================================================
 INSTITUTO FEDERAL DE SANTA CATARINA - IFSC
 PROJETO INTEGRADOR II (Versão 2.0 - Arquitetura Horária MLOps Nacional)
 ALUNO: Anderson Martins Lorenzoni

 Script 1/3: 1_auto_cross_data_v2.py
 Descrição: Motor Preditivo Híbrido Horário Adaptativo Multi-Região
            (SUL, SUDESTE, CENTRO_OESTE, NORDESTE e NORTE).
            - Integrado a 'pipeline_core_v2.py' com relógio BRT ('agora_brt'),
              escrita atômica (CSV/JSON) e trava de governança S3
              ('ALLOW_BOOTSTRAP_MEMORIA'): quando o S3 está ativo e o bootstrap
              não é autorizado explicitamente, a ausência da Memória Congelada
              aborta a execução antes de qualquer sobrescrita.
            - Prioridade estrita Archive > Forecast no cache climático (evita
              sobrescrever reanálise histórica por previsão operacional) e
              validação de cobertura horária de pesos (Peso_Ok >= 0.99).
            - Isolamento temporal rigoroso (zero vazamento de P65/P25 nos
              blocos OOS de 60d, 30d e 7d; predição segura contra NaN;
              avaliação estritamente com Carga_MW > 0).
            - Arquitetura Híbrida: Ensemble Tabular (Random Forest + XGBoost,
              com fallback em HistGradientBoostingRegressor) com Ponderação
              Temporal Exponencial (sample_weight, meia-vida 180 dias) +
              Filtro de Kalman 1D Causal de Nível Local (sigma_R estimado fora
              da amostra via MAD robusto; estado futuro calibrado sobre janela
              OOS recente de 7 dias para eliminar dupla correção sobre o modelo
              de produção).
            - Persistência de 'Patamar_V1_Diario' (avaliado fora da amostra)
              na Memória Congelada para consistência 1:1 com o Portal Plotly.
=============================================================================
"""

import os
import json
import time
import warnings
import requests
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt
from sklearn.ensemble import RandomForestRegressor, HistGradientBoostingRegressor
from sklearn.metrics import mean_absolute_error, mean_absolute_percentage_error, root_mean_squared_error

import pipeline_core_v2 as core

warnings.filterwarnings('ignore', category=FutureWarning)
warnings.filterwarnings('ignore', category=UserWarning, module='matplotlib')

try:
    from xgboost import XGBRegressor
    TEM_XGBOOST = True
except ImportError:
    TEM_XGBOOST = False
    print("[AVISO] Pacote 'xgboost' não encontrado. Usando HistGradientBoostingRegressor nativo.")

NOME_MOTOR_ENSEMBLE = "RF+XGB" if TEM_XGBOOST else "RF+GBM"
NOME_MOTOR_DESCRITIVO = "Random Forest + XGBoost" if TEM_XGBOOST else "Random Forest + HistGradientBoosting"

print("=" * 88)
print("1/3 - MOTOR PREDITIVO HORÁRIO ADAPTATIVO V2.0 (CARGA PROGRAMADA ONS + KALMAN OOS)")
print("=" * 88)

# ============================================================================
# 1. PARAMETRIZAÇÃO VIA PIPELINE_CORE_V2
# ============================================================================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ENV_CTX = core.inicializar_ambiente(BASE_DIR, nome_log_config=True)

PASTA_DADOS_V1 = ENV_CTX['pasta_dados_v1']
PASTA_DADOS    = ENV_CTX['pasta_dados']
REGIOES_PROCESSAR = ENV_CTX['regioes_processar']
TODAS_REGIOES_BRASIL = core.TODAS_REGIOES_BRASIL

RODANDO_NO_GITHUB_ACTIONS = ENV_CTX['rodando_github_actions']
ALLOW_BOOTSTRAP_MEMORIA   = ENV_CTX['allow_bootstrap_memoria']
S3_ATIVO                  = ENV_CTX['s3_ativo']
PAUSA_ENTRE_LOTES_SEG     = 2.5

AGORA = core.agora_brt()
ANO_ATUAL = AGORA.year
ANOS_HISTORICO = [ANO_ATUAL - 2, ANO_ATUAL - 1, ANO_ATUAL]
DATA_INICIO_HISTORICO = f"{ANO_ATUAL - 2}-12-15"

URL_API_CARGA_PROGRAMADA_ONS = "https://apicarga.ons.org.br/prd/cargaprogramada"

ARQ_JSON_POLOS_HTML   = os.path.join(PASTA_DADOS, 'V2_METADADOS_POLOS_HTML.json')
ARQ_METRICAS_NACIONAL = os.path.join(PASTA_DADOS, 'V2_RESUMO_METRICAS_NACIONAL.json')
HEADERS = core.HEADERS_HTTP

LIMIAR_FERIADO_ATIPICO = core.LIMIAR_FERIADO_ATIPICO
MEIA_VIDA_PONDERACAO_DIAS = 180.0
RAZAO_Q_R_KALMAN = 0.25

COLS_FEATURES = [
    'Hora', 'Hora_Sin', 'Hora_Cos', 'Dia_Semana', 'Mes', 'Ano_Sin', 'Ano_Cos',
    'Dia_Util_Industrial', 'Flag_Feriado', 'Flag_Ponte', 'Flag_Vespera', 'Flag_Pre_Vespera',
    'Flag_Semana_Carnaval', 'Flag_Recesso_Fim_Ano', 'Flag_Retomada',
    'Flag_Ponta', 'Flag_Cava_Solar',
    'Temp_Pond', 'Temp_Lag_3h', 'Temp_Lag_24h', 'Temp_Media_Movel_72h', 'CDH_Calor', 'HDH_Frio',
    'Radiacao_Pond', 'Umidade_Pond', 'Chuva_Pond', 'Vento_Pond'
]


def obter_caminhos_regiao(regiao):
    suf = "" if regiao == "SUL" else f"_{regiao}"
    return {
        'polos_csv':        os.path.join(PASTA_DADOS, f'V2_POLOS_{regiao}.csv'),
        'clima_cache':      os.path.join(PASTA_DADOS, f'V2_CLIMA_HORARIO{suf}_CACHE.csv'),
        'carga_cache':      os.path.join(PASTA_DADOS, f'V2_CARGA_HORARIA_ONS{suf}_CACHE.csv'),
        'programada_cache': os.path.join(PASTA_DADOS, f'V2_CARGA_PROGRAMADA_ONS{suf}_CACHE.csv'),
        'solar_cache':      os.path.join(PASTA_DADOS, f'V2_SOLAR_HORARIA_ONS{suf}_CACHE.csv'),
        'memoria_s3':       os.path.join(PASTA_DADOS, f'V2_MEMORIA_CONGELADA_HO{suf}.csv'),
        'metricas':         os.path.join(PASTA_DADOS, f'V2_RESUMO_METRICAS_HO{suf}.json'),
        'painel_png':       os.path.join(PASTA_DADOS, f'V2_1_painel_preditivo_{regiao.lower()}.png')
    }


def s3_download_v2(caminho_local, nome_objeto_s3, obrigatorio=False):
    return core.s3_download_v2(ENV_CTX, caminho_local, nome_objeto_s3, obrigatorio=obrigatorio)


def s3_upload_v2(caminho_local, nome_objeto_s3, obrigatorio=False):
    return core.s3_upload_v2(ENV_CTX, caminho_local, nome_objeto_s3, obrigatorio=obrigatorio)


# ============================================================================
# 2. CARREGAMENTO DAS MALHAS REGIONAIS E PARTIÇÃO DO SUBSISTEMA SE/CO
# ============================================================================
def carregar_malha_polos_regiao(regiao_alvo):
    caminhos = obter_caminhos_regiao(regiao_alvo)
    arq_csv = caminhos['polos_csv']
    if not os.path.exists(arq_csv):
        s3_download_v2(arq_csv, os.path.basename(arq_csv), obrigatorio=False)

    if os.path.exists(arq_csv):
        df_p = pd.read_csv(arq_csv, dtype={'cod_ibge': str})
    elif os.path.exists(ARQ_JSON_POLOS_HTML):
        with open(ARQ_JSON_POLOS_HTML, 'r', encoding='utf-8') as f:
            meta = json.load(f)
        reg_data = meta.get('regioes', {}).get(regiao_alvo)
        if not reg_data:
            raise ValueError(f"Região '{regiao_alvo}' não encontrada em {ARQ_JSON_POLOS_HTML}.")
        linhas = []
        for uf_k, uf_info in reg_data['estados'].items():
            for cid in uf_info['cidades']:
                linhas.append({
                    'regiao': regiao_alvo,
                    'subsistema_ons': reg_data.get('subsistema_ons', regiao_alvo),
                    'uf': uf_k,
                    'sigla_uf': uf_info['sigla_uf'],
                    'ranking_uf': cid['ranking_uf'],
                    'municipio': cid['municipio'],
                    'cod_ibge': str(cid['cod_ibge']),
                    'lat': float(cid['lat']),
                    'lon': float(cid['lon']),
                    'capital': bool(cid['capital']),
                    'pop_ibge': float(cid['pop_ibge']),
                    'ind_part_ibge': float(cid['ind_part_ibge']),
                    'peso_uf': float(cid['peso_uf_pct']) / 100.0,
                    'peso_geo': float(cid['peso_regiao_pct']) / 100.0,
                    'lote_api_open_meteo': int(cid.get('lote_api', 1))
                })
        df_p = pd.DataFrame(linhas)
    else:
        raise FileNotFoundError(
            f"Arquivo '{arq_csv}' não encontrado! Execute '0_config_polos_ibge_v2.py' primeiro."
        )

    soma_peso = df_p['peso_geo'].astype(float).sum()
    if soma_peso > 0:
        df_p['peso_geo'] = df_p['peso_geo'].astype(float) / soma_peso
    if 'lote_api_open_meteo' not in df_p.columns:
        df_p['lote_api_open_meteo'] = (np.arange(len(df_p)) // 12) + 1

    # Garante o subsistema ONS oficial da região (corrige eventual CSV legado do Norte)
    sub_oficial = 'SUDESTE' if regiao_alvo == 'CENTRO_OESTE' else regiao_alvo
    df_p['subsistema_ons'] = sub_oficial

    return df_p


# ============================================================================
# 3. INGESTÃO UNIFICADA ONS (CARGA VERIFICADA, CARGA PROGRAMADA E SOLAR REAL)
# ============================================================================
MAPA_CODIGOS_ONS = core.MAPA_CODIGOS_ONS
MAPA_AREA_PROGRAMADA_ONS = core.MAPA_AREA_PROGRAMADA_ONS


def sincronizar_carga_ons_todas_regioes(fator_participacao):
    caches_carga = {}
    anos_faltantes_global = set()

    for reg in REGIOES_PROCESSAR:
        cam = obter_caminhos_regiao(reg)['carga_cache']
        if not os.path.exists(cam):
            s3_download_v2(cam, os.path.basename(cam), obrigatorio=False)

        df_c = pd.DataFrame(columns=['DataHora', 'Carga_MW'])
        anos_ok = set()
        if os.path.exists(cam):
            try:
                df_lido = pd.read_csv(cam)
                if 'DataHora' in df_lido.columns and 'Carga_MW' in df_lido.columns and not df_lido.empty:
                    df_lido['DataHora'] = pd.to_datetime(df_lido['DataHora']).dt.tz_localize(None).dt.floor('h')
                    df_c = df_lido
                    for a in ANOS_HISTORICO[:-1]:
                        if (df_c['DataHora'].dt.year == a).sum() >= 24:
                            anos_ok.add(a)
            except Exception as e:
                print(f"   [AVISO CACHE CARGA {reg}] Falha ao ler '{os.path.basename(cam)}': {e}")
        caches_carga[reg] = {'df': df_c, 'anos_ok': anos_ok}
        for a in ANOS_HISTORICO:
            if a not in anos_ok:
                anos_faltantes_global.add(a)

    for ano in sorted(list(anos_faltantes_global)):
        arq_ano_local = os.path.join(PASTA_DADOS, f"CURVA_CARGA_{ano}.csv")
        precisa_baixar = (ano == ANO_ATUAL) or (not os.path.exists(arq_ano_local))

        if precisa_baixar:
            urls_candidatas = [
                f"https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/curva-carga-ho/CURVA_CARGA_{ano}.csv",
                f"https://ons-dl-prod-opendata.s3.amazonaws.com/dataset/curva-carga-ho/CURVA_CARGA_{ano}.csv"
            ]
            for url_c in urls_candidatas:
                try:
                    r = requests.get(url_c, headers=HEADERS, timeout=60)
                    if r.status_code == 200 and len(r.content) > 1000:
                        with open(arq_ano_local, 'wb') as f:
                            f.write(r.content)
                        print(f"   -> Ano {ano}: CURVA_CARGA_{ano}.csv baixado com sucesso ({len(r.content)/1024:.0f} KB).")
                        break
                except Exception as e:
                    print(f"   [AVISO] Falha ao baixar {url_c}: {e}")

        if os.path.exists(arq_ano_local):
            try:
                try:
                    df_raw = pd.read_csv(arq_ano_local, sep=';', encoding='utf-8')
                except UnicodeDecodeError:
                    df_raw = pd.read_csv(arq_ano_local, sep=';', encoding='latin1')

                col_sub = 'id_subsistema' if 'id_subsistema' in df_raw.columns else 'nom_subsistema'
                col_val = 'val_cargaenergiahomwmed' if 'val_cargaenergiahomwmed' in df_raw.columns else 'val_cargaenergiamwmed'

                df_raw['Sub_Clean'] = df_raw[col_sub].astype(str).str.strip().str.upper()
                df_raw['Carga_MW'] = pd.to_numeric(df_raw[col_val].astype(str).str.replace(',', '.', regex=False), errors='coerce')
                df_raw['DataHora'] = pd.to_datetime(df_raw['din_instante'], errors='coerce').dt.tz_localize(None).dt.floor('h')
                df_raw = df_raw[['DataHora', 'Sub_Clean', 'Carga_MW']].dropna()

                for reg in REGIOES_PROCESSAR:
                    if ano in caches_carga[reg]['anos_ok']:
                        continue
                    cods_aceitos = MAPA_CODIGOS_ONS[reg]
                    fator_reg = fator_participacao[reg]
                    df_sub = df_raw[df_raw['Sub_Clean'].isin(cods_aceitos)][['DataHora', 'Carga_MW']].copy()
                    df_sub['Carga_MW'] = (df_sub['Carga_MW'] * fator_reg).round(2)

                    if not df_sub.empty:
                        df_ant = caches_carga[reg]['df']
                        caches_carga[reg]['df'] = pd.concat([df_ant, df_sub], ignore_index=True) if not df_ant.empty else df_sub
                print(f"   -> Ano {ano}: séries horárias distribuídas para as regiões ativas.")
            except Exception as e:
                print(f"   [ERRO LEITURA] Falha ao processar {arq_ano_local}: {e}")

    resultado_carga = {}
    for reg in REGIOES_PROCESSAR:
        df_fim = caches_carga[reg]['df']
        if df_fim.empty:
            raise RuntimeError(f"Carga horária do ONS vazia para a região {reg}.")
        df_fim = df_fim.sort_values('DataHora').drop_duplicates('DataHora', keep='last')
        df_fim = df_fim[df_fim['DataHora'] >= pd.Timestamp(DATA_INICIO_HISTORICO)].copy().reset_index(drop=True)

        cam = obter_caminhos_regiao(reg)['carga_cache']
        core.salvar_csv_atomico(df_fim, cam)
        s3_upload_v2(cam, os.path.basename(cam), obrigatorio=False)
        resultado_carga[reg] = df_fim

    return resultado_carga


def consultar_carga_programada_area_ons(cod_area, dt_ini, dt_fim):
    """
    Consulta a API oficial de Carga de Energia Programada do ONS e converte a
    série semi-horária em UTC para média horária em BRT via 'pipeline_core_v2'.
    """
    blocos = []
    passo = pd.Timedelta(days=27)
    cursor = dt_ini.normalize()
    dt_fim_norm = dt_fim.normalize()

    while cursor <= dt_fim_norm:
        fim_bloco = min(cursor + passo, dt_fim_norm)
        params = {
            'dat_inicio': cursor.strftime('%Y-%m-%d'),
            'dat_fim':    fim_bloco.strftime('%Y-%m-%d'),
            'cod_areacarga': cod_area
        }
        dados = None
        for tentativa in range(1, 4):
            try:
                r = requests.get(URL_API_CARGA_PROGRAMADA_ONS, params=params, headers=HEADERS, timeout=45)
                if r.status_code == 200:
                    payload = r.json()
                    if isinstance(payload, list):
                        dados = payload
                    break
                else:
                    print(f"   [AVISO ONS PROG {cod_area}] HTTP {r.status_code} ({params['dat_inicio']}..{params['dat_fim']}, tent. {tentativa}/3).")
                    time.sleep(3.0 * tentativa)
            except Exception as e:
                print(f"   [AVISO ONS PROG {cod_area}] Erro de rede ({e}, tent. {tentativa}/3).")
                time.sleep(3.0 * tentativa)

        if dados:
            df_h = core.converter_carga_programada_semi_horaria_para_1h(pd.DataFrame(dados))
            if not df_h.empty:
                blocos.append(df_h)
        cursor = fim_bloco + pd.Timedelta(days=1)

    if not blocos:
        return pd.DataFrame(columns=['DataHora', 'Carga_Programada_MW'])

    df_tot = pd.concat(blocos, ignore_index=True)
    return df_tot.sort_values('DataHora').drop_duplicates('DataHora', keep='last').reset_index(drop=True)


def sincronizar_carga_programada_ons_todas_regioes(dt_referencia, fator_participacao):
    dt_ini_api = (dt_referencia - pd.Timedelta(days=40)).normalize()
    dt_fim_api = (max(AGORA, dt_referencia) + pd.Timedelta(days=3)).normalize()

    areas_necessarias = sorted(list({MAPA_AREA_PROGRAMADA_ONS[r] for r in REGIOES_PROCESSAR}))
    dados_por_area = {}
    for cod_area in areas_necessarias:
        df_area = consultar_carga_programada_area_ons(cod_area, dt_ini_api, dt_fim_api)
        dados_por_area[cod_area] = df_area
        if not df_area.empty:
            print(f"   -> Carga Programada ONS [{cod_area:<4}]: {len(df_area)}h obtidas "
                  f"({df_area['DataHora'].min().strftime('%d/%m')} a {df_area['DataHora'].max().strftime('%d/%m %H:%M')}).")
        else:
            print(f"   [AVISO ONS PROG] Área {cod_area} sem retorno da API. Usando cache S3 se disponível.")

    resultado_prog = {}
    for reg in REGIOES_PROCESSAR:
        cam_prog = obter_caminhos_regiao(reg)['programada_cache']
        if not os.path.exists(cam_prog):
            s3_download_v2(cam_prog, os.path.basename(cam_prog), obrigatorio=False)

        df_cache = pd.DataFrame(columns=['DataHora', 'Carga_Programada_MW'])
        if os.path.exists(cam_prog):
            try:
                df_lido = pd.read_csv(cam_prog)
                if 'DataHora' in df_lido.columns and 'Carga_Programada_MW' in df_lido.columns and not df_lido.empty:
                    df_lido['DataHora'] = pd.to_datetime(df_lido['DataHora']).dt.tz_localize(None).dt.floor('h')
                    df_cache = df_lido[['DataHora', 'Carga_Programada_MW']].dropna()
            except Exception as e:
                print(f"   [AVISO CACHE PROG {reg}] Falha ao ler '{os.path.basename(cam_prog)}': {e}")

        cod_area = MAPA_AREA_PROGRAMADA_ONS[reg]
        fator_reg = fator_participacao[reg]
        df_api = dados_por_area.get(cod_area, pd.DataFrame()).copy()
        if not df_api.empty:
            df_api['Carga_Programada_MW'] = (df_api['Carga_Programada_MW'] * fator_reg).round(2)
            df_comb = pd.concat([df_cache, df_api], ignore_index=True) if not df_cache.empty else df_api
            df_comb = df_comb.sort_values('DataHora').drop_duplicates('DataHora', keep='last').reset_index(drop=True)
            core.salvar_csv_atomico(df_comb, cam_prog)
            s3_upload_v2(cam_prog, os.path.basename(cam_prog), obrigatorio=False)
            resultado_prog[reg] = df_comb
        else:
            resultado_prog[reg] = df_cache

    return resultado_prog


def sincronizar_solar_real_ons_todas_regioes(dt_referencia, malhas_por_regiao):
    mes_atual = dt_referencia.strftime('%Y_%m')
    mes_ant = (dt_referencia.replace(day=1) - pd.Timedelta(days=1)).strftime('%Y_%m')
    meses_busca = sorted(list({mes_ant, mes_atual}))

    acum_solar_reg = {reg: [] for reg in REGIOES_PROCESSAR}

    for m_str in meses_busca:
        arq_local = os.path.join(PASTA_DADOS, f"GERACAO_USINA-2_{m_str}.csv")
        arq_v1 = os.path.join(PASTA_DADOS_V1, f"GERACAO_USINA_{m_str}.csv")

        if not os.path.exists(arq_local) and os.path.exists(arq_v1) and m_str != mes_atual:
            arq_local = arq_v1
        elif not os.path.exists(arq_local) or m_str == mes_atual:
            url_g = f"https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/geracao_usina_2_ho/GERACAO_USINA-2_{m_str}.csv"
            try:
                r_g = requests.get(url_g, headers=HEADERS, timeout=60)
                if r_g.status_code == 200 and len(r_g.content) > 1000:
                    with open(arq_local, 'wb') as f:
                        f.write(r_g.content)
                    print(f"   -> Geração Usinas ONS (GERACAO_USINA-2_{m_str}.csv) sincronizada.")
            except Exception as e:
                print(f"   [AVISO SOLAR DOWNLOAD] Falha em {url_g}: {e}")

        if os.path.exists(arq_local):
            try:
                try:
                    df_g = pd.read_csv(arq_local, sep=';', encoding='utf-8')
                except UnicodeDecodeError:
                    df_g = pd.read_csv(arq_local, sep=';', encoding='latin1')

                mask_fv = df_g['nom_tipousina'].astype(str).str.upper().str.contains('FOTOVOLTAICA')
                df_fv = df_g[mask_fv].copy()
                if not df_fv.empty:
                    df_fv['DataHora'] = pd.to_datetime(df_fv['din_instante'], errors='coerce').dt.tz_localize(None).dt.floor('h')
                    df_fv['val_geracao'] = pd.to_numeric(df_fv['val_geracao'].astype(str).str.replace(',', '.', regex=False), errors='coerce').fillna(0.0)
                    col_uf = 'id_estado' if 'id_estado' in df_fv.columns else 'nom_estado'
                    df_fv['UF_Clean'] = (
                        df_fv[col_uf].astype(str).str.upper()
                        .str.replace('Á', 'A').str.replace('Ã', 'A').str.replace('Â', 'A')
                        .str.replace('É', 'E').str.replace('Ê', 'E').str.replace('Í', 'I')
                        .str.replace('Ó', 'O').str.replace('Ô', 'O').str.replace('Ú', 'U').str.replace('Ç', 'C').str.strip()
                    )

                    for reg in REGIOES_PROCESSAR:
                        df_m = malhas_por_regiao[reg]
                        ufs_aceitas = set(df_m['sigla_uf'].str.upper().tolist() + df_m['uf'].str.upper().tolist())
                        sub_reg = df_fv[df_fv['UF_Clean'].isin(ufs_aceitas)]
                        if not sub_reg.empty:
                            agrup = sub_reg.groupby('DataHora', as_index=False)['val_geracao'].sum()
                            agrup.rename(columns={'val_geracao': 'Solar_Real_ONS_MW'}, inplace=True)
                            acum_solar_reg[reg].append(agrup)
            except Exception as e:
                print(f"   [AVISO SOLAR] Erro ao processar {arq_local}: {e}")

    resultado_solar = {}
    for reg in REGIOES_PROCESSAR:
        cam_sol = obter_caminhos_regiao(reg)['solar_cache']
        if not os.path.exists(cam_sol):
            s3_download_v2(cam_sol, os.path.basename(cam_sol), obrigatorio=False)

        if acum_solar_reg[reg]:
            df_s = pd.concat(acum_solar_reg[reg], ignore_index=True).sort_values('DataHora').drop_duplicates('DataHora', keep='last').reset_index(drop=True)
            core.salvar_csv_atomico(df_s, cam_sol)
            s3_upload_v2(cam_sol, os.path.basename(cam_sol), obrigatorio=False)
            resultado_solar[reg] = df_s
        elif os.path.exists(cam_sol):
            df_s = pd.read_csv(cam_sol)
            df_s['DataHora'] = pd.to_datetime(df_s['DataHora']).dt.tz_localize(None).dt.floor('h')
            resultado_solar[reg] = df_s
        else:
            resultado_solar[reg] = pd.DataFrame(columns=['DataHora', 'Solar_Real_ONS_MW'])

    return resultado_solar


# ============================================================================
# 4. FUNÇÕES ADAPTATIVAS (CLIMA EM LOTES, ENSEMBLE E KALMAN OOS)
# ============================================================================
def processar_json_lote_clima(dados_json, df_lote_polos):
    """
    Consolida os dados horários de um lote Open-Meteo ponderados por 'peso_geo'
    e contabiliza o peso válido por hora ('Peso_Ok') para evitar distorção
    caso algum polo retorne menos horas no bloco.
    """
    if dados_json is None:
        return None
    if isinstance(dados_json, dict):
        dados_json = [dados_json]

    df_lote_acum = None
    for (_, row_polo), bloco in zip(df_lote_polos.iterrows(), dados_json):
        if not isinstance(bloco, dict) or 'hourly' not in bloco:
            continue
        h_data = bloco['hourly']
        peso = float(row_polo['peso_geo'])
        idx_tempo = pd.to_datetime(h_data['time']).tz_localize(None).floor('h')

        df_p = pd.DataFrame({'DataHora': idx_tempo})
        t_s = pd.to_numeric(pd.Series(h_data['temperature_2m']), errors='coerce')
        r_s = pd.to_numeric(pd.Series(h_data['shortwave_radiation']), errors='coerce')
        u_s = pd.to_numeric(pd.Series(h_data['relative_humidity_2m']), errors='coerce')
        c_s = pd.to_numeric(pd.Series(h_data['precipitation']), errors='coerce')
        v_s = pd.to_numeric(pd.Series(h_data['wind_speed_10m']), errors='coerce')

        valido_h = (t_s.notna() & r_s.notna() & u_s.notna() & c_s.notna() & v_s.notna()).astype(float)
        df_p['Peso_Ok']       = valido_h * peso
        df_p['Temp_Pond']     = t_s * peso
        df_p['Radiacao_Pond'] = r_s * peso
        df_p['Umidade_Pond']  = u_s * peso
        df_p['Chuva_Pond']    = c_s * peso
        df_p['Vento_Pond']    = v_s * peso
        df_p = df_p.dropna()

        if df_lote_acum is None:
            df_lote_acum = df_p.set_index('DataHora')
        else:
            df_lote_acum = df_lote_acum.add(df_p.set_index('DataHora'), fill_value=0.0)

    return df_lote_acum.reset_index() if df_lote_acum is not None else None


def consultar_todos_lotes_open_meteo(df_polos, modo='archive', s_ini=None, s_fim=None):
    vars_ho = "temperature_2m,shortwave_radiation,relative_humidity_2m,precipitation,wind_speed_10m"
    df_soma_regional = None

    for _, grp_lote in df_polos.groupby('lote_api_open_meteo', sort=True):
        lats = ','.join(grp_lote['lat'].astype(str).tolist())
        lons = ','.join(grp_lote['lon'].astype(str).tolist())

        if modo == 'archive':
            url = (
                f"https://archive-api.open-meteo.com/v1/archive?latitude={lats}&longitude={lons}"
                f"&start_date={s_ini}&end_date={s_fim}&hourly={vars_ho}&timezone=America/Sao_Paulo"
            )
        else:
            url = (
                f"https://api.open-meteo.com/v1/forecast?latitude={lats}&longitude={lons}"
                f"&past_days=5&forecast_days=8&hourly={vars_ho}&timezone=America/Sao_Paulo"
            )

        json_resp = core.requisicao_segura_open_meteo(url, pausa_base=PAUSA_ENTRE_LOTES_SEG, max_tentativas=6, timeout=90)
        df_parc = processar_json_lote_clima(json_resp, grp_lote)
        if df_parc is None or df_parc.empty:
            raise RuntimeError(f"Falha ao obter dados climáticos ({modo}).")

        if df_soma_regional is None:
            df_soma_regional = df_parc.set_index('DataHora')
        else:
            df_soma_regional = df_soma_regional.add(df_parc.set_index('DataHora'), fill_value=0.0)

    if df_soma_regional is None or df_soma_regional.empty:
        return pd.DataFrame()

    # Filtra apenas horas com cobertura completa (>= 99% do peso regional)
    df_valid = df_soma_regional[df_soma_regional['Peso_Ok'] >= 0.99].copy()
    df_valid.drop(columns=['Peso_Ok'], inplace=True)
    return df_valid.reset_index()


def mesclar_archive_e_forecast_com_prioridade(df_base, df_forecast, dt_limite_archive):
    """
    Mescla dados de Forecast sobre a base climática preservando prioridade
    estrita para o Archive (reanálise) nas horas <= dt_limite_archive que já
    existam na base, enquanto atualiza horas posteriores com o Forecast mais
    recente.
    """
    if df_forecast is None or df_forecast.empty:
        return df_base.copy() if df_base is not None else pd.DataFrame()
    if df_base is None or df_base.empty:
        return df_forecast.sort_values('DataHora').drop_duplicates('DataHora', keep='last').reset_index(drop=True)

    horas_archive_existentes = set(df_base.loc[df_base['DataHora'] <= dt_limite_archive, 'DataHora'])
    df_fcst_filtrado = df_forecast[~df_forecast['DataHora'].isin(horas_archive_existentes)].copy()
    if df_fcst_filtrado.empty:
        return df_base.sort_values('DataHora').drop_duplicates('DataHora', keep='last').reset_index(drop=True)

    df_comb = pd.concat([df_base, df_fcst_filtrado], ignore_index=True)
    return df_comb.sort_values('DataHora').drop_duplicates('DataHora', keep='last').reset_index(drop=True)


def obter_clima_horario_regiao(regiao_nome, df_polos):
    arq_cache_clima = obter_caminhos_regiao(regiao_nome)['clima_cache']
    nome_s3 = os.path.basename(arq_cache_clima)
    if not os.path.exists(arq_cache_clima):
        s3_download_v2(arq_cache_clima, nome_s3, obrigatorio=False)

    qtd_lotes = int(df_polos['lote_api_open_meteo'].max())
    df_cache_clima = pd.DataFrame()
    dt_inicio_necessario = pd.Timestamp(DATA_INICIO_HISTORICO)
    dt_fim_archive = (AGORA - pd.Timedelta(days=2)).normalize()
    dt_limite_archive_hora = dt_fim_archive + pd.Timedelta(hours=23)

    if os.path.exists(arq_cache_clima):
        try:
            df_lido = pd.read_csv(arq_cache_clima)
            if 'DataHora' in df_lido.columns and not df_lido.empty:
                df_lido['DataHora'] = pd.to_datetime(df_lido['DataHora']).dt.tz_localize(None).dt.floor('h')
                df_cache_clima = df_lido
                horas_ate_archive = df_cache_clima.loc[df_cache_clima['DataHora'] <= dt_limite_archive_hora, 'DataHora']
                if not horas_ate_archive.empty:
                    ultima_dh_cache = horas_ate_archive.max().normalize()
                    dt_inicio_necessario = max(dt_inicio_necessario, ultima_dh_cache - pd.Timedelta(days=4))
                print(f"      -> [{regiao_nome}] Cache climático carregado ({len(df_cache_clima)}h). Atualizando Archive a partir de {dt_inicio_necessario.strftime('%d/%m/%Y')}.")
        except Exception as e:
            print(f"      [AVISO CACHE CLIMA {regiao_nome}] Falha ao ler cache local: {e}")

    passo_dias = pd.Timedelta(days=119)
    cursor_dt = dt_inicio_necessario
    while cursor_dt <= dt_fim_archive:
        fim_janela = min(cursor_dt + passo_dias, dt_fim_archive)
        s_ini = cursor_dt.strftime('%Y-%m-%d')
        s_fim = fim_janela.strftime('%Y-%m-%d')
        print(f"      -> [{regiao_nome}] Baixando Archive ({qtd_lotes} lotes): {s_ini} a {s_fim}...")
        try:
            df_fatia = consultar_todos_lotes_open_meteo(df_polos, modo='archive', s_ini=s_ini, s_fim=s_fim)
        except Exception as e:
            if not df_cache_clima.empty:
                print(f"      [AVISO FALLBACK] Archive indisponível ({e}). Seguindo com o cache existente.")
                break
            raise
        if not df_fatia.empty:
            df_cache_clima = pd.concat([df_cache_clima, df_fatia], ignore_index=True) if not df_cache_clima.empty else df_fatia
            df_cache_clima = df_cache_clima.sort_values('DataHora').drop_duplicates('DataHora', keep='last').reset_index(drop=True)
            core.salvar_csv_atomico(df_cache_clima, arq_cache_clima)
            print(f"         [OK] Checkpoint salvo ({len(df_cache_clima)}h acumuladas em {os.path.basename(arq_cache_clima)}).")
        cursor_dt = fim_janela + pd.Timedelta(days=1)

    print(f"      -> [{regiao_nome}] Consultando Forecast ({qtd_lotes} lotes | D0 a D+7)...")
    try:
        df_fut = consultar_todos_lotes_open_meteo(df_polos, modo='forecast')
    except Exception as e:
        if not df_cache_clima.empty:
            print(f"      [AVISO FALLBACK] Forecast indisponível ({e}). Seguindo com o cache existente.")
            df_fut = pd.DataFrame()
        else:
            raise
    if not df_fut.empty:
        df_cache_clima = mesclar_archive_e_forecast_com_prioridade(df_cache_clima, df_fut, dt_limite_archive_hora)
        core.salvar_csv_atomico(df_cache_clima, arq_cache_clima)
        s3_upload_v2(arq_cache_clima, nome_s3, obrigatorio=False)

    if not df_cache_clima.empty:
        return df_cache_clima
    raise RuntimeError(f"Não foi possível obter os dados climáticos horários para a região {regiao_nome}.")


def estimar_parametros_adaptativos_regiao(df_ref):
    serie_temp = df_ref['Temp_Pond'].dropna()
    ref_calor = float(np.nanpercentile(serie_temp, 65)) if len(serie_temp) > 0 else 22.0
    ref_frio  = float(np.nanpercentile(serie_temp, 25)) if len(serie_temp) > 0 else 18.0

    df_ct = df_ref[['Temp_Pond', 'Carga_MW']].dropna()
    if len(df_ct) > 24 and float(np.nanvar(df_ct['Temp_Pond'])) > 1e-6:
        cov_tc = float(np.cov(df_ct['Temp_Pond'], df_ct['Carga_MW'])[0, 1])
        var_t  = float(np.nanvar(df_ct['Temp_Pond']))
        sens_termica = cov_tc / var_t
    else:
        sens_termica = 0.0

    res_series = df_ref['Residuo_Limpo'].dropna() if 'Residuo_Limpo' in df_ref.columns else pd.Series(dtype=float)
    if len(res_series) > 48:
        autocorr_24h = float(res_series.autocorr(lag=24))
        fator_decaimento_diario = float(np.clip(autocorr_24h if np.isfinite(autocorr_24h) else 0.5, 0.1, 0.9))
    else:
        fator_decaimento_diario = 0.5

    return {
        'ref_calor': ref_calor,
        'ref_frio': ref_frio,
        'sens_termica': sens_termica,
        'fator_decaimento_diario': fator_decaimento_diario
    }


def aplicar_features_adaptativas(df_in, cal_reg, ref_calor=None, ref_frio=None):
    """
    Constrói a matriz de 27 variáveis explicativas sobre uma grade horária
    contínua (1h), garantindo deslocamentos temporais exatos e evitando
    preenchimento retroativo (bfill) com informação futura.
    """
    df_f = core.reindexar_grade_horaria(df_in, col_tempo='DataHora')
    df_f['Data'] = df_f['DataHora'].dt.normalize()
    df_f['Hora'] = df_f['DataHora'].dt.hour
    df_f['Dia_Semana'] = df_f['DataHora'].dt.dayofweek
    df_f['Mes'] = df_f['DataHora'].dt.month
    df_f['Dia_Ano'] = df_f['DataHora'].dt.dayofyear

    df_f['Hora_Sin'] = np.sin(2 * np.pi * df_f['Hora'] / 24.0)
    df_f['Hora_Cos'] = np.cos(2 * np.pi * df_f['Hora'] / 24.0)
    df_f['Ano_Sin']  = np.sin(2 * np.pi * df_f['Dia_Ano'] / 365.25)
    df_f['Ano_Cos']  = np.cos(2 * np.pi * df_f['Dia_Ano'] / 365.25)

    df_f['Flag_Feriado']         = df_f['Data'].map(cal_reg['peso_feriado']).fillna(0.0)
    df_f['Flag_Ponte']           = df_f['Data'].map(cal_reg['peso_ponte']).fillna(0.0)
    df_f['Flag_Vespera']         = df_f['Data'].map(cal_reg['peso_vespera']).fillna(0.0)
    df_f['Flag_Pre_Vespera']     = df_f['Data'].map(cal_reg['peso_pre_vespera']).fillna(0.0)
    df_f['Flag_Semana_Carnaval'] = np.where(df_f['Data'].isin(cal_reg['semana_carnaval']), 1, 0)
    df_f['Flag_Recesso_Fim_Ano'] = np.where(df_f['Data'].isin(cal_reg['recesso_fim_ano']), 1, 0)
    df_f['Dia_Util_Industrial']  = df_f['Data'].map(cal_reg['dia_util_industrial']).fillna(
        pd.Series(np.where(df_f['Dia_Semana'] < 5, 1.0, 0.0), index=df_f.index)
    )
    df_f['Flag_Retomada']        = df_f['Data'].map(cal_reg['peso_retomada']).fillna(0.0)
    df_f['Flag_Ponta']           = np.where((df_f['Hora'] >= 18) & (df_f['Hora'] <= 21), 1, 0)
    df_f['Flag_Cava_Solar']      = np.where((df_f['Hora'] >= 11) & (df_f['Hora'] <= 15), 1, 0)

    # Preenchimento estritamente causal (ffill limitado a lacunas curtas de até 2h)
    for col_cl in ['Temp_Pond', 'Radiacao_Pond', 'Umidade_Pond', 'Chuva_Pond', 'Vento_Pond']:
        if col_cl in df_f.columns:
            df_f[col_cl] = pd.to_numeric(df_f[col_cl], errors='coerce').ffill(limit=2)

    if ref_calor is None:
        ref_calor = float(np.nanpercentile(df_f['Temp_Pond'].dropna(), 65)) if df_f['Temp_Pond'].notna().any() else 22.0
    if ref_frio is None:
        ref_frio = float(np.nanpercentile(df_f['Temp_Pond'].dropna(), 25)) if df_f['Temp_Pond'].notna().any() else 18.0

    # Preenchimento estritamente causal nos lags (sem bfill futuro)
    df_f['Temp_Lag_3h']  = df_f['Temp_Pond'].shift(3).fillna(df_f['Temp_Pond'])
    df_f['Temp_Lag_24h'] = df_f['Temp_Pond'].shift(24).fillna(df_f['Temp_Pond'])
    df_f['Temp_Media_Movel_72h'] = df_f['Temp_Pond'].rolling(72, min_periods=1).mean()
    df_f['CDH_Calor'] = np.maximum(0.0, df_f['Temp_Pond'] - ref_calor)
    df_f['HDH_Frio']  = np.maximum(0.0, ref_frio - df_f['Temp_Pond'])

    return df_f


def calcular_pesos_temporais(serie_datahora, dt_referencia, meia_vida_dias=MEIA_VIDA_PONDERACAO_DIAS):
    dias_idade = np.maximum(0.0, (dt_referencia - serie_datahora).dt.total_seconds().values / 86400.0)
    return np.exp(-np.log(2.0) * dias_idade / float(meia_vida_dias))


def treinar_ensemble_base(X_tr, y_tr, sample_weight=None):
    rf = RandomForestRegressor(n_estimators=300, max_depth=15, min_samples_leaf=2, n_jobs=-1, random_state=42)
    rf.fit(X_tr, y_tr, sample_weight=sample_weight)

    if TEM_XGBOOST:
        gbm = XGBRegressor(
            n_estimators=450, learning_rate=0.04, max_depth=6,
            subsample=0.85, colsample_bytree=0.85, n_jobs=-1, random_state=42
        )
    else:
        gbm = HistGradientBoostingRegressor(max_iter=450, learning_rate=0.04, max_depth=6, random_state=42)
    gbm.fit(X_tr, y_tr, sample_weight=sample_weight)
    return rf, gbm


def prever_ensemble_seguro(rf, gbm, df_feat, cols_features=COLS_FEATURES):
    """
    Executa a predição do ensemble apenas nas linhas sem NaN nas features,
    evitando falha do RandomForestRegressor caso haja lacuna climática na grade.
    """
    pred = pd.Series(np.nan, index=df_feat.index, dtype=float)
    mask_ok = df_feat[cols_features].notna().all(axis=1)
    if mask_ok.any():
        X_ok = df_feat.loc[mask_ok, cols_features]
        pred.loc[mask_ok] = (rf.predict(X_ok) * 0.40) + (gbm.predict(X_ok) * 0.60)
    return pred


def aplicar_filtro_kalman_1d_causal(df_oos_hist, corte_ref_sigma=None, sigma_r_fixo=None):
    """
    Filtro de Kalman 1D de Nível Local (estritamente causal) sobre resíduos médios diários
    FORA DA AMOSTRA (Carga_MW - Pred_Base_OOS), com sigma_R estimado via MAD robusto
    exclusivamente sobre resíduos OOS anteriores a corte_ref_sigma (ou fornecido via
    sigma_r_fixo quando utilizado para o horizonte futuro de produção).
    """
    vazio = {'sigma_r_mw': 0.0, 'ganho_kalman_final': 0.0, 'estado_final_mw': 0.0, 'dias_clipados': 0}
    if df_oos_hist.empty:
        return {}, 0.0, vazio

    diario = df_oos_hist.groupby('Data', as_index=False).agg(
        Erro_Dia=('Residuo_OOS', 'mean'),
        Atipico=('Flag_Atipico', 'max')
    ).sort_values('Data').reset_index(drop=True)

    if sigma_r_fixo is not None and sigma_r_fixo > 0:
        sigma_r = float(sigma_r_fixo)
    else:
        if corte_ref_sigma is not None:
            e_valid = diario.loc[(diario['Data'] <= corte_ref_sigma) & (diario['Atipico'] == 0), 'Erro_Dia'].dropna()
        else:
            e_valid = pd.Series(dtype=float)
        if len(e_valid) < 8:
            e_valid = diario.loc[diario['Atipico'] == 0, 'Erro_Dia'].dropna()
        if len(e_valid) < 5:
            return dict(zip(diario['Data'], np.zeros(len(diario)))), 0.0, vazio
        mad_e = float(np.median(np.abs(e_valid - np.median(e_valid))))
        sigma_r = max(10.0, 1.4826 * mad_e)

    R = sigma_r ** 2
    Q = (RAZAO_Q_R_KALMAN * sigma_r) ** 2

    x = 0.0
    P = R
    K_final = 0.0
    dias_clipados = 0
    mapa_pred_kalman = {}

    for _, row in diario.iterrows():
        x_pred = x
        P_pred = P + Q
        mapa_pred_kalman[row['Data']] = float(x_pred)

        z = row['Erro_Dia']
        if pd.notna(z) and int(row['Atipico']) == 0:
            if abs(z - x_pred) > 2.5 * sigma_r:
                dias_clipados += 1
            z_limpo = float(np.clip(z, x_pred - 2.5 * sigma_r, x_pred + 2.5 * sigma_r))
            K = P_pred / (P_pred + R)
            x = x_pred + K * (z_limpo - x_pred)
            P = (1.0 - K) * P_pred
            K_final = float(K)
        else:
            x, P = x_pred, P_pred

    info_kalman = {
        'sigma_r_mw': round(sigma_r, 1),
        'ganho_kalman_final': round(K_final, 4),
        'estado_final_mw': round(float(x), 1),
        'dias_clipados': int(dias_clipados)
    }
    return mapa_pred_kalman, float(x), info_kalman


def obter_patamar_diario_v1(df_horario, dt_corte_eval, dt_ultima_obs, regiao_nome, fator_decaimento=0.5):
    """
    Calcula o patamar diário da referência V1 de forma fora da amostra para a
    janela recente (> dt_corte_eval), usando o arquivo legado da V1 no Sul
    quando disponível.
    """
    candidatos_v1 = [
        os.path.join(PASTA_DADOS_V1, 'HISTORICO_PREVISOES_S3.csv'),
        os.path.join(PASTA_DADOS_V1, 'MEMORIA_PREVISOES_S3.csv'),
        os.path.join(PASTA_DADOS_V1, 'PREVISOES_CONGELADAS_S3.csv')
    ]
    mapa_v1_arquivo = {}
    if regiao_nome == 'SUL':
        for arq_v1 in candidatos_v1:
            if os.path.exists(arq_v1):
                try:
                    df_v1_lido = pd.read_csv(arq_v1)
                    col_dt = [c for c in df_v1_lido.columns if 'data' in c.lower()][0]
                    col_pr = [c for c in df_v1_lido.columns if 'prev' in c.lower() or 'pred' in c.lower()][0]
                    df_v1_lido['Data_Norm'] = pd.to_datetime(df_v1_lido[col_dt]).dt.normalize()
                    mapa_v1_arquivo = df_v1_lido.set_index('Data_Norm')[col_pr].to_dict()
                    break
                except Exception as e:
                    print(f"   [AVISO V1] Falha ao ler '{os.path.basename(arq_v1)}': {e}")

    df_diario = df_horario.groupby('Data', as_index=False).agg({
        'Carga_MW': 'mean',
        'Temp_Pond': 'mean',
        'Radiacao_Pond': 'sum',
        'Umidade_Pond': 'mean',
        'Chuva_Pond': 'sum',
        'Vento_Pond': 'max',
        'Dia_Semana': 'first',
        'Dia_Util_Industrial': 'first',
        'Flag_Feriado': 'first',
        'Flag_Retomada': 'first'
    }).sort_values('Data').reset_index(drop=True)

    cols_v1 = [
        'Temp_Pond', 'Radiacao_Pond', 'Umidade_Pond', 'Chuva_Pond',
        'Vento_Pond', 'Dia_Semana', 'Dia_Util_Industrial', 'Flag_Feriado'
    ]
    dt_corte_norm = dt_corte_eval.normalize()
    dt_ult_norm = dt_ultima_obs.normalize()

    df_tr_v1 = df_diario[df_diario['Data'] <= dt_corte_norm].dropna(subset=['Carga_MW'] + cols_v1).copy()
    if len(df_tr_v1) < 30:
        df_tr_v1 = df_diario[df_diario['Data'] <= dt_ult_norm].dropna(subset=['Carga_MW'] + cols_v1).copy()

    df_diario['Pred_V1_Base'] = np.nan
    mask_v1_ok = df_diario[cols_v1].notna().all(axis=1)
    if not df_tr_v1.empty and mask_v1_ok.any():
        rf_v1 = RandomForestRegressor(n_estimators=300, max_depth=12, n_jobs=-1, random_state=42)
        rf_v1.fit(df_tr_v1[cols_v1], df_tr_v1['Carga_MW'])
        df_diario.loc[mask_v1_ok, 'Pred_V1_Base'] = rf_v1.predict(df_diario.loc[mask_v1_ok, cols_v1])

    res_v1 = df_diario['Carga_MW'] - df_diario['Pred_V1_Base']
    res_v1_limpo = np.where(df_diario['Flag_Feriado'] >= LIMIAR_FERIADO_ATIPICO, 0.0, res_v1)
    df_diario['Res_Ontem_V1'] = pd.Series(res_v1_limpo).shift(1).fillna(0.0) * fator_decaimento
    res_validos_v1 = res_v1_limpo[(df_diario['Data'] <= dt_ult_norm) & np.isfinite(res_v1_limpo)]
    ultimo_res_v1 = float(res_validos_v1[-1]) if len(res_validos_v1) > 0 else 0.0

    k_dias = np.maximum(1.0, (df_diario['Data'] - dt_ult_norm).dt.days.values.astype(float))
    corr_fut_v1 = np.where(df_diario['Flag_Retomada'] >= LIMIAR_FERIADO_ATIPICO, 0.0, ultimo_res_v1 * np.power(fator_decaimento, k_dias))
    pred_calc_v1 = np.where(
        df_diario['Data'] <= dt_ult_norm,
        df_diario['Pred_V1_Base'] + df_diario['Res_Ontem_V1'],
        df_diario['Pred_V1_Base'] + corr_fut_v1
    )
    if mapa_v1_arquivo:
        s_arq_v1 = df_diario['Data'].map(mapa_v1_arquivo)
        df_diario['Patamar_V1'] = s_arq_v1.fillna(pd.Series(pred_calc_v1, index=df_diario.index)).astype(float)
    else:
        df_diario['Patamar_V1'] = pd.Series(pred_calc_v1, index=df_diario.index).astype(float)

    return df_diario.set_index('Data')['Patamar_V1'].to_dict(), (len(mapa_v1_arquivo) > 0)


def classificar_origem_pred_s3(df_in, ultima_dh_r, corte_30d):
    """
    Classifica a origem de cada hora na Memória Congelada S3, distinguindo
    explicitamente dados in-sample antigos (<= corte_30d sem registro prévio)
    de holdout temporal real (corte_30d..ultima_dh_r), previsão congelada no S3
    e projeção futura.
    """
    eh_passado = df_in['DataHora'] <= ultima_dh_r
    eh_janela_holdout = (df_in['DataHora'] > corte_30d) & eh_passado
    tem_pred_ant = df_in['Pred_S3_Ant'].notna() & eh_passado
    origem_ant_str = df_in['Origem_S3_Ant'].fillna('').astype(str)

    return np.where(
        ~eh_passado,
        'PROJECAO',
        np.where(
            ~tem_pred_ant,
            np.where(eh_janela_holdout, 'HOLDOUT_30D', 'IN_SAMPLE_HIST'),
            np.where(
                origem_ant_str.isin(['PROJECAO', 'CONGELADA_S3']),
                'CONGELADA_S3',
                np.where(
                    origem_ant_str == 'HOLDOUT_30D',
                    'HOLDOUT_30D',
                    np.where(origem_ant_str == 'IN_SAMPLE_HIST', 'IN_SAMPLE_HIST', 'S3_LEGADO')
                )
            )
        )
    )


# ============================================================================
# 5. EXECUÇÃO PRINCIPAL DO PIPELINE PREDITIVO
# ============================================================================
def executar_script_1():
    print(f"\n[ETAPA 1/4] Carregando Malhas de Polos IBGE para: {REGIOES_PROCESSAR}...")

    malhas_por_regiao = {}
    score_total_por_regiao = {}
    for reg in TODAS_REGIOES_BRASIL:
        try:
            df_m = carregar_malha_polos_regiao(reg)
            malhas_por_regiao[reg] = df_m
            score_total_por_regiao[reg] = float(
                (df_m['pop_ibge'].astype(float) * (0.55 + 0.45 * (df_m['ind_part_ibge'].astype(float) / 20.0))).sum()
            )
        except Exception as e:
            if reg in REGIOES_PROCESSAR:
                raise RuntimeError(f"Erro ao carregar malha da região {reg}: {e}")

    # Desagrega o subsistema compartilhado SE/CO na proporção dos scores dos polos das regiões
    soma_se_co = score_total_por_regiao.get('SUDESTE', 0.0) + score_total_por_regiao.get('CENTRO_OESTE', 0.0)
    fator_participacao_subsistema = {
        'SUL':          1.0,
        'SUDESTE':      (score_total_por_regiao.get('SUDESTE', 0.0) / soma_se_co) if soma_se_co > 0 else 1.0,
        'CENTRO_OESTE': (score_total_por_regiao.get('CENTRO_OESTE', 0.0) / soma_se_co) if soma_se_co > 0 else 1.0,
        'NORDESTE':     1.0,
        'NORTE':        1.0
    }

    for reg in REGIOES_PROCESSAR:
        df_m = malhas_por_regiao[reg]
        sub_ons = str(df_m['subsistema_ons'].iloc[0]).upper()
        fator_p = fator_participacao_subsistema[reg] * 100.0
        print(f"   * Região {reg:<13} | {len(df_m):2d} Polos ({df_m['uf'].nunique()} UFs) | "
              f"Lotes API: {int(df_m['lote_api_open_meteo'].max())} | Subsistema ONS: {sub_ons} (Fração: {fator_p:.1f}%)")

    print(f"\n[ETAPA 2/4] Sincronizando Bases Oficiais do ONS ({ANOS_HISTORICO} + Carga Programada + Solar)...")
    dict_carga_por_regiao = sincronizar_carga_ons_todas_regioes(fator_participacao_subsistema)
    ultima_dh_global = max(df_c['DataHora'].max() for df_c in dict_carga_por_regiao.values())
    dict_prog_por_regiao  = sincronizar_carga_programada_ons_todas_regioes(ultima_dh_global, fator_participacao_subsistema)
    dict_solar_por_regiao = sincronizar_solar_real_ons_todas_regioes(ultima_dh_global, malhas_por_regiao)

    print(f"\n[ETAPA 3/4] Executando Pipeline Preditivo Adaptativo para {len(REGIOES_PROCESSAR)} Região(ões)...")

    # Sincroniza manifesto nacional do S3 antes de ler para não apagar regiões em execuções parciais
    if not os.path.exists(ARQ_METRICAS_NACIONAL):
        s3_download_v2(ARQ_METRICAS_NACIONAL, os.path.basename(ARQ_METRICAS_NACIONAL), obrigatorio=False)

    anos_calendario = list(range(ANOS_HISTORICO[0], ANO_ATUAL + 2))
    metricas_nacionais = {
        'ultima_execucao_pipeline': core.agora_brt().strftime('%d/%m/%Y %H:%M'),
        'regioes': {}
    }
    if os.path.exists(ARQ_METRICAS_NACIONAL):
        try:
            with open(ARQ_METRICAS_NACIONAL, 'r', encoding='utf-8') as f:
                ant = json.load(f)
                if 'regioes' in ant and isinstance(ant['regioes'], dict):
                    metricas_nacionais['regioes'] = ant['regioes']
        except Exception as e:
            print(f"   [AVISO MÉTRICAS] Falha ao ler '{os.path.basename(ARQ_METRICAS_NACIONAL)}': {e}")

    for idx_r, regiao_atual in enumerate(REGIOES_PROCESSAR, start=1):
        print("\n" + "-" * 88)
        print(f" >>> [{idx_r}/{len(REGIOES_PROCESSAR)}] PROCESSANDO REGIÃO: {regiao_atual}")
        print("-" * 88)

        caminhos_reg = obter_caminhos_regiao(regiao_atual)
        df_polos_r   = malhas_por_regiao[regiao_atual]
        df_carga_r   = dict_carga_por_regiao[regiao_atual]
        df_prog_r    = dict_prog_por_regiao[regiao_atual]
        df_solar_r   = dict_solar_por_regiao[regiao_atual]
        ultima_dh_r  = df_carga_r['DataHora'].max()
        sub_ons_r    = str(df_polos_r['subsistema_ons'].iloc[0]).upper()

        corte_7d  = ultima_dh_r - pd.Timedelta(days=7)
        corte_30d = ultima_dh_r - pd.Timedelta(days=30)
        corte_60d = corte_30d - pd.Timedelta(days=30)

        # 1. Clima em lotes + grade horária contínua
        df_clima_r = obter_clima_horario_regiao(regiao_atual, df_polos_r)
        cal_reg = core.construir_calendario_ponderado_regiao(anos_calendario, df_polos_r)

        df_base_merge = pd.merge(df_clima_r, df_carga_r, on='DataHora', how='left')
        df_base_merge = core.reindexar_grade_horaria(df_base_merge, col_tempo='DataHora')
        df_base_merge['Data'] = df_base_merge['DataHora'].dt.normalize()
        df_base_merge['Hora'] = df_base_merge['DataHora'].dt.hour
        df_base_merge['Dia_Semana'] = df_base_merge['DataHora'].dt.dayofweek
        peso_fer_tmp   = df_base_merge['Data'].map(cal_reg['peso_feriado']).fillna(0.0)
        peso_ponte_tmp = df_base_merge['Data'].map(cal_reg['peso_ponte']).fillna(0.0)
        df_base_merge['Residuo_Limpo'] = np.where(
            (peso_fer_tmp >= LIMIAR_FERIADO_ATIPICO) | (peso_ponte_tmp >= LIMIAR_FERIADO_ATIPICO) | df_base_merge['Data'].isin(cal_reg['semana_carnaval']),
            np.nan,
            df_base_merge['Carga_MW'] - df_base_merge['Carga_MW'].rolling(168, min_periods=24).mean()
        )

        # Estimação estritamente causal dos parâmetros adaptativos por corte temporal
        params_prev = estimar_parametros_adaptativos_regiao(df_base_merge[df_base_merge['DataHora'] <= corte_60d])
        params_wf   = estimar_parametros_adaptativos_regiao(df_base_merge[df_base_merge['DataHora'] <= corte_30d])
        params_7d   = estimar_parametros_adaptativos_regiao(df_base_merge[df_base_merge['DataHora'] <= corte_7d])
        params_prod = estimar_parametros_adaptativos_regiao(df_base_merge[df_base_merge['DataHora'] <= ultima_dh_r])

        ref_calor = params_prod['ref_calor']
        ref_frio  = params_prod['ref_frio']
        sens_term = params_prod['sens_termica']
        fator_dec = params_prod['fator_decaimento_diario']

        print(f"      -> [{regiao_atual}] Parâmetros adaptativos (Prod): T_calor={ref_calor:.1f}°C | T_frio={ref_frio:.1f}°C | "
              f"Sens.Term={sens_term:.1f} MW/°C | Decaimento={fator_dec:.2f}")

        df_prev_feat = aplicar_features_adaptativas(
            df_base_merge, cal_reg, ref_calor=params_prev['ref_calor'], ref_frio=params_prev['ref_frio']
        )
        df_wf_feat = aplicar_features_adaptativas(
            df_base_merge, cal_reg, ref_calor=params_wf['ref_calor'], ref_frio=params_wf['ref_frio']
        )
        df_7d_feat = aplicar_features_adaptativas(
            df_base_merge, cal_reg, ref_calor=params_7d['ref_calor'], ref_frio=params_7d['ref_frio']
        )
        df_full = aplicar_features_adaptativas(
            df_base_merge, cal_reg, ref_calor=ref_calor, ref_frio=ref_frio
        )

        # 3. Treinamento: Produção + Bloco OOS (60d..30d) + Holdout (30d..ultima_dh_r) + Bloco OOS Recente (7d..ultima_dh_r)
        print(f"      -> [{regiao_atual}] Treinando Ensemble Ponderado ({NOME_MOTOR_DESCRITIVO}) + Kalman 1D (sigma_R OOS)...")

        mask_feat_full = df_full[COLS_FEATURES].notna().all(axis=1)
        df_treino_full = df_full[df_full['Carga_MW'].notna() & mask_feat_full].copy().reset_index(drop=True)
        w_full = calcular_pesos_temporais(df_treino_full['DataHora'], ultima_dh_r, meia_vida_dias=MEIA_VIDA_PONDERACAO_DIAS)
        rf_full, gbm_full = treinar_ensemble_base(df_treino_full[COLS_FEATURES], df_treino_full['Carga_MW'], sample_weight=w_full)
        df_full['Pred_Base_Ensemble'] = prever_ensemble_seguro(rf_full, gbm_full, df_full)

        pred_oos_serie = pd.Series(np.nan, index=df_full.index, dtype=float)
        mask_feat_prev = df_prev_feat[COLS_FEATURES].notna().all(axis=1)
        df_tr_prev = df_prev_feat[df_prev_feat['Carga_MW'].notna() & mask_feat_prev & (df_prev_feat['DataHora'] <= corte_60d)].copy().reset_index(drop=True)
        mask_prev = (df_prev_feat['DataHora'] > corte_60d) & (df_prev_feat['DataHora'] <= corte_30d)
        if len(df_tr_prev) >= 240 and mask_prev.sum() > 0:
            w_prev = calcular_pesos_temporais(df_tr_prev['DataHora'], corte_60d, meia_vida_dias=MEIA_VIDA_PONDERACAO_DIAS)
            rf_prev, gbm_prev = treinar_ensemble_base(df_tr_prev[COLS_FEATURES], df_tr_prev['Carga_MW'], sample_weight=w_prev)
            pred_oos_serie.loc[mask_prev] = prever_ensemble_seguro(rf_prev, gbm_prev, df_prev_feat.loc[mask_prev])

        mask_feat_wf = df_wf_feat[COLS_FEATURES].notna().all(axis=1)
        df_treino_wf = df_wf_feat[df_wf_feat['Carga_MW'].notna() & mask_feat_wf & (df_wf_feat['DataHora'] <= corte_30d)].copy().reset_index(drop=True)
        mask_30d = (df_wf_feat['DataHora'] > corte_30d) & (df_wf_feat['DataHora'] <= ultima_dh_r)
        if len(df_treino_wf) >= 240 and mask_30d.sum() > 0:
            w_wf = calcular_pesos_temporais(df_treino_wf['DataHora'], corte_30d, meia_vida_dias=MEIA_VIDA_PONDERACAO_DIAS)
            rf_wf, gbm_wf = treinar_ensemble_base(df_treino_wf[COLS_FEATURES], df_treino_wf['Carga_MW'], sample_weight=w_wf)
            pred_30d_oos = prever_ensemble_seguro(rf_wf, gbm_wf, df_wf_feat.loc[mask_30d])
            pred_oos_serie.loc[mask_30d] = pred_30d_oos
            df_full.loc[mask_30d, 'Pred_Base_Ensemble'] = pred_30d_oos

        flag_atipico = (
            (df_full['Flag_Feriado'] >= LIMIAR_FERIADO_ATIPICO) |
            (df_full['Flag_Ponte'] >= LIMIAR_FERIADO_ATIPICO) |
            (df_full['Flag_Semana_Carnaval'] == 1)
        )
        df_full['Flag_Atipico'] = flag_atipico.astype(int)
        df_full['Residuo_OOS'] = df_full['Carga_MW'] - pred_oos_serie

        df_hist_kalman = df_full[(df_full['DataHora'] > corte_60d) & (df_full['DataHora'] <= ultima_dh_r) & df_full['Residuo_OOS'].notna()].copy()
        mapa_kalman_hist, estado_kalman_holdout, info_kalman = aplicar_filtro_kalman_1d_causal(
            df_hist_kalman, corte_ref_sigma=corte_30d.normalize()
        )

        # Kalman dedicado ao horizonte futuro (calibrado em resíduos OOS dos últimos 7d para evitar dupla correção sobre rf_full)
        estado_kalman_futuro = estado_kalman_holdout
        mask_feat_7d = df_7d_feat[COLS_FEATURES].notna().all(axis=1)
        df_tr_7d = df_7d_feat[df_7d_feat['Carga_MW'].notna() & mask_feat_7d & (df_7d_feat['DataHora'] <= corte_7d)].copy().reset_index(drop=True)
        mask_7d = (df_7d_feat['DataHora'] > corte_7d) & (df_7d_feat['DataHora'] <= ultima_dh_r)
        if len(df_tr_7d) >= 240 and mask_7d.sum() > 0 and info_kalman['sigma_r_mw'] > 0:
            w_7d = calcular_pesos_temporais(df_tr_7d['DataHora'], corte_7d, meia_vida_dias=MEIA_VIDA_PONDERACAO_DIAS)
            rf_7d, gbm_7d = treinar_ensemble_base(df_tr_7d[COLS_FEATURES], df_tr_7d['Carga_MW'], sample_weight=w_7d)
            df_oos_7d = df_full.loc[mask_7d, ['Data', 'Carga_MW', 'Flag_Atipico']].copy()
            df_oos_7d['Residuo_OOS'] = df_oos_7d['Carga_MW'] - prever_ensemble_seguro(rf_7d, gbm_7d, df_7d_feat.loc[mask_7d])
            df_oos_7d = df_oos_7d.dropna(subset=['Residuo_OOS'])
            if not df_oos_7d.empty:
                _, estado_kalman_futuro, info_kalman_fut = aplicar_filtro_kalman_1d_causal(
                    df_oos_7d, sigma_r_fixo=info_kalman['sigma_r_mw']
                )
                info_kalman['estado_futuro_7d_mw'] = info_kalman_fut['estado_final_mw']

        print(f"      -> [{regiao_atual}] Kalman 1D (OOS): Estado Holdout={info_kalman['estado_final_mw']:+.1f} MW | "
              f"Estado Futuro (7d)={estado_kalman_futuro:+.1f} MW | Sigma_R={info_kalman['sigma_r_mw']:.1f} MW | "
              f"Ganho K={info_kalman['ganho_kalman_final']:.3f} | Clips={info_kalman['dias_clipados']}")

        correcao_hist_kalman = np.where(
            df_full['Flag_Retomada'] >= LIMIAR_FERIADO_ATIPICO,
            0.0,
            df_full['Data'].map(mapa_kalman_hist).fillna(0.0).values
        )
        dias_frente = np.maximum(0.0, (df_full['DataHora'] - ultima_dh_r).dt.total_seconds().values / 86400.0)
        correcao_futura = np.where(
            (df_full['DataHora'] > ultima_dh_r) & (df_full['Flag_Retomada'] < LIMIAR_FERIADO_ATIPICO),
            estado_kalman_futuro * np.power(fator_dec, dias_frente),
            0.0
        )

        df_full['Correcao_Kalman'] = np.where(df_full['DataHora'] <= ultima_dh_r, correcao_hist_kalman, correcao_futura)
        df_full['Correcao_Final'] = df_full['Correcao_Kalman']
        df_full['Pred_V2_Hibrido'] = df_full['Pred_Base_Ensemble'] + df_full['Correcao_Final']

        # 4. Referência V1 (fora da amostra na janela 30d), Baseline Sazonal Ingênuo (lag-168h) e Carga Programada ONS
        mapa_patamar_v1, usou_csv_v1 = obter_patamar_diario_v1(
            df_full, corte_30d, ultima_dh_r, regiao_atual, fator_decaimento=fator_dec
        )
        df_full['Patamar_V1_Diario'] = df_full['Data'].map(mapa_patamar_v1)
        nome_fonte_v1 = "Consulta S3/CSV V1 + RF Diário" if usou_csv_v1 else "Motor V1 Diário (RF 300 Árvores OOS)"

        if not df_prog_r.empty:
            df_full = pd.merge(df_full, df_prog_r[['DataHora', 'Carga_Programada_MW']], on='DataHora', how='left')
        else:
            df_full['Carga_Programada_MW'] = np.nan

        lag_168_c = df_full['Carga_MW'].shift(168)
        lag_24_c  = df_full['Carga_MW'].shift(24)
        df_full['Baseline_Naive_168h'] = lag_168_c

        sens_term_wf = params_wf['sens_termica']
        delta_t_168 = (df_full['Temp_Pond'] - df_full['Temp_Pond'].shift(168)).fillna(0.0)
        arx_hist = (lag_168_c * 0.65) + (lag_24_c * 0.35) + (delta_t_168 * sens_term_wf)
        arx_fut  = lag_168_c + (delta_t_168 * sens_term_wf)
        baseline_arx_fallback = pd.Series(
            np.where(df_full['DataHora'] <= ultima_dh_r, arx_hist, arx_fut),
            index=df_full.index
        ).ffill()

        # 5. Governança S3 (Congelamento Duplo + Trava ALLOW_BOOTSTRAP_MEMORIA)
        arq_mem_r = caminhos_reg['memoria_s3']
        if not os.path.exists(arq_mem_r):
            exigir_mem_s3 = bool(S3_ATIVO and (not ALLOW_BOOTSTRAP_MEMORIA))
            s3_download_v2(arq_mem_r, os.path.basename(arq_mem_r), obrigatorio=exigir_mem_s3)

        df_mem_prev = pd.DataFrame()
        if os.path.exists(arq_mem_r):
            try:
                df_mem_prev = pd.read_csv(arq_mem_r)
                df_mem_prev['DataHora'] = pd.to_datetime(df_mem_prev['DataHora']).dt.tz_localize(None).dt.floor('h')
                df_mem_prev = df_mem_prev.drop_duplicates('DataHora', keep='last')
            except Exception as e:
                raise RuntimeError(f"Memória congelada local corrompida em '{arq_mem_r}': {e}") from e

        if not df_mem_prev.empty and 'Pred_Congelada_S3' in df_mem_prev.columns:
            cols_mem = ['DataHora', 'Pred_Congelada_S3']
            if 'Carga_Programada_ONS' in df_mem_prev.columns:
                cols_mem.append('Carga_Programada_ONS')
            if 'Origem_Pred_S3' in df_mem_prev.columns:
                cols_mem.append('Origem_Pred_S3')

            df_mem_passado = df_mem_prev[df_mem_prev['DataHora'] <= ultima_dh_r][cols_mem].copy()
            df_mem_passado = df_mem_passado.rename(columns={
                'Pred_Congelada_S3':    'Pred_S3_Ant',
                'Carga_Programada_ONS': 'ONS_Prog_S3_Ant',
                'Origem_Pred_S3':       'Origem_S3_Ant'
            })
            df_full = pd.merge(df_full, df_mem_passado, on='DataHora', how='left')
        else:
            df_full['Pred_S3_Ant'] = np.nan
            df_full['ONS_Prog_S3_Ant'] = np.nan
            df_full['Origem_S3_Ant'] = np.nan

        if 'ONS_Prog_S3_Ant' not in df_full.columns:
            df_full['ONS_Prog_S3_Ant'] = np.nan
        if 'Origem_S3_Ant' not in df_full.columns:
            df_full['Origem_S3_Ant'] = np.nan

        eh_passado = df_full['DataHora'] <= ultima_dh_r
        tem_pred_ant = df_full['Pred_S3_Ant'].notna() & eh_passado
        df_full['Pred_Congelada_S3'] = np.where(tem_pred_ant, df_full['Pred_S3_Ant'], df_full['Pred_V2_Hibrido'])
        df_full['Origem_Pred_S3'] = classificar_origem_pred_s3(df_full, ultima_dh_r, corte_30d)

        ons_oficial_comb = df_full['ONS_Prog_S3_Ant'].combine_first(df_full['Carga_Programada_MW'])
        df_full['Origem_ONS'] = np.where(ons_oficial_comb.notna(), 'ONS_PROGRAMADA', 'ARX_FALLBACK')
        df_full['Carga_Programada_ONS'] = ons_oficial_comb.combine_first(baseline_arx_fallback)
        df_full['PrevCarga_ONS_Benchmark'] = df_full['Carga_Programada_ONS']

        cols_salvar_mem = [
            'DataHora', 'Pred_Congelada_S3', 'Carga_Programada_ONS',
            'PrevCarga_ONS_Benchmark', 'Patamar_V1_Diario', 'Origem_Pred_S3', 'Origem_ONS'
        ]
        core.salvar_csv_atomico(df_full[cols_salvar_mem], arq_mem_r)
        s3_upload_v2(arq_mem_r, os.path.basename(arq_mem_r), obrigatorio=RODANDO_NO_GITHUB_ACTIONS)

        # 6. Métricas Fora da Amostra (Globais + Separadas: Congelada S3 vs. Holdout 30d + Baseline Naive 168h)
        df_aval = df_full[
            (df_full['Carga_MW'].notna()) &
            (df_full['Carga_MW'] > 0) &
            (df_full['DataHora'] > corte_30d) &
            (df_full['Carga_Programada_ONS'].notna()) &
            (df_full['Pred_Congelada_S3'].notna())
        ].copy()
        if df_aval.empty:
            raise RuntimeError(f"Janela de avaliação 30d vazia para a região {regiao_atual}.")
        df_aval_ponta = df_aval[df_aval['Flag_Ponta'] == 1]

        horas_aval_30d = int(len(df_aval))
        mask_cong_s3   = df_aval['Origem_Pred_S3'].isin(['CONGELADA_S3', 'S3_LEGADO'])
        mask_holdout   = df_aval['Origem_Pred_S3'] == 'HOLDOUT_30D'
        horas_cong_s3  = int(mask_cong_s3.sum())
        horas_holdout  = int(mask_holdout.sum())
        cob_cong_pct   = (horas_cong_s3 / horas_aval_30d * 100.0) if horas_aval_30d > 0 else None

        horas_ons_ofic = int((df_aval['Origem_ONS'] == 'ONS_PROGRAMADA').sum())
        cob_ons_pct    = (horas_ons_ofic / horas_aval_30d * 100.0) if horas_aval_30d > 0 else None
        nome_benchmark_ons = (
            "Carga Programada Oficial (ONS)" if (cob_ons_pct is not None and cob_ons_pct >= 80.0)
            else ("Carga Programada (ONS) + Fallback ARX" if (cob_ons_pct is not None and cob_ons_pct > 0) else "Baseline ARX Sazonal [Fallback]")
        )

        mape_v2_g  = mean_absolute_percentage_error(df_aval['Carga_MW'], df_aval['Pred_Congelada_S3']) * 100
        mae_v2_g   = mean_absolute_error(df_aval['Carga_MW'], df_aval['Pred_Congelada_S3'])
        rmse_v2_g  = root_mean_squared_error(df_aval['Carga_MW'], df_aval['Pred_Congelada_S3'])
        mape_ons_g = mean_absolute_percentage_error(df_aval['Carga_MW'], df_aval['Carga_Programada_ONS']) * 100
        mae_ons_g  = mean_absolute_error(df_aval['Carga_MW'], df_aval['Carga_Programada_ONS'])

        if not df_aval_ponta.empty:
            mape_ponta = float(mean_absolute_percentage_error(df_aval_ponta['Carga_MW'], df_aval_ponta['Pred_Congelada_S3']) * 100)
            mae_ponta  = float(mean_absolute_error(df_aval_ponta['Carga_MW'], df_aval_ponta['Pred_Congelada_S3']))
            mae_ons_p  = float(mean_absolute_error(df_aval_ponta['Carga_MW'], df_aval_ponta['Carga_Programada_ONS']))
        else:
            mape_ponta, mae_ponta, mae_ons_p = 0.0, 0.0, 0.0

        # Métricas segregadas (Congelado S3 em produção vs. Holdout com reanálise)
        mape_cong_s3 = round(float(mean_absolute_percentage_error(
            df_aval.loc[mask_cong_s3, 'Carga_MW'], df_aval.loc[mask_cong_s3, 'Pred_Congelada_S3']
        ) * 100), 2) if horas_cong_s3 > 0 else None
        mae_cong_s3 = round(float(mean_absolute_error(
            df_aval.loc[mask_cong_s3, 'Carga_MW'], df_aval.loc[mask_cong_s3, 'Pred_Congelada_S3']
        )), 1) if horas_cong_s3 > 0 else None

        mape_holdout_30d = round(float(mean_absolute_percentage_error(
            df_aval.loc[mask_holdout, 'Carga_MW'], df_aval.loc[mask_holdout, 'Pred_Congelada_S3']
        ) * 100), 2) if horas_holdout > 0 else None
        mae_holdout_30d = round(float(mean_absolute_error(
            df_aval.loc[mask_holdout, 'Carga_MW'], df_aval.loc[mask_holdout, 'Pred_Congelada_S3']
        )), 1) if horas_holdout > 0 else None

        # Baseline Sazonal Ingênuo (lag-168h = mesma hora da semana anterior)
        df_aval_naive = df_aval.dropna(subset=['Baseline_Naive_168h'])
        mape_naive_168h = round(float(mean_absolute_percentage_error(
            df_aval_naive['Carga_MW'], df_aval_naive['Baseline_Naive_168h']
        ) * 100), 2) if not df_aval_naive.empty else None
        mae_naive_168h = round(float(mean_absolute_error(
            df_aval_naive['Carga_MW'], df_aval_naive['Baseline_Naive_168h']
        )), 1) if not df_aval_naive.empty else None

        ganho_vs_ons = ((mae_ons_g - mae_v2_g) / mae_ons_g) * 100 if mae_ons_g > 0 else 0.0
        std_erro_v2  = float(np.std(df_aval['Carga_MW'] - df_aval['Pred_Congelada_S3']))

        # 7. Definição da Janela Alinhada 1:1 com a Carga Programada ONS (Opção A)
        dia_corte = ultima_dh_r.normalize()
        dt_ini_plot = dia_corte - pd.Timedelta(days=5)

        mask_prog_ofic = df_full['Carga_Programada_MW'].notna()
        if mask_prog_ofic.any():
            ultima_dh_prog = min(df_full.loc[mask_prog_ofic, 'DataHora'].max(), df_full['DataHora'].max())
        else:
            ultima_dh_prog = min(df_full['DataHora'].max(), ultima_dh_r + pd.Timedelta(days=1))
        if ultima_dh_prog <= ultima_dh_r:
            ultima_dh_prog = min(df_full['DataHora'].max(), ultima_dh_r + pd.Timedelta(days=1))

        dt_fim_plot = ultima_dh_prog
        qtd_dias_janela = int((dt_fim_plot.normalize() - dt_ini_plot).days) + 1

        resumo_reg = {
            'regiao': regiao_atual,
            'subsistema_ons': sub_ons_r,
            'area_carga_programada_ons': MAPA_AREA_PROGRAMADA_ONS[regiao_atual],
            'fator_participacao_subsistema_pct': round(fator_participacao_subsistema[regiao_atual] * 100.0, 2),
            'total_polos_monitorados': int(len(df_polos_r)),
            'anos_treinados': ANOS_HISTORICO,
            'data_inicio_historico': DATA_INICIO_HISTORICO,
            'modelo_ensemble': NOME_MOTOR_ENSEMBLE,
            'modelo_ensemble_desc': NOME_MOTOR_DESCRITIVO,
            'fonte_benchmark_ons': nome_benchmark_ons,
            'versao_prevcarga_benchmark': nome_benchmark_ons,
            'metodologia_avaliacao': 'Holdout Temporal (30d / 720h) + Memória Congelada S3',
            'fonte_referencia_v1': nome_fonte_v1,
            'ultima_atualizacao_ons': ultima_dh_r.strftime('%d/%m/%Y %H:%M'),
            'ultima_atualizacao_programada_ons': dt_fim_plot.strftime('%d/%m/%Y %H:%M'),
            'janela_exibicao_dias': qtd_dias_janela,
            'data_execucao': core.agora_brt().strftime('%d/%m/%Y %H:%M'),
            'auditoria_cobertura_30d': {
                'horas_avaliadas': horas_aval_30d,
                'horas_congeladas_s3': horas_cong_s3,
                'horas_holdout_30d': horas_holdout,
                'cobertura_congelada_s3_pct': round(cob_cong_pct, 1) if cob_cong_pct is not None else None,
                'horas_ons_programada_oficial': horas_ons_ofic,
                'cobertura_ons_oficial_pct': round(cob_ons_pct, 1) if cob_ons_pct is not None else None,
                'mape_congelado_s3': mape_cong_s3,
                'mae_congelado_s3': mae_cong_s3,
                'mape_holdout_clima_reanalise': mape_holdout_30d,
                'mae_holdout_clima_reanalise': mae_holdout_30d,
                'mape_baseline_naive_168h': mape_naive_168h,
                'mae_baseline_naive_168h': mae_naive_168h
            },
            'parametros_adaptativos': {
                'ref_calor_c': round(ref_calor, 2),
                'ref_frio_c': round(ref_frio, 2),
                'sensibilidade_termica_mw_c': round(sens_term, 2),
                'fator_decaimento_diario': round(fator_dec, 3),
                'meia_vida_ponderacao_dias': MEIA_VIDA_PONDERACAO_DIAS,
                'kalman_razao_q_r': RAZAO_Q_R_KALMAN,
                'kalman_estado_final_mw': info_kalman['estado_final_mw'],
                'kalman_estado_futuro_7d_mw': round(float(estado_kalman_futuro), 1),
                'kalman_sigma_r_mw': info_kalman['sigma_r_mw'],
                'kalman_ganho_final': info_kalman['ganho_kalman_final'],
                'kalman_dias_clipados': info_kalman['dias_clipados']
            },
            'mape_v2_global': round(float(mape_v2_g), 2),
            'mae_v2_global': round(float(mae_v2_g), 1),
            'rmse_v2_global': round(float(rmse_v2_g), 1),
            'mape_ons_global': round(float(mape_ons_g), 2),
            'mae_ons_global': round(float(mae_ons_g), 1),
            'ganho_mae_vs_ons_pct': round(float(ganho_vs_ons), 1),
            'mape_v2_ponta_18_21h': round(float(mape_ponta), 2),
            'mae_v2_ponta_18_21h': round(float(mae_ponta), 1),
            'mae_ons_ponta_18_21h': round(float(mae_ons_p), 1),
            'mape_baseline_naive_168h': mape_naive_168h,
            'mae_baseline_naive_168h': mae_naive_168h
        }

        arq_met_r = caminhos_reg['metricas']
        core.salvar_json_atomico(resumo_reg, arq_met_r)
        s3_upload_v2(arq_met_r, os.path.basename(arq_met_r), obrigatorio=False)
        metricas_nacionais['regioes'][regiao_atual] = resumo_reg

        # 8. Renderização do Painel PNG da Região (Horizonte alinhado à Carga Programada ONS)
        df_plot = df_full[(df_full['DataHora'] >= dt_ini_plot) & (df_full['DataHora'] <= dt_fim_plot)].copy().reset_index(drop=True)
        df_plot = pd.merge(df_plot, df_solar_r, on='DataHora', how='left')

        mask_sol_valido = df_plot['Solar_Real_ONS_MW'].notna() & (df_plot['Radiacao_Pond'] > 10)
        if mask_sol_valido.sum() > 5:
            fator_cal_sol = float(df_plot.loc[mask_sol_valido, 'Solar_Real_ONS_MW'].sum() / df_plot.loc[mask_sol_valido, 'Radiacao_Pond'].sum())
        else:
            fator_cal_sol = float(df_plot['Solar_Real_ONS_MW'].max() / max(1.0, df_plot['Radiacao_Pond'].max())) if df_plot['Solar_Real_ONS_MW'].notna().any() else 0.0

        df_plot['Solar_Projetada_MW'] = df_plot['Radiacao_Pond'] * fator_cal_sol
        df_plot['Solar_Consolidada_MW'] = df_plot['Solar_Real_ONS_MW'].fillna(df_plot['Solar_Projetada_MW'])

        horas_p = df_plot['DataHora']
        mask_hist = df_plot['DataHora'] <= ultima_dh_r
        mask_fut  = df_plot['DataHora'] >= ultima_dh_r

        fig, (ax1, ax2) = plt.subplots(2, 1, figsize=(15.5, 11.8), dpi=200, gridspec_kw={'height_ratios': [1.45, 1]})
        plt.subplots_adjust(hspace=0.52, bottom=0.12)

        ax1_sol = ax1.twinx()
        ax1_sol.fill_between(df_plot.loc[mask_hist, 'DataHora'], 0, df_plot.loc[mask_hist, 'Solar_Consolidada_MW'],
                             color='#FACC15', alpha=0.35, label='Geração Solar Fotovoltaica Real (ONS Tipo 2 - Consolidado)')
        ax1_sol.fill_between(df_plot.loc[mask_fut, 'DataHora'], 0, df_plot.loc[mask_fut, 'Solar_Projetada_MW'],
                             color='#FDE047', alpha=0.22, hatch='///', edgecolor='#EAB308',
                             label='Injeção Solar Fotovoltaica Projetada (Open-Meteo Forecast)')

        max_sol_obs = float(np.nanmax([
            np.nanmax(df_plot['Solar_Consolidada_MW']) if df_plot['Solar_Consolidada_MW'].notna().any() else 0.0,
            np.nanmax(df_plot['Solar_Projetada_MW']) if df_plot['Solar_Projetada_MW'].notna().any() else 0.0
        ]))
        ax1_sol.set_ylim(0, max_sol_obs * 2.1 if max_sol_obs > 0 else 1.0)
        ax1_sol.set_ylabel('Geração Solar Fotovoltaica (MW)', color='#CA8A04', fontsize=10.5, fontweight='bold')
        ax1_sol.tick_params(axis='y', labelcolor='#CA8A04')

        dias_unicos = pd.date_range(start=dt_ini_plot, end=dt_fim_plot.normalize(), freq='D')
        for idx_d, d_atual in enumerate(dias_unicos):
            ini_p = d_atual + pd.Timedelta(hours=18)
            fim_p = d_atual + pd.Timedelta(hours=21)
            ax1.axvspan(ini_p, fim_p, color='#EF4444', alpha=0.08, label='Janela Crítica de Ponta (18h–21h)' if idx_d == 0 else "")
            ax2.axvspan(ini_p, fim_p, color='#EF4444', alpha=0.06)

        ax1.fill_between(horas_p, df_plot['Pred_Congelada_S3'] - std_erro_v2, df_plot['Pred_Congelada_S3'] + std_erro_v2,
                         color='#F97316', alpha=0.15, label=f'Faixa de Referência (±1σ do erro histórico = ±{std_erro_v2:.0f} MW)')
        ax1.step(horas_p, df_plot['Patamar_V1_Diario'], where='mid', color='#64748B', linestyle=':', linewidth=1.8, alpha=0.85,
                 label=f'Referência V1 ({nome_fonte_v1})')
        if mape_naive_168h is not None:
            ax1.plot(horas_p, df_plot['Baseline_Naive_168h'], color='#94A3B8', linestyle='--', linewidth=1.2, alpha=0.80,
                     label=f'Baseline Ingênuo Lag-168h (MAPE: {mape_naive_168h:.2f}%)')
        ax1.plot(horas_p, df_plot['Carga_Programada_ONS'], color='#0284C7', linestyle='-.', linewidth=1.7, alpha=0.90,
                 label=f"{nome_benchmark_ons} (MAPE: {mape_ons_g:.2f}%)")
        ax1.plot(df_plot.loc[mask_hist, 'DataHora'], df_plot.loc[mask_hist, 'Carga_MW'],
                 color='#1E3A8A', linewidth=2.4, label='Carga Real Verificada (ONS S3 - Consolidado)')
        ax1.plot(df_plot.loc[mask_hist, 'DataHora'], df_plot.loc[mask_hist, 'Pred_Congelada_S3'],
                 color='#EA580C', linestyle='-', linewidth=1.9,
                 label=f"Modelo V2 Híbrido [{NOME_MOTOR_ENSEMBLE}+Kalman] Consolidado (MAPE: {mape_v2_g:.2f}%)")
        ax1.plot(df_plot.loc[mask_fut, 'DataHora'], df_plot.loc[mask_fut, 'Pred_V2_Hibrido'],
                 color='#DC2626', linestyle='--', marker='o', markersize=3.0, linewidth=2.2,
                 label=f"Projeção Horária V2 Híbrida [Alinhada ONS até {dt_fim_plot.strftime('%d/%m %H:%M')}]")

        ax1.axvline(ultima_dh_r, color='#111827', linestyle='-.', linewidth=1.8)
        y_max_plot = float(np.nanmax([df_plot['Carga_MW'].max(), df_plot['Pred_V2_Hibrido'].max(), df_plot['Carga_Programada_ONS'].max()])) * 1.06
        y_min_plot = float(np.nanmin([df_plot['Carga_MW'].min(), df_plot['Pred_V2_Hibrido'].min(), df_plot['Carga_Programada_ONS'].min()])) * 0.92
        ax1.set_ylim(y_min_plot, y_max_plot)

        ax1.text(ultima_dh_r - pd.Timedelta(hours=2), y_max_plot * 0.97,
                 '<< Consolidado S3 | Horizonte Alinhado ONS >>',
                 fontsize=9.2, fontweight='bold', color='#111827',
                 ha='center', va='center', zorder=5,
                 bbox=dict(boxstyle='round,pad=0.35', facecolor='#F8FAFC', edgecolor='#475569', alpha=0.96, lw=1.2))

        ax1.set_title(
            f'Painel de Benchmark V2.0 (Região {regiao_atual} — {len(df_polos_r)} Polos IBGE / {qtd_dias_janela} Dias): '
            f'Ensemble Ponderado + Kalman vs. {nome_benchmark_ons}',
            fontsize=11.8, fontweight='bold', pad=12
        )
        ax1.set_ylabel(f'Carga Horária Regional — {regiao_atual} (MW)', color='#1E3A8A', fontsize=10.5, fontweight='bold')

        l1, lb1 = ax1.get_legend_handles_labels()
        l2, lb2 = ax1_sol.get_legend_handles_labels()
        ax1.legend(l1 + l2, lb1 + lb2, loc='upper center', bbox_to_anchor=(0.5, -0.13), ncol=3, fontsize=8.3, frameon=True)

        erro_abs_ons_p = np.abs(df_plot.loc[mask_hist, 'Carga_Programada_ONS'] - df_plot.loc[mask_hist, 'Carga_MW'])
        erro_abs_v2_p  = np.abs(df_plot.loc[mask_hist, 'Pred_Congelada_S3'] - df_plot.loc[mask_hist, 'Carga_MW'])
        div_futura_p   = np.abs(df_plot.loc[mask_fut, 'Pred_V2_Hibrido'] - df_plot.loc[mask_fut, 'Carga_Programada_ONS'])

        ax2.plot(df_plot.loc[mask_hist, 'DataHora'], erro_abs_ons_p, color='#0284C7', linestyle='-.', linewidth=1.6, alpha=0.90,
                 label=f'Erro Horário Absoluto: {nome_benchmark_ons} (MAE: {mae_ons_g:.0f} MW)')
        ax2.plot(df_plot.loc[mask_hist, 'DataHora'], erro_abs_v2_p, color='#EA580C', linestyle='-', linewidth=1.9,
                 label=f'Erro Horário Absoluto: Modelo V2 Híbrido (MAE: {mae_v2_g:.0f} MW | Diferença: {ganho_vs_ons:+.1f}%)')
        ax2.fill_between(df_plot.loc[mask_hist, 'DataHora'], erro_abs_v2_p, erro_abs_ons_p,
                         where=(erro_abs_ons_p > erro_abs_v2_p), color='#22C55E', alpha=0.25,
                         label='Zona de Menor Erro Horário do Modelo V2 frente à Carga Programada ONS')
        ax2.plot(df_plot.loc[mask_fut, 'DataHora'], div_futura_p, color='#7C3AED', linestyle='--', linewidth=1.8,
                 label=f"Divergência Futura |V2 Híbrido - Carga Programada ONS| (até {dt_fim_plot.strftime('%d/%m %H:%M')})")

        ax2.axvline(ultima_dh_r, color='#111827', linestyle='-.', linewidth=1.8)
        ax2.set_title(f'Auditoria de Erro Horário Consolidado — {regiao_atual} (MAE 30d: V2 Híbrido vs. {nome_benchmark_ons}) e Divergência Futura',
                      fontsize=11.8, fontweight='bold', pad=12)
        ax2.set_ylabel('Erro Absoluto / Divergência (MW)', color='#1E293B', fontsize=10.5, fontweight='bold')

        dias_pt = ['Seg', 'Ter', 'Qua', 'Qui', 'Sex', 'Sáb', 'Dom']
        ticks_dias = pd.date_range(start=dt_ini_plot, end=dt_fim_plot.normalize() + pd.Timedelta(days=1), freq='D')
        labels_dias = [f"{d.strftime('%d/%m')} ({dias_pt[d.dayofweek]})" for d in ticks_dias]

        ticks_3h = pd.date_range(start=dt_ini_plot, end=dt_fim_plot, freq='3h')
        ticks_3h = ticks_3h[ticks_3h.hour != 0]
        labels_6h = [f"{h.hour:02d}h" if h.hour in (6, 12, 18) else "" for h in ticks_3h]

        for ax in [ax1, ax2]:
            ax.set_xticks(ticks_dias)
            ax.set_xticklabels(labels_dias, fontsize=9.5, fontweight='bold')
            ax.set_xticks(ticks_3h, minor=True)
            ax.set_xticklabels(labels_6h, minor=True, fontsize=7.5, color='#64748B')
            ax.tick_params(axis='x', which='minor', pad=2, length=3, color='#94A3B8')
            ax.tick_params(axis='x', which='major', pad=13, length=6)

            ax.grid(True, which='major', axis='x', linestyle='--', linewidth=0.9, alpha=0.75, color='#64748B')
            ax.grid(True, which='minor', axis='x', linestyle=':', linewidth=0.6, alpha=0.50, color='#94A3B8')
            ax.grid(True, which='major', axis='y', linestyle=':', linewidth=0.7, alpha=0.60, color='#94A3B8')
            ax.set_xlim(horas_p.min(), horas_p.max())

        ax2.legend(loc='upper center', bbox_to_anchor=(0.5, -0.18), ncol=2, fontsize=8.5, frameon=True)

        arq_png_r = caminhos_reg['painel_png']
        plt.savefig(arq_png_r, dpi=200, bbox_inches='tight')
        plt.close()
        s3_upload_v2(arq_png_r, os.path.basename(arq_png_r), obrigatorio=False)

        str_naive = f" | Naive-168h: {mape_naive_168h:.2f}%" if mape_naive_168h is not None else ""
        print(f"      -> [OK] {regiao_atual}: MAPE 24h = {mape_v2_g:.2f}% (Ponta: {mape_ponta:.2f}%) | "
              f"ONS Prog = {mape_ons_g:.2f}%{str_naive} | "
              f"MAE V2 = {mae_v2_g:.0f} vs ONS = {mae_ons_g:.0f} MW ({ganho_vs_ons:+.1f}%) | "
              f"Janela: {qtd_dias_janela}d até {dt_fim_plot.strftime('%d/%m %H:%M')}")

    metricas_nacionais['ultima_execucao_pipeline'] = core.agora_brt().strftime('%d/%m/%Y %H:%M')
    core.salvar_json_atomico(metricas_nacionais, ARQ_METRICAS_NACIONAL)
    s3_upload_v2(ARQ_METRICAS_NACIONAL, os.path.basename(ARQ_METRICAS_NACIONAL), obrigatorio=False)

    print("\n" + "=" * 88)
    print(f"[ETAPA 4/4 - SUCESSO] Script 1/3 concluído para: {REGIOES_PROCESSAR}!")
    print(f"                      Métricas Nacionais salvas em: {ARQ_METRICAS_NACIONAL}")
    print("=" * 88)


if __name__ == '__main__':
    executar_script_1()
