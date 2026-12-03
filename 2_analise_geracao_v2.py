"""
=============================================================================
 INSTITUTO FEDERAL DE SANTA CATARINA - IFSC
 PROJETO INTEGRADOR II (Versão 2.0 - Arquitetura Horária MLOps Nacional)
 ALUNO: Anderson Martins Lorenzoni

 Script 2/3: 2_analise_geracao_v2.py
 Descrição: Auditoria Horária Termo-Higrométrica e de Geração Renovável (ONS)
            Multi-Região e Multi-Estado (5 Regiões / 27 UFs do Brasil):
            - Integrado a 'pipeline_core_v2.py' com relógio BRT ('agora_brt'),
              escrita atômica (CSV/JSON), S3 seguro e requisições HTTP
              resilientes com backoff em 429/5xx.
            - Lê dinamicamente os polos e pesos ('peso_uf') de V2_POLOS_<REGIAO>.csv.
            - Processa os arquivos mensais GERACAO_USINA-2_YYYY_MM.csv em leitura
              única, extraindo Eólica e Solar FV para todas as 27 UFs (preservando
              NaN quando não há geração despachada na base Tipo 2).
            - Consulta o Open-Meteo Forecast (Vento 100m, Irradiação, Nebulosidade,
              Temperatura, Umidade e Chuva) em lotes de até 12 cidades (Anti-Ban),
              com validação estrita de cobertura horária ('Peso_Ok >= 0.99' hora
              a hora por UF) e fallback automático para o cache do AWS S3.
            - Sincroniza o horizonte de exibição 1:1 com a última hora publicada
              pela Carga Programada do ONS (Opção A, lida do manifesto do Script 1).
            - Gera os painéis indicativos triplos em 200 DPI com Auto-Escala e
              Alto Contraste por UF e atualiza o Manifesto Nacional para o Portal HTML.
=============================================================================
"""

import os
import glob
import json
import warnings
import requests
import pandas as pd
import numpy as np
import matplotlib
matplotlib.use('Agg')
import matplotlib.pyplot as plt

import pipeline_core_v2 as core

warnings.filterwarnings('ignore', category=FutureWarning)
warnings.filterwarnings('ignore', category=UserWarning, module='matplotlib')

print("=" * 88)
print("2/3 - AUDITORIA ESTADUAL HORÁRIA V2.0 NACIONAL (5 REGIÕES / 27 UFs + HORIZONTE ONS)")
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

GERAR_PNG_TODAS_UFS   = ENV_CTX['gerar_png_todas_ufs']
PAUSA_ENTRE_LOTES_SEG = 2.5

ARQ_JSON_POLOS_HTML    = os.path.join(PASTA_DADOS, 'V2_METADADOS_POLOS_HTML.json')
ARQ_CACHE_CARGA_SUL    = os.path.join(PASTA_DADOS, 'V2_CARGA_HORARIA_ONS_CACHE.csv')
ARQ_CACHE_CLIMA_UF_HO  = os.path.join(PASTA_DADOS, 'V2_CLIMA_ESTADUAL_HO_CACHE.csv')
ARQ_CACHE_GERACAO_UF   = os.path.join(PASTA_DADOS, 'V2_GERACAO_ESTADUAL_HO_CACHE.csv')
ARQ_METRICAS_SUL       = os.path.join(PASTA_DADOS, 'V2_RESUMO_METRICAS_HO.json')
ARQ_METRICAS_NACIONAL  = os.path.join(PASTA_DADOS, 'V2_RESUMO_METRICAS_NACIONAL.json')

HEADERS = core.HEADERS_HTTP
COLS_CLIMA_UF = ['Temp_UF', 'Umidade_UF', 'Chuva_UF', 'Vento100_UF', 'Radiacao_UF', 'Nuvens_UF']


def s3_download_v2(caminho_local, nome_objeto_s3, obrigatorio=False):
    return core.s3_download_v2(ENV_CTX, caminho_local, nome_objeto_s3, obrigatorio=obrigatorio)


def s3_upload_v2(caminho_local, nome_objeto_s3, obrigatorio=False):
    return core.s3_upload_v2(ENV_CTX, caminho_local, nome_objeto_s3, obrigatorio=obrigatorio)


def normalizar_texto_uf(txt):
    return (
        str(txt).upper()
        .replace('Á', 'A').replace('Ã', 'A').replace('Â', 'A')
        .replace('É', 'E').replace('Ê', 'E').replace('Í', 'I')
        .replace('Ó', 'O').replace('Ô', 'O').replace('Ú', 'U')
        .replace('Ç', 'C').replace('.', '').strip()
    )


def limites_seguros_serie(serie, pad_inf=0.0, pad_sup=1.0):
    """Retorna (min, max) finitos de uma série, com fallback seguro se tudo for NaN."""
    vals = pd.to_numeric(serie, errors='coerce').dropna()
    if vals.empty:
        return pad_inf, pad_sup
    return float(vals.min()), float(vals.max())


# ============================================================================
# 2. CARREGAMENTO DINÂMICO DOS POLOS DE TODAS AS REGIÕES VIA CSV / JSON
# ============================================================================
def carregar_todos_polos_ativos():
    quadros = []
    for reg in REGIOES_PROCESSAR:
        arq_csv = os.path.join(PASTA_DADOS, f'V2_POLOS_{reg}.csv')
        if not os.path.exists(arq_csv):
            s3_download_v2(arq_csv, os.path.basename(arq_csv), obrigatorio=False)

        if os.path.exists(arq_csv):
            df_r = pd.read_csv(arq_csv, dtype={'cod_ibge': str})
            if 'regiao' not in df_r.columns:
                df_r['regiao'] = reg
            quadros.append(df_r)
        elif os.path.exists(ARQ_JSON_POLOS_HTML):
            with open(ARQ_JSON_POLOS_HTML, 'r', encoding='utf-8') as f:
                meta = json.load(f)
            reg_data = meta.get('regioes', {}).get(reg)
            if reg_data:
                linhas = []
                for uf_k, uf_info in reg_data['estados'].items():
                    for cid in uf_info['cidades']:
                        linhas.append({
                            'regiao': reg,
                            'subsistema_ons': reg_data.get('subsistema_ons', reg),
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
                quadros.append(pd.DataFrame(linhas))

    if not quadros:
        raise FileNotFoundError("Nenhum arquivo V2_POLOS_<REGIAO>.csv encontrado! Execute '0_config_polos_ibge_v2.py' primeiro.")

    df_total = pd.concat(quadros, ignore_index=True)
    df_total['uf'] = df_total['uf'].apply(normalizar_texto_uf)
    df_total['sigla_uf'] = df_total['sigla_uf'].astype(str).str.upper().str.strip()

    soma_uf = df_total.groupby('sigla_uf')['peso_uf'].transform('sum')
    df_total['peso_uf'] = df_total['peso_uf'] / np.where(soma_uf > 0, soma_uf, 1.0)

    df_total['lote_global_api'] = (np.arange(len(df_total)) // 12) + 1
    return df_total


# ============================================================================
# 3. SINCRONIZAÇÃO DOS MARCOS DE CORTE E HORIZONTE ONS (OPÇÃO A - SCRIPT 1)
# ============================================================================
def carregar_marcos_horarios_por_regiao():
    if not os.path.exists(ARQ_METRICAS_NACIONAL):
        s3_download_v2(ARQ_METRICAS_NACIONAL, os.path.basename(ARQ_METRICAS_NACIONAL), obrigatorio=False)

    met_nac_lido = {'regioes': {}}
    if os.path.exists(ARQ_METRICAS_NACIONAL):
        try:
            with open(ARQ_METRICAS_NACIONAL, 'r', encoding='utf-8') as f:
                met_nac_lido = json.load(f)
        except Exception as e:
            print(f"      [AVISO MANIFESTO] Falha ao ler '{os.path.basename(ARQ_METRICAS_NACIONAL)}': {e}")

    fallback_corte = None
    if os.path.exists(ARQ_CACHE_CARGA_SUL):
        try:
            df_c = pd.read_csv(ARQ_CACHE_CARGA_SUL)
            fallback_corte = pd.to_datetime(df_c['DataHora']).max()
        except Exception:
            pass
    if fallback_corte is None or pd.isna(fallback_corte):
        fallback_corte = (core.agora_brt() - pd.Timedelta(days=1)).normalize() + pd.Timedelta(hours=23)

    marcos = {}
    for reg in TODAS_REGIOES_BRASIL:
        suf = "" if reg == "SUL" else f"_{reg}"
        arq_m_reg = os.path.join(PASTA_DADOS, f'V2_RESUMO_METRICAS_HO{suf}.json')
        info_r = met_nac_lido.get('regioes', {}).get(reg, {}).copy()
        if os.path.exists(arq_m_reg):
            try:
                with open(arq_m_reg, 'r', encoding='utf-8') as f:
                    info_r.update(json.load(f))
            except Exception:
                pass

        dh_corte = pd.to_datetime(info_r.get('ultima_atualizacao_ons'), format='%d/%m/%Y %H:%M', errors='coerce')
        if pd.isna(dh_corte):
            dh_corte = fallback_corte

        dh_prog = pd.to_datetime(info_r.get('ultima_atualizacao_programada_ons'), format='%d/%m/%Y %H:%M', errors='coerce')
        if pd.isna(dh_prog) or dh_prog <= dh_corte:
            dh_prog = dh_corte.normalize() + pd.Timedelta(days=2, hours=23)

        marcos[reg] = {
            'corte': dh_corte,
            'fim_prog': dh_prog
        }

    return marcos


# ============================================================================
# 4. INGESTÃO UNIFICADA DA GERAÇÃO EÓLICA E SOLAR POR UF (27 ESTADOS - ONS)
# ============================================================================
def carregar_geracao_estadual_ons(dt_referencia, mapa_identificacao_uf):
    if not os.path.exists(ARQ_CACHE_GERACAO_UF):
        s3_download_v2(ARQ_CACHE_GERACAO_UF, os.path.basename(ARQ_CACHE_GERACAO_UF), obrigatorio=False)

    mes_atual = dt_referencia.strftime('%Y_%m')
    mes_ant = (dt_referencia.replace(day=1) - pd.Timedelta(days=1)).strftime('%Y_%m')
    meses_ativos = sorted(list({mes_ant, mes_atual}))

    quadros = []
    for m_str in meses_ativos:
        arq_local = os.path.join(PASTA_DADOS, f"GERACAO_USINA-2_{m_str}.csv")
        arq_v1 = os.path.join(PASTA_DADOS_V1, f"GERACAO_USINA_{m_str}.csv")

        if not os.path.exists(arq_local):
            if os.path.exists(arq_v1) and m_str != mes_atual:
                arq_local = arq_v1
            else:
                url_g = f"https://ons-aws-prod-opendata.s3.amazonaws.com/dataset/geracao_usina_2_ho/GERACAO_USINA-2_{m_str}.csv"
                try:
                    r_g = requests.get(url_g, headers=HEADERS, timeout=60)
                    if r_g.status_code == 200 and len(r_g.content) > 1000:
                        with open(arq_local, 'wb') as f:
                            f.write(r_g.content)
                        print(f"      -> Base GERACAO_USINA-2_{m_str}.csv baixada do S3 ONS.")
                except Exception as e:
                    print(f"      [AVISO] Falha ao baixar GERACAO_USINA-2_{m_str}.csv: {e}")

        if os.path.exists(arq_local):
            try:
                try:
                    df_g = pd.read_csv(arq_local, sep=';', encoding='utf-8')
                except UnicodeDecodeError:
                    df_g = pd.read_csv(arq_local, sep=';', encoding='latin1')

                df_g['Tipo_Fonte'] = np.where(
                    df_g['nom_tipousina'].astype(str).str.upper().str.contains('EOLIEL'), 'EOLICA',
                    np.where(df_g['nom_tipousina'].astype(str).str.upper().str.contains('FOTOVOLTAICA'), 'SOLAR', 'OUTRA')
                )
                df_ren = df_g[df_g['Tipo_Fonte'].isin(['EOLICA', 'SOLAR'])].copy()

                col_uf = 'id_estado' if 'id_estado' in df_ren.columns else 'nom_estado'
                df_ren['UF_Bruta'] = df_ren[col_uf].apply(normalizar_texto_uf)
                df_ren['Sigla_UF'] = df_ren['UF_Bruta'].map(mapa_identificacao_uf)
                df_ren = df_ren[df_ren['Sigla_UF'].notna()].copy()

                df_ren['DataHora'] = pd.to_datetime(df_ren['din_instante'], errors='coerce').dt.tz_localize(None).dt.floor('h')
                df_ren['val_geracao'] = pd.to_numeric(df_ren['val_geracao'].astype(str).str.replace(',', '.', regex=False), errors='coerce')

                agrup = df_ren.groupby(['DataHora', 'Sigla_UF', 'Tipo_Fonte'], as_index=False)['val_geracao'].sum()
                piv = agrup.pivot_table(index=['DataHora', 'Sigla_UF'], columns='Tipo_Fonte', values='val_geracao', fill_value=np.nan).reset_index()
                if 'EOLICA' not in piv.columns:
                    piv['EOLICA'] = np.nan
                if 'SOLAR' not in piv.columns:
                    piv['SOLAR'] = np.nan
                piv.rename(columns={'EOLICA': 'Eolica_ONS_MW', 'SOLAR': 'Solar_ONS_MW'}, inplace=True)
                quadros.append(piv[['DataHora', 'Sigla_UF', 'Eolica_ONS_MW', 'Solar_ONS_MW']])
                print(f"      -> Mês {m_str}: geração horária Eólica e Solar extraída para {piv['Sigla_UF'].nunique()} UFs.")
            except Exception as e:
                print(f"      [ERRO] Falha ao processar {arq_local}: {e}")

    arquivos_brutos = glob.glob(os.path.join(PASTA_DADOS, "GERACAO_USINA-2_*.csv"))
    for arq_b in arquivos_brutos:
        nome_b = os.path.basename(arq_b)
        if not any(m_ativo in nome_b for m_ativo in meses_ativos):
            try:
                os.remove(arq_b)
                print(f"      [AUTO-LIMPEZA] Arquivo bruto antigo removido do disco: {nome_b}")
            except Exception:
                pass

    if quadros:
        df_ger_uf = pd.concat(quadros, ignore_index=True).sort_values(['Sigla_UF', 'DataHora']).drop_duplicates(['Sigla_UF', 'DataHora'], keep='last').reset_index(drop=True)
        core.salvar_csv_atomico(df_ger_uf, ARQ_CACHE_GERACAO_UF)
        s3_upload_v2(ARQ_CACHE_GERACAO_UF, os.path.basename(ARQ_CACHE_GERACAO_UF))
        return df_ger_uf
    elif os.path.exists(ARQ_CACHE_GERACAO_UF):
        df_ger_uf = pd.read_csv(ARQ_CACHE_GERACAO_UF)
        df_ger_uf['DataHora'] = pd.to_datetime(df_ger_uf['DataHora']).dt.tz_localize(None).dt.floor('h')
        return df_ger_uf
    return pd.DataFrame(columns=['DataHora', 'Sigla_UF', 'Eolica_ONS_MW', 'Solar_ONS_MW'])


# ============================================================================
# 5. COLETA CLIMÁTICA HORÁRIA POR UF EM LOTES DE 12 CIDADES (OPEN-METEO)
# ============================================================================
def acumular_lote_clima_estadual(dados_json, grp_lote, acum_por_uf, meta_por_uf):
    """
    Acumula os dados horários de um lote Open-Meteo ponderados por 'peso_uf'
    contabilizando 'Peso_Ok' HORA A HORA por UF. Garante que horas com NaN em
    algum polo não distorçam a média ponderada estadual.
    """
    if dados_json is None:
        return
    if isinstance(dados_json, dict):
        dados_json = [dados_json]

    cols_num_peso = ['Peso_Ok'] + COLS_CLIMA_UF
    for (_, row_polo), bloco in zip(grp_lote.iterrows(), dados_json):
        if not isinstance(bloco, dict) or 'hourly' not in bloco:
            continue
        sig_uf = str(row_polo['sigla_uf'])
        nom_uf = str(row_polo['uf'])
        reg_uf = str(row_polo['regiao'])
        peso   = float(row_polo['peso_uf'])
        h_data = bloco['hourly']
        idx_t  = pd.to_datetime(h_data['time']).tz_localize(None).floor('h')

        t_s = pd.to_numeric(pd.Series(h_data['temperature_2m']), errors='coerce')
        u_s = pd.to_numeric(pd.Series(h_data['relative_humidity_2m']), errors='coerce')
        c_s = pd.to_numeric(pd.Series(h_data['precipitation']), errors='coerce')
        v_s = pd.to_numeric(pd.Series(h_data['wind_speed_10m'] if 'wind_speed_100m' not in h_data else h_data['wind_speed_100m']), errors='coerce')
        r_s = pd.to_numeric(pd.Series(h_data['shortwave_radiation']), errors='coerce')
        n_s = pd.to_numeric(pd.Series(h_data['cloud_cover']), errors='coerce')

        valido_h = (t_s.notna() & u_s.notna() & c_s.notna() & v_s.notna() & r_s.notna() & n_s.notna()).astype(float)
        df_p = pd.DataFrame({
            'DataHora':    idx_t,
            'Peso_Ok':     valido_h * peso,
            'Temp_UF':     t_s * peso,
            'Umidade_UF':  u_s * peso,
            'Chuva_UF':    c_s * peso,
            'Vento100_UF': v_s * peso,
            'Radiacao_UF': r_s * peso,
            'Nuvens_UF':   n_s * peso
        }).dropna()

        if df_p.empty:
            continue

        df_p_idx = df_p.set_index('DataHora')[cols_num_peso]
        meta_por_uf[sig_uf] = {'UF_Padrao': nom_uf, 'Regiao': reg_uf}
        if sig_uf not in acum_por_uf:
            acum_por_uf[sig_uf] = df_p_idx
        else:
            acum_por_uf[sig_uf] = acum_por_uf[sig_uf].add(df_p_idx, fill_value=0.0)


def consolidar_clima_estadual_valido(acum_por_uf, meta_por_uf, limiar_peso=0.99):
    """
    Filtra apenas as horas de cada UF com cobertura >= limiar_peso (99% do peso
    estadual), evitando médias subestimadas quando um polo retorna lacuna.
    """
    quadros_uf = []
    for sig_uf, df_u in acum_por_uf.items():
        df_ok = df_u[df_u['Peso_Ok'] >= limiar_peso].copy()
        horas_descartadas = int(len(df_u) - len(df_ok))
        if df_ok.empty:
            max_p = float(df_u['Peso_Ok'].max()) * 100.0 if not df_u.empty else 0.0
            print(f"      [AVISO FALLBACK] Cobertura insuficiente para {sig_uf} (máx {max_p:.1f}%). Preservando cache.")
            continue
        if horas_descartadas > 0:
            print(f"      [AUDITORIA CLIMA {sig_uf}] {horas_descartadas}h descartada(s) por cobertura < {limiar_peso*100:.0f}%.")

        df_ok.drop(columns=['Peso_Ok'], inplace=True)
        df_ok = df_ok.reset_index()
        df_ok['Sigla_UF']  = sig_uf
        df_ok['UF_Padrao'] = meta_por_uf[sig_uf]['UF_Padrao']
        df_ok['Regiao']    = meta_por_uf[sig_uf]['Regiao']
        quadros_uf.append(df_ok)

    return pd.concat(quadros_uf, ignore_index=True) if quadros_uf else pd.DataFrame()


def obter_clima_estadual_horario_em_lotes(df_polos, total_lotes):
    if not os.path.exists(ARQ_CACHE_CLIMA_UF_HO):
        s3_download_v2(ARQ_CACHE_CLIMA_UF_HO, os.path.basename(ARQ_CACHE_CLIMA_UF_HO), obrigatorio=False)

    vars_ho = "temperature_2m,relative_humidity_2m,precipitation,wind_speed_100m,shortwave_radiation,cloud_cover"
    acum_por_uf = {}
    meta_por_uf = {}

    for num_lote, grp_lote in df_polos.groupby('lote_global_api', sort=True):
        ufs_no_lote = ", ".join(grp_lote['sigla_uf'].unique().tolist())
        print(f"      -> Consultando Lote {num_lote}/{total_lotes} ({len(grp_lote)} cidades | UFs: {ufs_no_lote})...")
        lats = ','.join(grp_lote['lat'].astype(str).tolist())
        lons = ','.join(grp_lote['lon'].astype(str).tolist())

        url_fcst = (
            f"https://api.open-meteo.com/v1/forecast?latitude={lats}&longitude={lons}"
            f"&past_days=14&forecast_days=8&hourly={vars_ho}&timezone=America/Sao_Paulo"
        )
        dados_json = core.requisicao_segura_open_meteo(url_fcst, pausa_base=PAUSA_ENTRE_LOTES_SEG, max_tentativas=6, timeout=60)
        if dados_json is None:
            print(f"      [AVISO FALLBACK] Lote {num_lote} ({ufs_no_lote}) indisponível na Open-Meteo. Mantendo cache para UFs afetadas.")
            continue
        acumular_lote_clima_estadual(dados_json, grp_lote, acum_por_uf, meta_por_uf)

    df_novo = consolidar_clima_estadual_valido(acum_por_uf, meta_por_uf, limiar_peso=0.99)
    if not df_novo.empty:
        if os.path.exists(ARQ_CACHE_CLIMA_UF_HO):
            try:
                df_ant = pd.read_csv(ARQ_CACHE_CLIMA_UF_HO)
                df_ant['DataHora'] = pd.to_datetime(df_ant['DataHora']).dt.tz_localize(None).dt.floor('h')
                if 'Sigla_UF' in df_ant.columns:
                    df_novo = pd.concat([df_ant, df_novo], ignore_index=True)
            except Exception as e:
                print(f"      [AVISO CACHE CLIMA UF] Falha ao ler cache anterior: {e}")

        df_novo = df_novo.sort_values(['Sigla_UF', 'DataHora']).drop_duplicates(['Sigla_UF', 'DataHora'], keep='last').reset_index(drop=True)
        core.salvar_csv_atomico(df_novo, ARQ_CACHE_CLIMA_UF_HO)
        s3_upload_v2(ARQ_CACHE_CLIMA_UF_HO, os.path.basename(ARQ_CACHE_CLIMA_UF_HO))
        print(f"      -> Clima horário estadual consolidado ({len(df_novo)} registros UF-hora em {df_novo['Sigla_UF'].nunique()} estados).")
        return df_novo

    if os.path.exists(ARQ_CACHE_CLIMA_UF_HO):
        print("      [AVISO FALLBACK] Nenhum lote climático estadual retornado. Seguindo com o cache existente.")
        df_c = pd.read_csv(ARQ_CACHE_CLIMA_UF_HO)
        df_c['DataHora'] = pd.to_datetime(df_c['DataHora']).dt.tz_localize(None).dt.floor('h')
        return df_c
    raise RuntimeError("Não foi possível obter os dados climáticos estaduais.")


# ============================================================================
# 6. EXECUÇÃO PRINCIPAL E RENDERIZAÇÃO DOS PAINÉIS ESTADUAIS (200 DPI)
# ============================================================================
def executar_script_2():
    print(f"\n[1/4] Carregando Malhas Estaduais de Polos IBGE para: {REGIOES_PROCESSAR}...")
    df_polos_nacional = carregar_todos_polos_ativos()
    total_lotes_nacional = int(df_polos_nacional['lote_global_api'].max())

    mapa_identificacao_uf = {}
    for _, r_uf in df_polos_nacional[['regiao', 'uf', 'sigla_uf']].drop_duplicates().iterrows():
        sig = r_uf['sigla_uf']
        nom = r_uf['uf']
        mapa_identificacao_uf[sig] = sig
        mapa_identificacao_uf[nom] = sig
        if nom == 'DIST FEDERAL':
            mapa_identificacao_uf['DISTRITO FEDERAL'] = sig

    print(f"      -> Malha Nacional carregada: {len(df_polos_nacional)} polos em "
          f"{df_polos_nacional['sigla_uf'].nunique()} UFs ({total_lotes_nacional} lotes de API).")

    marcos_por_regiao = carregar_marcos_horarios_por_regiao()
    ultima_dh_ons_global = max(m['corte'] for m in marcos_por_regiao.values())
    print(f"      -> Marco de Corte Consolidado ONS S3: {ultima_dh_ons_global.strftime('%d/%m/%Y %H:%M')}")
    for reg in REGIOES_PROCESSAR:
        m_r = marcos_por_regiao[reg]
        n_dias_r = int((m_r['fim_prog'].normalize() - (m_r['corte'].normalize() - pd.Timedelta(days=5))).days) + 1
        print(f"         * {reg:<13}: Corte={m_r['corte'].strftime('%d/%m %H:%M')} | "
              f"Horizonte ONS={m_r['fim_prog'].strftime('%d/%m %H:%M')} ({n_dias_r} dias)")

    print("\n[2/4] Processando Geração Horária Eólica e Fotovoltaica por Estado (ONS Tipo 2)...")
    df_geracao_uf = carregar_geracao_estadual_ons(ultima_dh_ons_global, mapa_identificacao_uf)

    print(f"\n[3/4] Coletando Clima Horário Estadual em {total_lotes_nacional} Lote(s) Anti-Ban (Vento 100m, Radiação, Nuvens, Temp, Umidade e Chuva)...")
    df_clima_uf = obter_clima_estadual_horario_em_lotes(df_polos_nacional, total_lotes_nacional)

    print("\n[4/4] Calculando Balanço Renovável Indicativo e Renderizando Painéis Estaduais Triplos...")

    dias_pt = ['Seg', 'Ter', 'Qua', 'Qui', 'Sex', 'Sáb', 'Dom']
    resumo_renovavel_por_regiao = {reg: {} for reg in REGIOES_PROCESSAR}

    ufs_unicas = df_polos_nacional[['regiao', 'uf', 'sigla_uf']].drop_duplicates().reset_index(drop=True)

    for _, row_u in ufs_unicas.iterrows():
        reg_nome  = str(row_u['regiao'])
        uf_nome   = str(row_u['uf'])
        sigla_uf  = str(row_u['sigla_uf'])
        qtd_polos = int((df_polos_nacional['sigla_uf'] == sigla_uf).sum())

        marco_r       = marcos_por_regiao.get(reg_nome, {'corte': ultima_dh_ons_global, 'fim_prog': ultima_dh_ons_global + pd.Timedelta(days=2)})
        ultima_dh_ons = marco_r['corte']
        dia_corte     = ultima_dh_ons.normalize()
        dt_ini_plot   = dia_corte - pd.Timedelta(days=5)
        dt_fim_plot   = marco_r['fim_prog']
        qtd_dias_jan  = int((dt_fim_plot.normalize() - dt_ini_plot).days) + 1

        ticks_dias  = pd.date_range(start=dt_ini_plot, end=dt_fim_plot.normalize() + pd.Timedelta(days=1), freq='D')
        labels_dias = [f"{d.strftime('%d/%m')} ({dias_pt[d.dayofweek]})" for d in ticks_dias]

        ticks_3h  = pd.date_range(start=dt_ini_plot, end=dt_fim_plot, freq='3h')
        ticks_3h  = ticks_3h[ticks_3h.hour != 0]
        labels_6h = [f"{h.hour:02d}h" if h.hour in (6, 12, 18) else "" for h in ticks_3h]

        sub_clima = df_clima_uf[(df_clima_uf['Sigla_UF'] == sigla_uf) & (df_clima_uf['DataHora'] >= dt_ini_plot) & (df_clima_uf['DataHora'] <= dt_fim_plot)].copy()
        sub_ger   = df_geracao_uf[(df_geracao_uf['Sigla_UF'] == sigla_uf) & (df_geracao_uf['DataHora'] >= dt_ini_plot) & (df_geracao_uf['DataHora'] <= dt_fim_plot)].copy()

        if sub_clima.empty:
            continue

        df_uf = pd.merge(sub_clima, sub_ger[['DataHora', 'Eolica_ONS_MW', 'Solar_ONS_MW']], on='DataHora', how='left')
        df_uf = core.reindexar_grade_horaria(df_uf, col_tempo='DataHora')
        for col_fix in ['Sigla_UF', 'UF_Padrao', 'Regiao']:
            if col_fix in df_uf.columns:
                df_uf[col_fix] = df_uf[col_fix].ffill().bfill()
        for col_num in COLS_CLIMA_UF:
            if col_num in df_uf.columns:
                df_uf[col_num] = pd.to_numeric(df_uf[col_num], errors='coerce')

        horas_u   = df_uf['DataHora']
        mask_hist = df_uf['DataHora'] <= ultima_dh_ons
        mask_fut  = df_uf['DataHora'] >= ultima_dh_ons

        mask_sol_cal = mask_hist & (df_uf['Radiacao_UF'] > 15) & (df_uf['Solar_ONS_MW'] > 0)
        fator_sol_uf = float(df_uf.loc[mask_sol_cal, 'Solar_ONS_MW'].sum() / df_uf.loc[mask_sol_cal, 'Radiacao_UF'].sum()) if mask_sol_cal.sum() > 5 else 0.0
        df_uf['Solar_Proj_MW'] = np.where(df_uf['Radiacao_UF'] > 5, df_uf['Radiacao_UF'] * fator_sol_uf, 0.0)

        max_eol_hist = float(df_uf.loc[mask_hist, 'Eolica_ONS_MW'].max()) if (mask_hist.sum() > 0 and df_uf.loc[mask_hist, 'Eolica_ONS_MW'].notna().any()) else 0.0
        max_sol_hist = float(df_uf.loc[mask_hist, 'Solar_ONS_MW'].max()) if (mask_hist.sum() > 0 and df_uf.loc[mask_hist, 'Solar_ONS_MW'].notna().any()) else 0.0

        if max_eol_hist > 1.0:
            denom_eol = float(np.maximum(1.0, (df_uf.loc[mask_hist, 'Vento100_UF'] ** 2.5)).sum())
            fator_eol_uf = float(df_uf.loc[mask_hist, 'Eolica_ONS_MW'].sum() / denom_eol) if denom_eol > 0 else 0.0
            df_uf['Eolica_Proj_MW'] = np.clip((df_uf['Vento100_UF'] ** 2.5) * fator_eol_uf, 0.0, max_eol_hist * 1.15)
        else:
            df_uf['Eolica_Proj_MW'] = 0.0

        df_ult_dia = df_uf[df_uf['DataHora'].dt.normalize() == dia_corte]
        info_balanco = {
            'sigla_uf': sigla_uf,
            'regiao': reg_nome,
            'qtd_polos': qtd_polos,
            'data_apuracao': dia_corte.strftime('%d/%m/%Y'),
            'janela_exibicao_dias': qtd_dias_jan,
            'eolica_media_mw': round(float(df_ult_dia['Eolica_ONS_MW'].mean()), 2) if (not df_ult_dia.empty and df_ult_dia['Eolica_ONS_MW'].notna().any()) else 0.0,
            'eolica_pico_mw':  round(float(df_ult_dia['Eolica_ONS_MW'].max()), 2) if (not df_ult_dia.empty and df_ult_dia['Eolica_ONS_MW'].notna().any()) else 0.0,
            'solar_media_mw':  round(float(df_ult_dia['Solar_ONS_MW'].mean()), 2) if (not df_ult_dia.empty and df_ult_dia['Solar_ONS_MW'].notna().any()) else 0.0,
            'solar_pico_mw':   round(float(df_ult_dia['Solar_ONS_MW'].max()), 2) if (not df_ult_dia.empty and df_ult_dia['Solar_ONS_MW'].notna().any()) else 0.0,
            'temp_media_c':    round(float(df_ult_dia['Temp_UF'].mean()), 1) if (not df_ult_dia.empty and df_ult_dia['Temp_UF'].notna().any()) else 0.0,
            'chuva_acum_mm':   round(float(df_ult_dia['Chuva_UF'].sum()), 1) if (not df_ult_dia.empty and df_ult_dia['Chuva_UF'].notna().any()) else 0.0
        }
        resumo_renovavel_por_regiao[reg_nome][uf_nome] = info_balanco

        if not GERAR_PNG_TODAS_UFS and reg_nome != 'SUL':
            continue

        fig, (ax1, ax2, ax3) = plt.subplots(3, 1, figsize=(15.5, 14.2), dpi=200, gridspec_kw={'height_ratios': [1, 1, 1.05]})
        plt.subplots_adjust(hspace=0.52, bottom=0.08, top=0.94)

        dias_unicos = pd.date_range(start=dt_ini_plot, end=dt_fim_plot.normalize(), freq='D')
        for idx_d, d_atual in enumerate(dias_unicos):
            ini_p = d_atual + pd.Timedelta(hours=18)
            fim_p = d_atual + pd.Timedelta(hours=21)
            for ax_i in (ax1, ax2, ax3):
                ax_i.axvspan(ini_p, fim_p, color='#EF4444', alpha=0.06,
                             label='Janela de Ponta (18h–21h)' if (idx_d == 0 and ax_i == ax1) else "")

        # SUBGRÁFICO 1: TEMPERATURA, UMIDADE E PRECIPITAÇÃO
        ax1_u = ax1.twinx()
        ax1_p = ax1.twinx()
        ax1_p.spines['right'].set_position(('outward', 54))

        ax1_p.bar(df_uf.loc[mask_hist, 'DataHora'], df_uf.loc[mask_hist, 'Chuva_UF'], width=0.032,
                  color='#0284C7', alpha=0.55, label='Precipitação Consolidada (mm/h)')
        ax1_p.bar(df_uf.loc[mask_fut, 'DataHora'], df_uf.loc[mask_fut, 'Chuva_UF'], width=0.032,
                  color='#38BDF8', alpha=0.45, hatch='//', edgecolor='#0369A1', label='Precipitação Projetada (mm/h)')
        _, max_chuva = limites_seguros_serie(df_uf['Chuva_UF'], 0.0, 0.0)
        ax1_p.set_ylim(0, max_chuva * 1.25 if max_chuva > 0.05 else 1.0)
        ax1_p.set_ylabel('Precipitação (mm/h)', color='#0284C7', fontsize=10, fontweight='bold')
        ax1_p.tick_params(axis='y', labelcolor='#0284C7')

        ax1_u.fill_between(horas_u, 0, df_uf['Umidade_UF'], color='#C084FC', alpha=0.10)
        ax1_u.plot(df_uf.loc[mask_hist, 'DataHora'], df_uf.loc[mask_hist, 'Umidade_UF'],
                   color='#7E22CE', linestyle='-', linewidth=1.7, alpha=0.90, label='Umidade Relativa Consolidada [Contínua] (%)')
        ax1_u.plot(df_uf.loc[mask_fut, 'DataHora'], df_uf.loc[mask_fut, 'Umidade_UF'],
                   color='#9333EA', linestyle='--', linewidth=1.7, alpha=0.90, label='Umidade Relativa Projetada [Tracejada] (%)')
        u_min_raw, u_max_raw = limites_seguros_serie(df_uf['Umidade_UF'], 20.0, 90.0)
        u_min = max(0.0, u_min_raw - 4.0)
        u_max = min(105.0, u_max_raw + 4.0)
        ax1_u.set_ylim(u_min, u_max if u_max > u_min else u_min + 10.0)
        ax1_u.set_ylabel('Umidade Relativa (%)', color='#7E22CE', fontsize=10, fontweight='bold')
        ax1_u.tick_params(axis='y', labelcolor='#7E22CE')

        ax1.plot(df_uf.loc[mask_hist, 'DataHora'], df_uf.loc[mask_hist, 'Temp_UF'],
                 color='#DC2626', linestyle='-', linewidth=2.3, label='Temperatura Ponderada Consolidada [Contínua] (°C)')
        ax1.plot(df_uf.loc[mask_fut, 'DataHora'], df_uf.loc[mask_fut, 'Temp_UF'],
                 color='#EF4444', linestyle='--', marker='o', markersize=2.5, linewidth=2.0,
                 label='Temperatura Projetada Open-Meteo [Tracejada] (°C)')
        ax1.axvline(ultima_dh_ons, color='#111827', linestyle='-.', linewidth=1.7)

        t_min, t_max = limites_seguros_serie(df_uf['Temp_UF'], 15.0, 30.0)
        t_span = max(2.0, t_max - t_min)
        y1_min, y1_max = t_min - (t_span * 0.10), t_max + (t_span * 0.22)
        ax1.set_ylim(y1_min, y1_max)
        ax1.text(ultima_dh_ons - pd.Timedelta(hours=2), y1_max - (t_span * 0.06),
                 '<< Consolidado S3 | Horizonte Alinhado ONS >>',
                 fontsize=9.0, fontweight='bold', color='#111827', ha='center', va='center', zorder=5,
                 bbox=dict(boxstyle='round,pad=0.32', facecolor='#F8FAFC', edgecolor='#475569', alpha=0.96, lw=1.1))

        ax1.set_title(f'1. Dinâmica Termo-Higrométrica Horária Ponderada ({qtd_polos} Polos IBGE - {uf_nome} [{sigla_uf}]): Temperatura, Umidade e Precipitação',
                      fontsize=11.6, fontweight='bold', pad=10)
        ax1.set_ylabel('Temperatura Ponderada (°C)', color='#DC2626', fontsize=10, fontweight='bold')
        ax1.tick_params(axis='y', labelcolor='#DC2626')

        h1, l1 = ax1.get_legend_handles_labels()
        hu, lu = ax1_u.get_legend_handles_labels()
        hp, lp = ax1_p.get_legend_handles_labels()
        ax1.legend(h1 + hu + hp, l1 + lu + lp, loc='upper center', bbox_to_anchor=(0.5, -0.15), ncol=3, fontsize=8.1, frameon=True)

        # SUBGRÁFICO 2: VENTOS (100m) E GERAÇÃO EÓLICA
        ax2_v = ax2.twinx()
        ax2_v.plot(df_uf.loc[mask_hist, 'DataHora'], df_uf.loc[mask_hist, 'Vento100_UF'],
                   color='#334155', linestyle='-', linewidth=1.6, alpha=0.85, label='Vento a 100m Consolidado [Contínua] (km/h)')
        ax2_v.plot(df_uf.loc[mask_fut, 'DataHora'], df_uf.loc[mask_fut, 'Vento100_UF'],
                   color='#64748B', linestyle='--', linewidth=1.6, alpha=0.90, label='Vento a 100m Projetado [Tracejada] (km/h)')
        v_min_raw, v_max_raw = limites_seguros_serie(df_uf['Vento100_UF'], 0.0, 20.0)
        v_min = max(0.0, v_min_raw * 0.80)
        v_max = v_max_raw * 1.15
        ax2_v.set_ylim(v_min, v_max if v_max > v_min else v_min + 10.0)
        ax2_v.set_ylabel('Velocidade do Vento a 100m (km/h)', color='#334155', fontsize=10, fontweight='bold')
        ax2_v.tick_params(axis='y', labelcolor='#334155')

        if max_eol_hist > 1.0:
            ax2.fill_between(df_uf.loc[mask_hist, 'DataHora'], 0, df_uf.loc[mask_hist, 'Eolica_ONS_MW'], color='#14B8A6', alpha=0.22)
            ax2.plot(df_uf.loc[mask_hist, 'DataHora'], df_uf.loc[mask_hist, 'Eolica_ONS_MW'],
                     color='#0F766E', linestyle='-', linewidth=2.2, label='Geração Eólica Real ONS [Contínua] (MW Médio)')
            ax2.fill_between(df_uf.loc[mask_fut, 'DataHora'], 0, df_uf.loc[mask_fut, 'Eolica_Proj_MW'],
                             color='#2DD4BF', alpha=0.14, hatch='///', edgecolor='#0D9488')
            ax2.plot(df_uf.loc[mask_fut, 'DataHora'], df_uf.loc[mask_fut, 'Eolica_Proj_MW'],
                     color='#0D9488', linestyle='--', marker='o', markersize=2.5, linewidth=2.0,
                     label=f"Aproximação Indicativa Eólica [Tracejada] (até {dt_fim_plot.strftime('%d/%m %H:%M')})")
            media_eol = float(df_uf.loc[mask_hist, 'Eolica_ONS_MW'].mean())
            ax2.axhline(media_eol, color='#0F766E', linestyle=':', linewidth=1.3, label=f'Média Consolidada do Período ({media_eol:.1f} MW)')
            _, eol_max_obs = limites_seguros_serie(df_uf['Eolica_ONS_MW'], 0.0, 0.0)
            _, eol_max_prj = limites_seguros_serie(df_uf['Eolica_Proj_MW'], 0.0, 0.0)
            eol_max = max(eol_max_obs, eol_max_prj)
            ax2.set_ylim(0, eol_max * 1.15 if eol_max > 0 else 10.0)
        else:
            ax2.plot(horas_u, np.zeros(len(horas_u)), color='#0F766E', linestyle='-', linewidth=1.5, label='Geração Eólica ONS Tipo 2 (Sem despacho / MMGD)')
            ax2.set_ylim(0, 1.0)
            meio_tempo = dt_ini_plot + (dt_fim_plot - dt_ini_plot) / 2
            ax2.text(meio_tempo, 0.52, 'Sem geração eólica despachada na base Tipo 2 do ONS (ou classificada como MMGD)',
                     fontsize=10.2, fontweight='bold', color='#0F766E', ha='center', va='center',
                     bbox=dict(boxstyle='round,pad=0.4', facecolor='#F0FDFA', edgecolor='#0F766E', alpha=0.92))

        ax2.axvline(ultima_dh_ons, color='#111827', linestyle='-.', linewidth=1.7)
        ax2.set_title(f'2. Auditoria Indicativa de Geração Eólica (ONS Tipo 2) vs. Vento a 100m em Polos ({uf_nome} [{sigla_uf}])',
                      fontsize=11.6, fontweight='bold', pad=10)
        ax2.set_ylabel('Geração Eólica (MW Médio)', color='#0F766E', fontsize=10, fontweight='bold')
        ax2.tick_params(axis='y', labelcolor='#0F766E')

        h2, l2 = ax2.get_legend_handles_labels()
        hv, lv = ax2_v.get_legend_handles_labels()
        ax2.legend(h2 + hv, l2 + lv, loc='upper center', bbox_to_anchor=(0.5, -0.15), ncol=3, fontsize=8.1, frameon=True)

        # SUBGRÁFICO 3: GERAÇÃO FV, IRRADIAÇÃO E NEBULOSIDADE
        ax3_r = ax3.twinx()
        ax3_n = ax3.twinx()
        ax3_n.spines['right'].set_position(('outward', 54))

        ax3_n.fill_between(df_uf.loc[mask_hist, 'DataHora'], 0, df_uf.loc[mask_hist, 'Nuvens_UF'],
                           color='#94A3B8', alpha=0.20, label='Nebulosidade Consolidada [Contínua] (%)')
        ax3_n.plot(df_uf.loc[mask_hist, 'DataHora'], df_uf.loc[mask_hist, 'Nuvens_UF'],
                   color='#64748B', linestyle='-', linewidth=1.0, alpha=0.65)
        ax3_n.fill_between(df_uf.loc[mask_fut, 'DataHora'], 0, df_uf.loc[mask_fut, 'Nuvens_UF'],
                           color='#CBD5E1', alpha=0.18, label='Nebulosidade Projetada [Tracejada] (%)')
        ax3_n.plot(df_uf.loc[mask_fut, 'DataHora'], df_uf.loc[mask_fut, 'Nuvens_UF'],
                   color='#64748B', linestyle='--', linewidth=1.1, alpha=0.75)
        _, nuv_max = limites_seguros_serie(df_uf['Nuvens_UF'], 0.0, 100.0)
        ax3_n.set_ylim(0, min(105.0, nuv_max * 1.12) if nuv_max > 0 else 100.0)
        ax3_n.set_ylabel('Nebulosidade (%)', color='#475569', fontsize=10, fontweight='bold')
        ax3_n.tick_params(axis='y', labelcolor='#475569')

        ax3_r.plot(df_uf.loc[mask_hist, 'DataHora'], df_uf.loc[mask_hist, 'Radiacao_UF'],
                   color='#1D4ED8', linestyle='-', linewidth=1.9, alpha=0.92, label='Irradiação Solar Consolidada [Contínua] (W/m²)')
        ax3_r.plot(df_uf.loc[mask_fut, 'DataHora'], df_uf.loc[mask_fut, 'Radiacao_UF'],
                   color='#2563EB', linestyle='--', linewidth=1.9, alpha=0.92, label='Irradiação Solar Projetada [Tracejada] (W/m²)')
        _, rad_max = limites_seguros_serie(df_uf['Radiacao_UF'], 0.0, 100.0)
        ax3_r.set_ylim(0, rad_max * 1.08 if rad_max > 0 else 100.0)
        ax3_r.set_ylabel('Irradiação Solar (W/m²)', color='#1D4ED8', fontsize=10, fontweight='bold')
        ax3_r.tick_params(axis='y', labelcolor='#1D4ED8')

        if max_sol_hist > 0.5:
            ax3.fill_between(df_uf.loc[mask_hist, 'DataHora'], 0, df_uf.loc[mask_hist, 'Solar_ONS_MW'], color='#FACC15', alpha=0.35)
            ax3.plot(df_uf.loc[mask_hist, 'DataHora'], df_uf.loc[mask_hist, 'Solar_ONS_MW'],
                     color='#D97706', linestyle='-', linewidth=2.3, label='Geração Solar FV Real ONS [Contínua] (MW Médio)')
            ax3.fill_between(df_uf.loc[mask_fut, 'DataHora'], 0, df_uf.loc[mask_fut, 'Solar_Proj_MW'],
                             color='#FDE047', alpha=0.22, hatch='///', edgecolor='#D97706')
            ax3.plot(df_uf.loc[mask_fut, 'DataHora'], df_uf.loc[mask_fut, 'Solar_Proj_MW'],
                     color='#EA580C', linestyle='--', marker='o', markersize=2.5, linewidth=2.1,
                     label=f"Aproximação Indicativa Solar FV [Tracejada] (até {dt_fim_plot.strftime('%d/%m %H:%M')})")
            _, sol_max_obs = limites_seguros_serie(df_uf['Solar_ONS_MW'], 0.0, 0.0)
            _, sol_max_prj = limites_seguros_serie(df_uf['Solar_Proj_MW'], 0.0, 0.0)
            max_sol_uf = max(sol_max_obs, sol_max_prj)
            ax3.set_ylim(0, max_sol_uf * 1.22 if max_sol_uf > 0 else 10.0)
        else:
            ax3.plot(horas_u, np.zeros(len(horas_u)), color='#D97706', linestyle='-', linewidth=1.5, label='Geração Solar FV ONS Tipo 2 (MMGD / Sem despacho)')
            ax3.set_ylim(0, 1.0)
            meio_tempo = dt_ini_plot + (dt_fim_plot - dt_ini_plot) / 2
            ax3.text(meio_tempo, 0.52, 'Geração solar estadual predominantemente distribuída (MMGD - não despachada na base Tipo 2 ONS)',
                     fontsize=10.0, fontweight='bold', color='#B45309', ha='center', va='center',
                     bbox=dict(boxstyle='round,pad=0.4', facecolor='#FFFBEB', edgecolor='#D97706', alpha=0.92))

        ax3.axvline(ultima_dh_ons, color='#111827', linestyle='-.', linewidth=1.7)
        ax3.set_title(f'3. Auditoria Indicativa Fotovoltaica (ONS Tipo 2) vs. Irradiação e Nuvens em Polos ({uf_nome} [{sigla_uf}])',
                      fontsize=11.6, fontweight='bold', pad=10)
        ax3.set_ylabel('Geração Solar FV (MW Médio)', color='#D97706', fontsize=10, fontweight='bold')
        ax3.tick_params(axis='y', labelcolor='#D97706')

        h3, l3 = ax3.get_legend_handles_labels()
        hr, lr = ax3_r.get_legend_handles_labels()
        hn, ln = ax3_n.get_legend_handles_labels()
        ax3.legend(h3 + hr + hn, l3 + lr + ln, loc='upper center', bbox_to_anchor=(0.5, -0.16), ncol=3, fontsize=8.1, frameon=True)

        for ax_i in [ax1, ax2, ax3]:
            ax_i.set_xticks(ticks_dias)
            ax_i.set_xticklabels(labels_dias, fontsize=9.2, fontweight='bold')
            ax_i.set_xticks(ticks_3h, minor=True)
            ax_i.set_xticklabels(labels_6h, minor=True, fontsize=7.3, color='#64748B')
            ax_i.tick_params(axis='x', which='minor', pad=2, length=3, color='#94A3B8')
            ax_i.tick_params(axis='x', which='major', pad=13, length=6)

            ax_i.grid(True, which='major', axis='x', linestyle='--', linewidth=0.9, alpha=0.75, color='#64748B')
            ax_i.grid(True, which='minor', axis='x', linestyle=':', linewidth=0.6, alpha=0.50, color='#94A3B8')
            ax_i.grid(True, which='major', axis='y', linestyle=':', linewidth=0.7, alpha=0.60, color='#94A3B8')
            ax_i.set_xlim(horas_u.min(), horas_u.max())

        fig.suptitle(f'Painel Indicativo Estadual de Clima e Renovável V2.0 (Região {reg_nome} / {qtd_dias_jan} Dias) — {uf_nome} ({sigla_uf})',
                     fontsize=13.5, fontweight='bold', y=0.98, color='#0F172A')

        caminho_png_uf = os.path.join(PASTA_DADOS, f'V2_geracao_{sigla_uf.lower()}.png')
        plt.savefig(caminho_png_uf, dpi=200, bbox_inches='tight')
        plt.close()
        s3_upload_v2(caminho_png_uf, os.path.basename(caminho_png_uf))
        print(f"      -> [OK] Painel {uf_nome} ({sigla_uf}) salvo: {os.path.basename(caminho_png_uf)} ({qtd_dias_jan}d)")

    # ========================================================================
    # 7. ATUALIZAÇÃO DOS MANIFESTOS JSON (POR REGIÃO E NACIONAL) PARA O SCRIPT 3
    # ========================================================================
    for reg in REGIOES_PROCESSAR:
        suf = "" if reg == "SUL" else f"_{reg}"
        arq_met_reg = os.path.join(PASTA_DADOS, f'V2_RESUMO_METRICAS_HO{suf}.json')
        dados_r = {}
        if os.path.exists(arq_met_reg):
            try:
                with open(arq_met_reg, 'r', encoding='utf-8') as f:
                    dados_r = json.load(f)
            except Exception as e:
                print(f"   [AVISO MÉTRICAS] Falha ao ler '{os.path.basename(arq_met_reg)}': {e}")
        dados_r['balanco_renovavel_uf'] = resumo_renovavel_por_regiao.get(reg, {})
        core.salvar_json_atomico(dados_r, arq_met_reg)
        s3_upload_v2(arq_met_reg, os.path.basename(arq_met_reg))

    if os.path.exists(ARQ_METRICAS_NACIONAL):
        try:
            with open(ARQ_METRICAS_NACIONAL, 'r', encoding='utf-8') as f:
                met_nac = json.load(f)
        except Exception as e:
            print(f"   [AVISO MÉTRICAS] Falha ao ler '{os.path.basename(ARQ_METRICAS_NACIONAL)}': {e}")
            met_nac = {'regioes': {}}
    else:
        met_nac = {'regioes': {}}

    if 'regioes' not in met_nac or not isinstance(met_nac['regioes'], dict):
        met_nac['regioes'] = {}

    for reg in REGIOES_PROCESSAR:
        if reg not in met_nac['regioes']:
            met_nac['regioes'][reg] = {}
        met_nac['regioes'][reg]['balanco_renovavel_uf'] = resumo_renovavel_por_regiao.get(reg, {})

    core.salvar_json_atomico(met_nac, ARQ_METRICAS_NACIONAL)
    s3_upload_v2(ARQ_METRICAS_NACIONAL, os.path.basename(ARQ_METRICAS_NACIONAL))

    print("\n" + "=" * 88)
    print(f"[SUCESSO] Script 2/3 Nacional concluído! {len(ufs_unicas)} UFs processadas em {len(REGIOES_PROCESSAR)} regiões.")
    print("=" * 88)


if __name__ == '__main__':
    executar_script_2()
