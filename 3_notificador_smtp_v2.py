"""
=============================================================================
 INSTITUTO FEDERAL DE SANTA CATARINA - IFSC
 PROJETO INTEGRADOR II (Versão 2.0 - Arquitetura Horária MLOps Nacional)
 ALUNO: Anderson Martins Lorenzoni

 Script 3/3: 3_notificador_smtp_v2.py
 Descrição: Compilador Executivo SMTP + Gerador de Portal Web Interativo (SPA)
            para GitHub Pages (index.html com Plotly.js e Navegação por Abas):
            1. Integrado a 'pipeline_core_v2.py' com relógio BRT ('agora_brt'),
               configuração segura (Env Vars > config_local.json) e escrita
               atômica dos arquivos HTML gerados.
            2. Sincroniza o horizonte temporal 1:1 com a Carga de Energia
               Programada oficial do ONS (Opção A, lida do manifesto do Script 1).
            3. Calcula o Baseline Ingênuo Lag-168h sobre a série completa do ONS
               antes do recorte da janela (evitando lacuna nas primeiras 168h) e
               lê 'Patamar_V1_Diario' diretamente da Memória Congelada gravada
               pelo Script 1.
            4. Preserva NaN nas séries estaduais de geração Eólica/Solar Tipo 2
               (em paridade com o Script 2), aplica cores condicionais nos badges
               de desempenho e preenche dinamicamente os parâmetros do README
               (incluindo nota metodológica sobre a transição indicativa da Aba 2).
            5. Dispara o E-mail Executivo via SMTP (com Tabelas + PNGs 200 DPI)
               e compila 'DATA_SET_V2/index.html' para o GitHub Pages.
=============================================================================
"""

import os
import json
import smtplib
import ssl
import warnings
import pandas as pd
import numpy as np
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from email.mime.image import MIMEImage

import pipeline_core_v2 as core

warnings.filterwarnings('ignore', category=FutureWarning)

print("=" * 82)
print("3/3 - NOTIFICADOR SMTP + PORTAL WEB INTERATIVO (PLOTLY.JS / GITHUB PAGES) V2.0")
print("=" * 82)

# ============================================================================
# 1. PARAMETRIZAÇÃO VIA PIPELINE_CORE_V2
# ============================================================================
BASE_DIR = os.path.dirname(os.path.abspath(__file__))
ENV_CTX = core.inicializar_ambiente(BASE_DIR, nome_log_config=True)

PASTA_DADOS = ENV_CTX['pasta_dados']
TODAS_REGIOES_BRASIL = core.TODAS_REGIOES_BRASIL
NOMES_REGIOES_EXIBICAO = core.NOMES_REGIOES_EXIBICAO
MAPA_UFS_POR_REGIAO_PADRAO = core.MAPA_UFS_POR_REGIAO_PADRAO

REGIAO_DEFAULT_PORTAL = 'SUL'
SUBSISTEMA_ENV = ENV_CTX['regiao_env']
REGIAO_EMAIL_PADRAO = SUBSISTEMA_ENV if SUBSISTEMA_ENV in TODAS_REGIOES_BRASIL else 'SUL'

SMTP_SERVER        = ENV_CTX['smtp_server']
SMTP_PORT          = ENV_CTX['smtp_port']
EMAIL_REMETENTE    = ENV_CTX['email_remetente']
EMAIL_SENHA        = ENV_CTX['email_senha']
EMAIL_DESTINATARIO = ENV_CTX['email_destinatario']

ARQ_JSON_POLOS_HTML    = os.path.join(PASTA_DADOS, 'V2_METADADOS_POLOS_HTML.json')
ARQ_METRICAS_NACIONAL  = os.path.join(PASTA_DADOS, 'V2_RESUMO_METRICAS_NACIONAL.json')
ARQ_CACHE_CLIMA_UF     = os.path.join(PASTA_DADOS, 'V2_CLIMA_ESTADUAL_HO_CACHE.csv')
ARQ_CACHE_GERACAO_UF   = os.path.join(PASTA_DADOS, 'V2_GERACAO_ESTADUAL_HO_CACHE.csv')

ARQ_HTML_PREVIEW       = os.path.join(PASTA_DADOS, 'V2_RELATORIO_DIARIO_PREVIEW.html')
ARQ_INDEX_PAGES        = os.path.join(PASTA_DADOS, 'index.html')

MAPA_PNG_LEGADO_SUL = {
    'PR': 'V2_2_geracao_pr.png',
    'SC': 'V2_3_geracao_sc.png',
    'RS': 'V2_4_geracao_rs.png'
}

MESES_PT = [
    'janeiro', 'fevereiro', 'março', 'abril', 'maio', 'junho',
    'julho', 'agosto', 'setembro', 'outubro', 'novembro', 'dezembro'
]


def salvar_texto_atomico(conteudo, caminho_destino):
    pasta = os.path.dirname(os.path.abspath(caminho_destino))
    if pasta:
        os.makedirs(pasta, exist_ok=True)
    tmp_path = f"{caminho_destino}.{os.getpid()}.tmp"
    try:
        with open(tmp_path, 'w', encoding='utf-8') as f:
            f.write(conteudo)
            f.flush()
            os.fsync(f.fileno())
        os.replace(tmp_path, caminho_destino)
    except Exception:
        if os.path.exists(tmp_path):
            try:
                os.remove(tmp_path)
            except OSError:
                pass
        raise


def obter_caminhos_regiao(regiao):
    suf = "" if regiao == "SUL" else f"_{regiao}"
    return {
        'polos_csv':   os.path.join(PASTA_DADOS, f'V2_POLOS_{regiao}.csv'),
        'clima_cache': os.path.join(PASTA_DADOS, f'V2_CLIMA_HORARIO{suf}_CACHE.csv'),
        'carga_cache': os.path.join(PASTA_DADOS, f'V2_CARGA_HORARIA_ONS{suf}_CACHE.csv'),
        'solar_cache': os.path.join(PASTA_DADOS, f'V2_SOLAR_HORARIA_ONS{suf}_CACHE.csv'),
        'memoria_s3':  os.path.join(PASTA_DADOS, f'V2_MEMORIA_CONGELADA_HO{suf}.csv'),
        'metricas':    os.path.join(PASTA_DADOS, f'V2_RESUMO_METRICAS_HO{suf}.json'),
        'painel_png':  f'V2_1_painel_preditivo_{regiao.lower()}.png'
    }


def obter_nome_png_uf(sigla_uf):
    sig = str(sigla_uf).strip().upper()
    nome_padrao = f"V2_geracao_{sig.lower()}.png"
    caminho_padrao = os.path.join(PASTA_DADOS, nome_padrao)
    if os.path.exists(caminho_padrao):
        return nome_padrao
    if sig in MAPA_PNG_LEGADO_SUL:
        nome_leg = MAPA_PNG_LEGADO_SUL[sig]
        if os.path.exists(os.path.join(PASTA_DADOS, nome_leg)):
            return nome_leg
    return nome_padrao


def s3_download_v2(caminho_local, nome_objeto_s3, obrigatorio=False):
    return core.s3_download_v2(ENV_CTX, caminho_local, nome_objeto_s3, obrigatorio=obrigatorio)


def s3_upload_v2(caminho_local, nome_objeto_s3, obrigatorio=False):
    return core.s3_upload_v2(ENV_CTX, caminho_local, nome_objeto_s3, obrigatorio=obrigatorio)


def serie_para_lista(serie, casas=1):
    return [round(float(x), casas) if pd.notna(x) else None for x in serie]


def anexar_naive_168h_sem_recorte(df_janela, df_carga_completa):
    """
    Calcula o Baseline Sazonal Ingênuo (lag-168h = mesma hora da semana anterior)
    a partir da série histórica COMPLETA de carga do ONS antes do recorte da janela,
    evitando lacunas nas primeiras 168 horas do gráfico interativo.
    """
    df_out = df_janela.copy()
    if df_carga_completa is None or df_carga_completa.empty or 'DataHora' not in df_carga_completa.columns:
        df_out['Naive_168h'] = np.nan
        return df_out

    df_naive = df_carga_completa[['DataHora', 'Carga_MW']].dropna().copy()
    df_naive['DataHora'] = pd.to_datetime(df_naive['DataHora']).dt.tz_localize(None).dt.floor('h') + pd.Timedelta(hours=168)
    df_naive = df_naive.drop_duplicates('DataHora', keep='last').rename(columns={'Carga_MW': 'Naive_168h'})
    return pd.merge(df_out, df_naive[['DataHora', 'Naive_168h']], on='DataHora', how='left')


def formatar_mes_ano_br(data_iso_str, fallback='dezembro/2024'):
    dt = pd.to_datetime(data_iso_str, errors='coerce')
    if pd.isna(dt):
        return fallback
    return f"{MESES_PT[dt.month - 1]}/{dt.year}"


# ============================================================================
# 2. GERAÇÃO DO PORTAL WEB INTERATIVO EM 4 ABAS (GITHUB PAGES - index.html)
# ============================================================================
def montar_portal_interativo_4_abas(payload_portal, json_portal_str_safe):
    ultima_dh_str = payload_portal['ultima_atualizacao_ons']
    dt_exec_global = payload_portal['data_execucao']
    total_polos_br = sum(int(v.get('total_polos', 0)) for v in payload_portal['regioes'].values())

    fator_se = float(payload_portal['regioes'].get('SUDESTE', {}).get('fator_participacao_pct', 79.0))
    fator_co = float(payload_portal['regioes'].get('CENTRO_OESTE', {}).get('fator_participacao_pct', 21.0))
    str_part_se_co = f"{fator_se:.1f}% Sudeste / {fator_co:.1f}% Centro-Oeste".replace('.', ',')

    dt_ini_hist = next(
        (v.get('data_inicio_historico') for v in payload_portal['regioes'].values() if v.get('data_inicio_historico')),
        None
    )
    str_inicio_treino = formatar_mes_ano_br(dt_ini_hist, fallback='dezembro/2024')

    return f"""<!DOCTYPE html>
<html lang="pt-BR">
<head>
    <meta charset="UTF-8">
    <meta name="viewport" content="width=device-width, initial-scale=1.0">
    <title>Portal MLOps V2.0 Nacional — Previsão Horária de Carga e Auditoria Renovável</title>
    <script src="https://cdn.plot.ly/plotly-2.32.0.min.js" crossorigin="anonymous"></script>
    <style>
        :root {{
            --bg-body: #F1F5F9;
            --bg-card: #FFFFFF;
            --primary: #0F172A;
            --primary-light: #1E293B;
            --blue-brand: #1E3A8A;
            --blue-ons: #0284C7;
            --accent: #EA580C;
            --accent-hover: #C2410C;
            --green-ok: #15803D;
            --red-crit: #DC2626;
            --border: #E2E8F0;
            --text-main: #0F172A;
            --text-muted: #64748B;
        }}
        * {{ box-sizing: border-box; }}
        body {{
            font-family: 'Segoe UI', system-ui, -apple-system, BlinkMacSystemFont, sans-serif;
            background-color: var(--bg-body);
            color: var(--text-main);
            margin: 0;
            padding: 0;
            line-height: 1.45;
        }}
        .header-bar {{
            background: linear-gradient(135deg, #0F172A 0%, #1E3A8A 100%);
            color: #FFFFFF;
            padding: 20px 28px;
            box-shadow: 0 4px 14px rgba(15, 23, 42, 0.18);
        }}
        .header-container {{
            max-width: 1440px;
            margin: 0 auto;
            display: flex;
            justify-content: space-between;
            align-items: center;
            flex-wrap: wrap;
            gap: 16px;
        }}
        .header-tag {{
            font-size: 11.5px;
            color: #93C5FD;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 0.9px;
        }}
        .header-title {{
            margin: 5px 0 6px 0;
            font-size: 22px;
            font-weight: 800;
            letter-spacing: -0.3px;
        }}
        .header-meta {{
            font-size: 12.5px;
            color: #CBD5E1;
            display: flex;
            flex-wrap: wrap;
            gap: 14px;
        }}
        .badge-live {{
            background: rgba(34, 197, 94, 0.18);
            border: 1px solid #4ADE80;
            color: #86EFAC;
            padding: 6px 14px;
            border-radius: 999px;
            font-size: 12px;
            font-weight: 700;
            white-space: nowrap;
        }}
        .nav-tabs {{
            background: #0F172A;
            padding: 0 28px;
            border-bottom: 1px solid #334155;
            position: sticky;
            top: 0;
            z-index: 100;
            box-shadow: 0 2px 8px rgba(0,0,0,0.12);
        }}
        .nav-container {{
            max-width: 1440px;
            margin: 0 auto;
            display: flex;
            justify-content: space-between;
            align-items: center;
            flex-wrap: wrap;
            gap: 8px;
        }}
        .tab-group {{
            display: flex;
            gap: 6px;
            overflow-x: auto;
        }}
        .tab-btn {{
            background: transparent;
            color: #94A3B8;
            border: none;
            padding: 15px 22px;
            font-size: 14px;
            font-weight: 700;
            cursor: pointer;
            border-bottom: 3px solid transparent;
            transition: all 0.2s ease;
            white-space: nowrap;
        }}
        .tab-btn:hover {{
            color: #FFFFFF;
            background: rgba(255, 255, 255, 0.05);
        }}
        .tab-btn.active {{
            color: #FFFFFF;
            border-bottom-color: var(--accent);
            background: rgba(234, 88, 12, 0.15);
        }}
        .main-container {{
            max-width: 1440px;
            margin: 22px auto;
            padding: 0 24px 48px 24px;
        }}
        .control-bar {{
            background: var(--bg-card);
            border: 1px solid var(--border);
            border-radius: 12px;
            padding: 14px 20px;
            margin-bottom: 18px;
            display: flex;
            justify-content: space-between;
            align-items: center;
            flex-wrap: wrap;
            gap: 14px;
            box-shadow: 0 1px 3px rgba(0,0,0,0.04);
        }}
        .region-pills {{
            display: flex;
            flex-wrap: wrap;
            gap: 8px;
            align-items: center;
        }}
        .pill-label {{
            font-size: 12px;
            font-weight: 800;
            text-transform: uppercase;
            color: var(--text-muted);
            margin-right: 6px;
            letter-spacing: 0.5px;
        }}
        .reg-btn {{
            background: #F8FAFC;
            color: #334155;
            border: 1px solid #CBD5E1;
            padding: 8px 15px;
            border-radius: 8px;
            font-size: 13px;
            font-weight: 700;
            cursor: pointer;
            transition: all 0.18s ease;
        }}
        .reg-btn:hover {{
            border-color: var(--accent);
            color: var(--accent);
            background: #FFF7ED;
        }}
        .reg-btn.active {{
            background: var(--accent);
            color: #FFFFFF;
            border-color: var(--accent);
            box-shadow: 0 2px 6px rgba(234, 88, 12, 0.28);
        }}
        .uf-btn {{
            background: #F8FAFC;
            color: #1E293B;
            border: 1px solid #CBD5E1;
            padding: 7px 14px;
            border-radius: 8px;
            font-size: 12.5px;
            font-weight: 700;
            cursor: pointer;
            transition: all 0.18s ease;
        }}
        .uf-btn:hover {{
            border-color: var(--blue-ons);
            color: var(--blue-ons);
            background: #F0F9FF;
        }}
        .uf-btn.active {{
            background: var(--blue-brand);
            color: #FFFFFF;
            border-color: var(--blue-brand);
            box-shadow: 0 2px 6px rgba(30, 58, 138, 0.25);
        }}
        .view-toggle {{
            display: flex;
            gap: 6px;
            background: #F1F5F9;
            padding: 4px;
            border-radius: 8px;
            border: 1px solid #E2E8F0;
        }}
        .view-btn {{
            background: transparent;
            border: none;
            padding: 6px 12px;
            border-radius: 6px;
            font-size: 12px;
            font-weight: 700;
            color: #475569;
            cursor: pointer;
        }}
        .view-btn.active {{
            background: #FFFFFF;
            color: #0F172A;
            box-shadow: 0 1px 3px rgba(0,0,0,0.1);
        }}
        .kpi-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(230px, 1fr));
            gap: 14px;
            margin-bottom: 20px;
        }}
        .kpi-card {{
            background: var(--bg-card);
            border-radius: 10px;
            padding: 15px 18px;
            border: 1px solid var(--border);
            box-shadow: 0 1px 3px rgba(0,0,0,0.04);
        }}
        .kpi-title {{
            font-size: 11px;
            font-weight: 700;
            text-transform: uppercase;
            letter-spacing: 0.4px;
        }}
        .kpi-val {{
            font-size: 26px;
            font-weight: 800;
            margin: 4px 0;
        }}
        .kpi-sub {{
            font-size: 12px;
            color: var(--text-muted);
        }}
        .card-panel {{
            background: var(--bg-card);
            border-radius: 12px;
            padding: 20px 22px;
            border: 1px solid var(--border);
            box-shadow: 0 1px 4px rgba(0,0,0,0.05);
            margin-bottom: 22px;
        }}
        .panel-header {{
            display: flex;
            justify-content: space-between;
            align-items: center;
            flex-wrap: wrap;
            gap: 12px;
            margin-bottom: 14px;
            padding-bottom: 10px;
            border-bottom: 2px solid #F1F5F9;
        }}
        .panel-title {{
            margin: 0;
            font-size: 16px;
            font-weight: 800;
            color: var(--primary);
            border-left: 4px solid var(--accent);
            padding-left: 10px;
        }}
        .btn-download {{
            background: var(--primary);
            color: #FFFFFF;
            text-decoration: none;
            padding: 8px 14px;
            border-radius: 7px;
            font-size: 12.5px;
            font-weight: 700;
            display: inline-flex;
            align-items: center;
            gap: 6px;
            transition: background 0.2s;
        }}
        .btn-download:hover {{
            background: var(--accent);
        }}
        .img-showcase {{
            width: 100%;
            height: auto;
            border-radius: 8px;
            border: 1px solid #CBD5E1;
            cursor: zoom-in;
            transition: transform 0.15s ease;
            display: block;
        }}
        .bloco-modo-png {{
            display: none;
        }}
        .tip-banner {{
            background: #F8FAFC;
            border-left: 4px solid var(--blue-ons);
            padding: 10px 14px;
            font-size: 12.5px;
            color: #334155;
            margin-bottom: 14px;
            border-radius: 4px;
        }}
        .tab-page {{ display: none; }}
        .tab-page.active {{ display: block; }}
        .chart-box {{ width: 100%; height: 760px; }}
        .chart-box-uf {{ width: 100%; height: 940px; }}

        .help-icon {{
            display: inline-flex;
            align-items: center;
            justify-content: center;
            width: 14px;
            height: 14px;
            border-radius: 50%;
            background: #94A3B8;
            color: white;
            font-size: 10px;
            font-weight: bold;
            margin-left: 4px;
            cursor: help;
            position: relative;
        }}
        .help-icon:hover {{
            background: #475569;
        }}
        .help-icon:hover::after {{
            content: attr(data-tooltip);
            position: absolute;
            bottom: 100%;
            left: 50%;
            transform: translateX(-50%);
            margin-bottom: 5px;
            padding: 6px 10px;
            background-color: #1E293B;
            color: #F8FAFC;
            font-size: 11.5px;
            font-weight: 500;
            white-space: normal;
            width: max-content;
            max-width: 220px;
            border-radius: 4px;
            box-shadow: 0 4px 6px rgba(0,0,0,0.15);
            z-index: 1000;
            text-align: left;
            pointer-events: none;
        }}
        .help-icon:hover::before {{
            content: '';
            position: absolute;
            bottom: 100%;
            left: 50%;
            transform: translateX(-50%);
            border: 5px solid transparent;
            border-top-color: #1E293B;
            margin-bottom: -5px;
            z-index: 1000;
        }}

        .table-wrap {{ overflow-x: visible; }}
        table.exec-table {{
            width: 100%;
            border-collapse: collapse;
            font-size: 13px;
            border: 1px solid #CBD5E1;
        }}
        table.exec-table th {{
            background-color: #0F172A;
            color: #FFFFFF;
            padding: 10px 12px;
            font-weight: 700;
            white-space: nowrap;
        }}
        table.exec-table td {{
            padding: 9px 12px;
            border-bottom: 1px solid #E2E8F0;
        }}
        table.exec-table tr:hover {{
            background-color: #F8FAFC !important;
        }}

        .gallery-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fill, minmax(380px, 1fr));
            gap: 18px;
            margin-top: 14px;
        }}
        .gallery-item {{
            background: #FFFFFF;
            border: 1px solid #CBD5E1;
            border-radius: 10px;
            padding: 14px;
            display: flex;
            flex-direction: column;
            justify-content: space-between;
            box-shadow: 0 1px 3px rgba(0,0,0,0.04);
        }}
        .gallery-item img {{
            width: 100%;
            height: auto;
            border-radius: 6px;
            border: 1px solid #E2E8F0;
            margin: 10px 0;
            cursor: zoom-in;
        }}

        .lightbox-modal {{
            display: none;
            position: fixed;
            z-index: 9999;
            left: 0;
            top: 0;
            width: 100%;
            height: 100%;
            background-color: rgba(15, 23, 42, 0.92);
            align-items: center;
            justify-content: center;
            padding: 24px;
        }}
        .lightbox-modal.open {{ display: flex; }}
        .lightbox-content {{
            max-width: 96%;
            max-height: 92vh;
            border-radius: 8px;
            box-shadow: 0 10px 30px rgba(0,0,0,0.5);
            background: #FFF;
        }}
        .lightbox-close {{
            position: fixed;
            top: 18px;
            right: 28px;
            color: #FFFFFF;
            font-size: 34px;
            font-weight: bold;
            cursor: pointer;
            z-index: 10000;
        }}

        .readme-grid {{
            display: grid;
            grid-template-columns: repeat(auto-fit, minmax(290px, 1fr));
            gap: 16px;
            margin-top: 16px;
        }}
        .readme-box {{
            background: #F8FAFC;
            border: 1px solid #E2E8F0;
            border-radius: 10px;
            padding: 16px 18px;
        }}
        .readme-box h4 {{
            margin: 0 0 8px 0;
            color: #0F172A;
            font-size: 14.5px;
        }}
    </style>
</head>
<body>

    <div class="header-bar">
        <div class="header-container">
            <div>
                <div class="header-tag">
                    IFSC • Tecnologia em Eletrônica Industrial • Projeto Integrador II (Anderson Martins Lorenzoni)
                </div>
                <h1 class="header-title">
                    ⚡ Portal MLOps V2.0 Nacional — Previsão Horária de Carga e Auditoria Renovável
                </h1>
                <div class="header-meta">
                    <span><b>Marco S3 Consolidado:</b> <span id="hdr-corte">{ultima_dh_str}</span></span>
                    <span>|</span>
                    <span><b>Execução Pipeline:</b> {dt_exec_global} (BRT)</span>
                    <span>|</span>
                    <span><b>Cobertura:</b> 5 Regiões • 27 UFs (API SIDRA/IBGE + ONS + Open-Meteo)</span>
                </div>
            </div>
            <div class="badge-live">● PIPELINE MLOps V2 ATIVO</div>
        </div>
    </div>

    <div class="nav-tabs">
        <div class="nav-container">
            <div class="tab-group">
                <button class="tab-btn active" onclick="selecionarAba('aba-1', this)">
                    📊 1. Predição de Carga & Comparativo ONS
                </button>
                <button class="tab-btn" onclick="selecionarAba('aba-2', this)">
                    🌦️ 2. Ocorrências Climáticas & Geração Renovável
                </button>
                <button class="tab-btn" onclick="selecionarAba('aba-3', this)">
                    📋 3. Resumo Executivo & Downloads (200 DPI)
                </button>
                <button class="tab-btn" onclick="selecionarAba('aba-4', this)">
                    📖 4. Conheça o Projeto (README)
                </button>
            </div>
        </div>
    </div>

    <div class="main-container">

        <div class="control-bar" id="barra-controles-globais">
            <div class="region-pills">
                <span class="pill-label">🌎 Região Analisada:</span>
                <button class="reg-btn active" data-reg="SUL" onclick="selecionarRegiao('SUL')">Sul (Default)</button>
                <button class="reg-btn" data-reg="SUDESTE" onclick="selecionarRegiao('SUDESTE')">Sudeste</button>
                <button class="reg-btn" data-reg="CENTRO_OESTE" onclick="selecionarRegiao('CENTRO_OESTE')">Centro-Oeste</button>
                <button class="reg-btn" data-reg="NORDESTE" onclick="selecionarRegiao('NORDESTE')">Nordeste</button>
                <button class="reg-btn" data-reg="NORTE" onclick="selecionarRegiao('NORTE')">Norte</button>
            </div>
            <div class="view-toggle" id="box-modo-exibicao">
                <button class="view-btn active" data-modo="plotly" onclick="alterarModoVisualizacao('plotly', this)">📈 Gráfico Interativo</button>
                <button class="view-btn" data-modo="png" onclick="alterarModoVisualizacao('png', this)">🖼️ Imagem PNG</button>
            </div>
        </div>

        <div class="kpi-grid" id="painel-kpis-topo">
            <div class="kpi-card" style="border-top:4px solid #EA580C;">
                <div class="kpi-title" style="color:#9A3412;">MAPE Global 24h — <span class="lbl-regiao-curto">SUL</span></div>
                <div class="kpi-val" style="color:#EA580C;" id="kpi-mape-v2">--%</div>
                <div class="kpi-sub" id="kpi-mae-v2">MAE: -- MW | RMSE: -- MW</div>
            </div>
            <div class="kpi-card" style="border-top:4px solid #0284C7;">
                <div class="kpi-title" style="color:#075985;">Carga Programada Oficial (ONS)</div>
                <div class="kpi-val" style="color:#0284C7;" id="kpi-mape-ons">--%</div>
                <div class="kpi-sub" id="kpi-mae-ons">MAE Carga Programada ONS: -- MW</div>
            </div>
            <div class="kpi-card" style="border-top:4px solid #16A34A;">
                <div class="kpi-title" style="color:#166534;">Diferença de MAE (V2 vs. ONS)</div>
                <div class="kpi-val" style="color:#15803D;" id="kpi-ganho">--%</div>
                <div class="kpi-sub" id="kpi-economia">Redução média de erro: -- MW/h</div>
            </div>
            <div class="kpi-card" style="border-top:4px solid #DC2626;">
                <div class="kpi-title" style="color:#991B1B;">Ponta Crítica (18h–21h) & Malha IBGE</div>
                <div class="kpi-val" style="color:#DC2626;" id="kpi-mape-ponta">--%</div>
                <div class="kpi-sub" id="kpi-polos-info">MAE Ponta: -- MW | -- Polos IBGE</div>
            </div>
        </div>

        <!-- ABA 1 -->
        <div id="aba-1" class="tab-page active">
            <div class="card-panel bloco-modo-png" style="display:none;">
                <div class="panel-header">
                    <h2 class="panel-title" id="titulo-png-aba1">
                        Painel Preditivo Oficial (200 DPI) — Região Sul: Ensemble Ponderado + Kalman vs. Carga Programada (ONS)
                    </h2>
                    <div style="display:flex;gap:10px;align-items:center;">
                        <a id="link-download-aba1" href="V2_1_painel_preditivo_sul.png" download class="btn-download">
                            ⬇ Baixar PNG Alta Resolução (200 DPI)
                        </a>
                    </div>
                </div>
                <div class="tip-banner">
                    🔍 <b>Inspeção Visual em Alta Definição:</b> Clique sobre a imagem abaixo para ampliar em tela cheia (200 DPI) ou utilize os botões de região no topo para alternar entre <b>Sul, Sudeste, Centro-Oeste, Nordeste e Norte</b>.
                </div>
                <img id="img-predicao-aba1" src="V2_1_painel_preditivo_sul.png" alt="Painel Preditivo Regional" class="img-showcase" onclick="abrirLightbox(this.src)" />
            </div>

            <div class="card-panel bloco-modo-plotly">
                <div class="panel-header">
                    <h2 class="panel-title" id="titulo-plotly-aba1">
                        Explorador Interativo Hora a Hora (Plotly.js) — Comparativo V2 Híbrido vs. Modelo ONS
                    </h2>
                </div>
                <div class="tip-banner">
                    💡 <b>Interatividade Hora a Hora:</b> Passe o mouse sobre as curvas para auditar os valores exatos de Carga Real (ONS), Modelo V2 Híbrido, Carga Programada Oficial (ONS), Baseline Lag-168h e Geração Solar. Arraste horizontalmente para aplicar <b>Zoom sincronizado</b> entre a curva de carga e o gráfico de erro horário.
                </div>
                <div id="plot-regiao-aba1" class="chart-box"></div>
            </div>
        </div>

        <!-- ABA 2 -->
        <div id="aba-2" class="tab-page">
            <div class="control-bar" style="background:#F8FAFC;border-left:4px solid #1E3A8A;">
                <div class="region-pills" id="container-botoes-uf"></div>
                <div id="resumo-rapido-uf" style="font-size:12.5px;color:#334155;font-weight:600;"></div>
            </div>

            <div class="kpi-grid" style="margin-bottom:18px;">
                <div class="kpi-card" style="border-left:4px solid #DC2626;">
                    <div class="kpi-title" style="color:#991B1B;">Temperatura & Chuva Pond. (<span class="lbl-uf-ativa">PR</span>)</div>
                    <div class="kpi-val" style="color:#DC2626;font-size:22px;" id="uf-kpi-clima">-- °C | -- mm</div>
                    <div class="kpi-sub" id="uf-kpi-polos">Ponderado pelos Polos Industriais IBGE</div>
                </div>
                <div class="kpi-card" style="border-left:4px solid #0F766E;">
                    <div class="kpi-title" style="color:#115E59;">Geração Eólica Verificada ONS (<span class="lbl-uf-ativa">PR</span>)</div>
                    <div class="kpi-val" style="color:#0F766E;font-size:22px;" id="uf-kpi-eolica">Média: -- MW</div>
                    <div class="kpi-sub" id="uf-kpi-eolica-pico">Pico horário registrado: -- MW</div>
                </div>
                <div class="kpi-card" style="border-left:4px solid #D97706;">
                    <div class="kpi-title" style="color:#92400E;">Geração Solar FV Verificada ONS (<span class="lbl-uf-ativa">PR</span>)</div>
                    <div class="kpi-val" style="color:#D97706;font-size:22px;" id="uf-kpi-solar">Média: -- MW</div>
                    <div class="kpi-sub" id="uf-kpi-solar-pico">Pico horário registrado: -- MW</div>
                </div>
            </div>

            <div class="card-panel bloco-modo-png" style="display:none;">
                <div class="panel-header">
                    <h2 class="panel-title" id="titulo-png-aba2">
                        Painel Estadual de Auditoria Climática, Eólica (100m) e Fotovoltaica (200 DPI)
                    </h2>
                    <a id="link-download-aba2" href="V2_geracao_pr.png" download class="btn-download">
                        ⬇ Baixar PNG da UF (200 DPI)
                    </a>
                </div>
                <div class="tip-banner" id="banner-cidades-uf">
                    📍 Carregando polos geo-industriais monitorados pelo IBGE neste estado...
                </div>
                <img id="img-geracao-aba2" src="V2_geracao_pr.png" alt="Painel Estadual de Clima e Geração" class="img-showcase" onclick="abrirLightbox(this.src)" />
            </div>

            <div class="card-panel bloco-modo-plotly">
                <div class="panel-header">
                    <h2 class="panel-title" id="titulo-plotly-aba2">
                        Explorador Interativo Estadual (Plotly.js) — Clima, Vento 100m/Eólica e Irradiação/Solar FV
                    </h2>
                </div>
                <div id="plot-uf-aba2" class="chart-box-uf"></div>
            </div>
        </div>

        <!-- ABA 3: RESUMO EXECUTIVO & CENTRAL DE DOWNLOADS -->
        <div id="aba-3" class="tab-page">

            <div class="card-panel">
                <div class="panel-header">
                    <h2 class="panel-title">
                        1. Síntese Executiva Nacional — Avaliação Fora da Amostra (720h / 30d) nas 5 Regiões do Brasil
                    </h2>
                </div>
                <div class="tip-banner">
                    📌 <b>Visão Consolidada Nacional:</b> Comparativo direto contra a <b>Carga de Energia Programada oficial do ONS</b> na janela de 30 dias (720h). Clique em qualquer linha para selecionar a região e atualizar os quadros abaixo.
                </div>
                <div class="table-wrap">
                    <table class="exec-table" id="tabela-resumo-nacional">
                        <thead>
                            <tr>
                                <th style="text-align:left;">Região Geográfica</th>
                                <th style="text-align:center;">Subsistema ONS (Fração)</th>
                                <th style="text-align:center;">Polos IBGE</th>
                                <th style="text-align:center;">Cobertura S3 / ONS<span class="help-icon" data-tooltip="Percentual das 720h avaliadas provenientes de Memória Congelada S3 (produção real) e da API oficial de Carga Programada do ONS.">?</span></th>
                                <th style="text-align:right;">MAPE 24h V2<span class="help-icon" data-tooltip="Erro Percentual Absoluto Médio do modelo V2 Híbrido (Random Forest + XGBoost) na janela avaliada.">?</span></th>
                                <th style="text-align:right;">MAPE 24h ONS<span class="help-icon" data-tooltip="Erro Percentual Absoluto Médio da Carga de Energia Programada oficial do ONS na janela avaliada.">?</span></th>
                                <th style="text-align:right;">MAE V2 vs. ONS<span class="help-icon" data-tooltip="Erro Absoluto Médio (em Megawatts) comparando o modelo V2 contra a Carga Programada oficial do ONS.">?</span></th>
                                <th style="text-align:center;">Diferença V2 vs. ONS<span class="help-icon" data-tooltip="Diferença percentual de MAE do modelo V2 em relação à Carga Programada oficial do ONS.">?</span></th>
                                <th style="text-align:right;background:#7F1D1D;">MAPE Ponta (18-21h)<span class="help-icon" data-tooltip="Erro Percentual Absoluto Médio focado exclusivamente na janela de ponta (18h às 21h).">?</span></th>
                            </tr>
                        </thead>
                        <tbody id="tbody-resumo-nacional"></tbody>
                    </table>
                </div>
            </div>

            <div class="card-panel">
                <div class="panel-header">
                    <h2 class="panel-title" id="titulo-tabela-10d">
                        2. Síntese Tática da Janela Alinhada ao ONS (Média 24h vs. Pico de Ponta 18h–21h) — Região Sul
                    </h2>
                </div>
                <div class="table-wrap">
                    <table class="exec-table">
                        <thead>
                            <tr>
                                <th style="text-align:left;">Data (Dia)</th>
                                <th style="text-align:center;">Estágio S3<span class="help-icon" data-tooltip="Indica se o dia já tem carga real completa (24h) consolidada no S3, apuração parcial ou projeção futura.">?</span></th>
                                <th style="text-align:center;">Temp. Pond.<span class="help-icon" data-tooltip="Temperatura média ponderada pelos polos geo-industriais da região.">?</span></th>
                                <th style="text-align:right;">Real 24h (ONS)<span class="help-icon" data-tooltip="Média horária da carga real verificada pelo ONS nas horas disponíveis do dia.">?</span></th>
                                <th style="text-align:right;">V2 Híbrido (24h)<span class="help-icon" data-tooltip="Média horária consolidada/projetada pelo modelo V2 Híbrido para as 24h do dia.">?</span></th>
                                <th style="text-align:right;">Prog. ONS (24h)<span class="help-icon" data-tooltip="Média horária da Carga de Energia Programada oficial publicada pelo ONS para as 24h do dia.">?</span></th>
                                <th style="text-align:right;background:#7F1D1D;">Pico Real (18-21h)<span class="help-icon" data-tooltip="Maior valor de carga real registrado na janela de ponta (18h às 21h).">?</span></th>
                                <th style="text-align:right;background:#7F1D1D;">Pico V2 (18-21h)<span class="help-icon" data-tooltip="Maior valor de carga do modelo V2 na janela de ponta (18h às 21h).">?</span></th>
                                <th style="text-align:center;">Auditoria / Divergência</th>
                            </tr>
                        </thead>
                        <tbody id="tbody-tabela-10d"></tbody>
                    </table>
                </div>
            </div>

            <div class="card-panel">
                <div class="panel-header">
                    <h2 class="panel-title" id="titulo-tabela-ufs">
                        3. Balanço Termo-Higrométrico, Geração Renovável e Polos Geo-Industriais (IBGE) — Região Sul
                    </h2>
                </div>
                <div class="table-wrap">
                    <table class="exec-table">
                        <thead>
                            <tr style="background-color:#1E293B;">
                                <th style="text-align:left;">Estado (UF)</th>
                                <th style="text-align:center;">Peso na Região</th>
                                <th style="text-align:center;">Temp. Média</th>
                                <th style="text-align:center;">Chuva Acum.</th>
                                <th style="text-align:right;">Eólica ONS (Média / Pico)</th>
                                <th style="text-align:right;">Solar FV ONS (Média / Pico)</th>
                                <th style="text-align:left;">Polos Municipais Selecionados via API SIDRA/IBGE (Peso Estadual)</th>
                            </tr>
                        </thead>
                        <tbody id="tbody-tabela-ufs"></tbody>
                    </table>
                </div>
            </div>

            <div class="card-panel">
                <div class="panel-header">
                    <h2 class="panel-title">
                        4. Central de Downloads em Alta Resolução (PNG 200 DPI para Relatórios e Artigos)
                    </h2>
                    <div style="display:flex;gap:8px;align-items:center;">
                        <button class="reg-btn active" id="btn-gal-regiao" onclick="renderizarGaleriaDownloads('REGIAO')">
                            📂 Exibir Região Selecionada
                        </button>
                        <button class="reg-btn" id="btn-gal-todas" onclick="renderizarGaleriaDownloads('TODAS')">
                            🇧🇷 Exibir Todas as Regiões e 27 UFs
                        </button>
                    </div>
                </div>
                <div class="tip-banner">
                    📥 <b>Exportação Direta (200 DPI):</b> Todos os painéis gráficos abaixo são renderizados nativamente em 200 DPI. Clique em <b>"⬇ Baixar PNG (200 DPI)"</b> para salvar o arquivo original ou clique na miniatura para ampliar.
                </div>
                <div class="gallery-grid" id="galeria-downloads-grid"></div>
            </div>
        </div>

        <!-- ABA 4: README REVISADO -->
        <div id="aba-4" class="tab-page">
            <div class="card-panel">
                <div class="panel-header">
                    <h2 class="panel-title">
                        📖 4. Conheça o Projeto: Arquitetura, Ferramentas e Protocolo de Auditoria Técnica
                    </h2>
                </div>
                <div class="tip-banner">
                    🚀 <b>Visão Técnica e Operacional:</b> Documentação completa para auditoria científica e operacional, detalhando as fontes oficiais do ONS, variáveis de entrada, Filtro de Kalman 1D fora da amostra, protocolo de congelamento duplo no S3 e formulação matemática das métricas.
                </div>

                <div style="padding: 8px 12px; font-size: 14px; color: #334155; line-height: 1.65;">
                    <h3 style="color:#0F172A; border-bottom: 2px solid #E2E8F0; padding-bottom: 6px;">🎯 Objetivo e Funcionamento Geral do Modelo</h3>
                    <p>Este projeto implementa um pipeline autônomo de previsão horária de carga elétrica e auditoria de geração renovável (Eólica e Fotovoltaica) para as <b>5 regiões geográficas do Brasil</b> (Sul, Sudeste, Centro-Oeste, Nordeste e Norte) e <b>27 Unidades da Federação</b>, desenvolvido por <b>Anderson Martins Lorenzoni</b> no âmbito do Projeto Integrador II (IFSC). O sistema integra dados socioeconômicos e geográficos do IBGE, séries oficiais do ONS (Carga Verificada, Carga de Energia Programada e Geração por Usina) e meteorologia horária ponderada, combinando um ensemble supervisionado ponderado no tempo com filtragem adaptativa de viés em espaço de estados (Filtro de Kalman 1D causal).</p>

                    <div class="readme-grid">
                        <div class="readme-box">
                            <h4>0️⃣ Etapa 0 — Malha Geo-Industrial (<code>0_config_polos_ibge_v2.py</code>)</h4>
                            <p style="margin:0;font-size:13px;">Consulta a <b>API SIDRA/IBGE</b> para obter indicadores populacionais e de participação industrial (VAB) dos municípios de cada UF, seleciona até 8 polos por estado e busca coordenadas na <b>API de Malhas do IBGE</b> (com fallback em <b>Open-Meteo Geocoding</b>). Calcula os pesos estaduais/regionais com fórmula unificada ({total_polos_br} polos ativos no país) e particiona em lotes de até 12 cidades para respeitar limites de requisição (<i>rate-limit</i>).</p>
                        </div>
                        <div class="readme-box">
                            <h4>1️⃣ Etapa 1 — Motor Preditivo Horário (<code>1_auto_cross_data_v2.py</code>)</h4>
                            <p style="margin:0;font-size:13px;">Cruza a carga horária verificada do <b>ONS</b> com a meteorologia ponderada pelos polos (<b>Open-Meteo Archive e Forecast</b>, com prioridade estrita Archive &gt; Forecast e fallback automático para cache S3) e confronta os resultados diretamente contra a <b>Carga de Energia Programada oficial do ONS</b>. Treina um ensemble <b>Random Forest + XGBoost</b> com <b>ponderação temporal exponencial (<code>sample_weight</code>, meia-vida de 180 dias)</b> e aplica correção causal de patamar via <b>Filtro de Kalman 1D</b> calibrado fora da amostra.</p>
                        </div>
                        <div class="readme-box">
                            <h4>2️⃣ Etapa 2 — Auditoria Estadual (<code>2_analise_geracao_v2.py</code>)</h4>
                            <p style="margin:0;font-size:13px;">Processa os registros horários de geração por usina/UF do <b>ONS Tipo 2</b> (Eólica e Solar FV) e os integra às séries meteorológicas estaduais (temperatura, umidade, precipitação, vento a 100m, irradiação solar e nebulosidade) coletadas em lotes via <b>Open-Meteo</b> com validação de cobertura horária (&ge; 99%). Sincroniza a janela de exibição 1:1 com o horizonte da Carga Programada do ONS e gera painéis diagnósticos em 200 DPI com <b>Matplotlib</b>.</p>
                        </div>
                        <div class="readme-box">
                            <h4>3️⃣ Etapa 3 — Notificador e Portal SPA (<code>3_notificador_smtp_v2.py</code>)</h4>
                            <p style="margin:0;font-size:13px;">Consolida as métricas e séries geradas pelas etapas anteriores, dispara boletins executivos via <b>SMTP</b> (quando credenciais estão configuradas) e compila este portal estático interativo (<code>index.html</code>) com <b>Plotly.js</b> para publicação via <b>GitHub Pages</b>, sem necessidade de servidor back-end contínuo.</p>
                        </div>
                    </div>

                    <h3 style="color:#0F172A; border-bottom: 2px solid #E2E8F0; padding-bottom: 6px; margin-top:26px;">📥 1. Fontes de Ingestão de Dados (Data Lake)</h3>
                    <ul style="list-style-type: square; padding-left: 20px; margin-bottom: 16px;">
                        <li style="margin-bottom: 6px;"><b>ONS — Carga Horária Verificada e Geração por Usina:</b> Fornece as séries históricas e recentes de carga horária verificada (<code>CURVA_CARGA</code>) e geração eólica/solar fotovoltaica (<code>GERACAO_USINA-2</code>). Como o submercado <b>Sudeste/Centro-Oeste (SE/CO)</b> é divulgado de forma agregada pelo ONS, o pipeline reparte a série proporcionalmente aos scores demográfico-industriais dos polos mapeados (<b>{str_part_se_co}</b>). Como numerador e denominador compartilham esse fator de escala, as métricas percentuais (MAPE) de Sudeste e Centro-Oeste refletem o comportamento do submercado SE/CO como um todo, devendo ser interpretadas como estimativas repartidas e não como medições isoladas por estado/região.</li>
                        <li style="margin-bottom: 6px;"><b>ONS — Carga de Energia Programada Oficial (Benchmark):</b> Consumida diretamente da API pública oficial (<code>apicarga.ons.org.br/prd/cargaprogramada</code>) por submercado (<code>S</code>, <code>SECO</code>, <code>NE</code>, <code>N</code>). Os registros semi-horários (com <code>din_referenciautc</code> marcando o fim do intervalo de 30 minutos em UTC+0) são convertidos para início da hora em <code>America/Sao_Paulo</code> (<code>&minus;30 min</code>) e agregados por média horária (<code>MWmed</code>). O horizonte futuro do portal encerra exatamente na última hora publicada pela Carga Programada do ONS.</li>
                        <li style="margin-bottom: 6px;"><b>IBGE (APIs SIDRA e Malhas Geográficas):</b> Alimenta a seleção de polos municipais e o cálculo de pesos estaduais e regionais a partir da população residente e da participação industrial no Valor Adicionado Bruto (VAB).</li>
                        <li><b>Open-Meteo (APIs Archive e Forecast):</b> Fornece variáveis horárias históricas e futuras (temperatura, umidade relativa, precipitação, vento a 10m/100m, radiação solar de onda curta e nebulosidade) ponderadas pelos pesos dos polos municipais. <i>Nota metodológica:</i> no treinamento e na porção de <i>holdout</i> (quando ainda não há previsão congelada anterior ao evento), o modelo utiliza séries históricas/reanálise do Open-Meteo, enquanto a Carga Programada do ONS opera com previsão meteorológica da época; à medida que novas rodadas são congeladas no S3, o histórico passa a incorporar previsões emitidas previamente.</li>
                    </ul>

                    <h3 style="color:#0F172A; border-bottom: 2px solid #E2E8F0; padding-bottom: 6px; margin-top:26px;">🧠 2. Processamento, Modelagem Híbrida e Rigor Científico</h3>
                    <ul style="list-style-type: square; padding-left: 20px; margin-bottom: 16px;">
                        <li style="margin-bottom: 6px;"><b>Calendário Ponderado por UF e Ensemble Tabular (Random Forest + XGBoost):</b> Os feriados nacionais e estaduais das 27 UFs são ponderados pela participação geo-industrial (<code>peso_geo</code>) de cada estado na região — evitando que feriados locais parem 100% da carga regional e restringindo o congelamento de atípicos no Kalman a eventos nacionais ou de peso regional relevante (&ge; 35%). As 27 features de calendário operativo e termo-higrometria ponderada alimentam em paralelo o <b>Random Forest</b> (40%, 300 árvores) e o <b>XGBoost</b> (60%, 450 estimadores, com fallback em <code>HistGradientBoostingRegressor</code>), treinados com <b>ponderação temporal exponencial (<code>sample_weight</code>, meia-vida de 180 dias)</b> calculada de forma estritamente causal até o corte de referência.</li>
                        <li style="margin-bottom: 6px;"><b>Filtro de Kalman 1D Causal de Nível Local (Calibrado Fora da Amostra):</b> Após a previsão base do ensemble, um <b>Filtro de Kalman 1D</b> acompanha de forma estritamente causal o erro médio diário fora da amostra (<code>Carga_MW &minus; Pred_Base_OOS</code>), ignorando dias atípicos (feriados, pontes e carnaval). A variância do ruído de medição (<i>R</i> = &sigma;<sub>R</sub><sup>2</sup>) é estimada via MAD robusto exclusivamente sobre resíduos <b>fora da amostra</b> anteriores ao corte de avaliação, com razão fixa <i>Q/R</i> = 0,25<sup>2</sup> = 0,0625 (ganho estacionário <i>K</i> &approx; 0,22) e rejeição de outliers em &plusmn;2,5&sigma;<sub>R</sub>. Para o horizonte futuro, o estado inicial do Kalman é calibrado sobre uma janela OOS recente de 7 dias para evitar dupla correção sobre o modelo de produção, decaindo exponencialmente conforme a autocorrelação empírica de 24h da região.</li>
                        <li style="margin-bottom: 6px;"><b>Avaliação Fora da Amostra (Memória Congelada S3 + Holdout Temporal 30d):</b> A auditoria de 720 horas (30 dias) confronta as previsões gravadas previamente no S3 antes da consolidação do ONS (complementadas por holdout temporal estritamente causal quando necessário, sem vazamento de parâmetros P65/P25 ou &sigma;<sub>R</sub>) contra a carga verificada e contra a <b>Carga Programada oficial do ONS</b>.</li>
                        <li><b>Projeção Indicativa de Geração Renovável (Aba 2) e Transição no Marco de Corte:</b> Diferentemente do motor preditivo de carga da Aba 1, as projeções estaduais de geração Eólica e Solar FV na Aba 2 têm caráter <b>indicativo</b>, estimadas por proporcionalidade física a partir da irradiação solar e da lei de potência do vento a 100 m (<i>v</i><sup>2,5</sup>) nos polos geo-industriais da UF, com teto eólico limitado a <b>115% do pico histórico recente</b>. Por isso, podem ocorrer <b>descontinuidades visuais</b> (degraus ou platôs) na transição do marco de corte entre a geração real verificada pelo ONS e a projeção futura — reflexo da mudança de natureza da série (geração despachada sujeita a <i>curtailment</i>/restrições de transmissão e manutenção vs. potencial meteorológico puro) e do deslocamento geográfico entre os polos urbanos/industriais e os parques geradores. Opta-se por preservar essa transição sem suavização artificial para manter transparência metodológica.</li>
                    </ul>

                    <h3 style="color:#0F172A; border-bottom: 2px solid #E2E8F0; padding-bottom: 6px; margin-top:26px;">☁️ 3. Armazenamento, Governança e Automação</h3>
                    <ul style="list-style-type: square; padding-left: 20px; margin-bottom: 16px;">
                        <li style="margin-bottom: 6px;"><b>AWS S3 (boto3) — Congelamento Duplo e Proteção contra Sobrescrita:</b> Armazena caches e trava tanto as previsões do modelo (<code>Pred_Congelada_S3</code>) quanto os valores coletados da <code>Carga_Programada_ONS</code> em <code>V2_MEMORIA_CONGELADA_HO*.csv</code>, com trava explícita <code>ALLOW_BOOTSTRAP_MEMORIA=false</code> que impede a recriação silenciosa da memória em caso de ausência inesperada no S3.</li>
                        <li style="margin-bottom: 6px;"><b>Resiliência HTTP e Configuração Segura:</b> Aplica pausas e retentativas em lotes contra <code>HTTP 429</code>, aciona <b>fallback automático para o cache do AWS S3</b> em indisponibilidades temporárias da Open-Meteo (<code>HTTP 503</code>), opera com escrita atômica em disco e isola caminhos locais e credenciais em <code>config_local.json</code> (ignorado pelo <code>.gitignore</code>) ou <i>Secrets</i> do GitHub.</li>
                        <li><b>GitHub Actions, GitHub Pages, Plotly.js, Matplotlib & SMTP:</b> Orquestra a execução diária automatizada (agendada às <code>15:00 UTC / 12:00 BRT</code> na fila do Actions), gera painéis em 200 DPI, atualiza este portal SPA estático e envia boletim executivo por e-mail.</li>
                    </ul>

                    <h3 style="color:#0F172A; border-bottom: 2px solid #E2E8F0; padding-bottom: 6px; margin-top:28px;">🔬 5. Protocolo de Auditoria Técnica, Treinamento e Formulação das Métricas</h3>
                    <p style="margin-bottom:14px;">Para fins de reprodutibilidade científica e avaliação operacional, detalha-se abaixo a arquitetura matemática e temporal do motor preditivo:</p>

                    <div class="readme-grid" style="margin-bottom:18px;">
                        <div class="readme-box" style="border-left:4px solid #1E3A8A;">
                            <h4>📅 Janela de Treinamento Inicial (In-Sample)</h4>
                            <p style="margin:0;font-size:13px;">O treinamento utiliza uma série histórica contínua de mais de <b>2 anos</b> (iniciando em <b>{str_inicio_treino}</b> até a última hora consolidada pelo ONS). Apenas registros com carga verificada (<code>Carga_MW.notna()</code>) entram no ajuste dos modelos (<b>40% Random Forest</b> com 300 árvores + <b>60% XGBoost</b> com 450 estimadores), com <b>ponderação temporal exponencial</b> (<code>sample_weight</code>, meia-vida de 180 dias) calculada de forma estritamente causal até o corte de referência, mantendo o horizonte futuro totalmente isolado.</p>
                        </div>
                        <div class="readme-box" style="border-left:4px solid #EA580C;">
                            <h4>🔒 Regra de Congelamento Duplo no AWS S3</h4>
                            <p style="margin:0;font-size:13px;">O marco de corte (<code>ultima_dh_r</code>) acompanha a última hora consolidada pelo ONS. Quando uma data passa a integrar o histórico consolidado (etiqueta <code>CONSOLIDADO S3</code> no Quadro 2 da Aba 3), tanto a previsão do V2 quanto a <b>Carga Programada do ONS</b> coletada anteriormente permanecem travadas em <code>V2_MEMORIA_CONGELADA_HO*.csv</code> no <b>AWS S3</b>, garantindo rastreabilidade e cobertura auditável (reportada na Tabela 1 da Aba 3).</p>
                        </div>
                    </div>

                    <div class="readme-box" style="margin-bottom:18px; background:#FFFFFF;">
                        <h4>🧬 Matriz de Entrada — As 27 Variáveis Explicativas (Features) do Modelo</h4>
                        <div style="display:grid; grid-template-columns: repeat(auto-fit, minmax(260px, 1fr)); gap:12px; font-size:12.8px; margin-top:8px;">
                            <div>
                                <b>1. Ciclos Temporais e Sazonalidade (7):</b>
                                <ul style="margin:4px 0 0 0; padding-left:18px;">
                                    <li><code>Hora</code>, <code>Hora_Sin</code>, <code>Hora_Cos</code> (ciclo diário contínuo)</li>
                                    <li><code>Dia_Semana</code>, <code>Mes</code></li>
                                    <li><code>Ano_Sin</code>, <code>Ano_Cos</code> (sazonalidade anual contínua)</li>
                                </ul>
                            </div>
                            <div>
                                <b>2. Calendário Operativo e Regime de Carga (10):</b>
                                <ul style="margin:4px 0 0 0; padding-left:18px;">
                                    <li><code>Dia_Util_Industrial</code> (filtro de carga fabril)</li>
                                    <li><code>Flag_Feriado</code> (nacionais + estaduais)</li>
                                    <li><code>Flag_Ponte</code>, <code>Flag_Vespera</code>, <code>Flag_Pre_Vespera</code></li>
                                    <li><code>Flag_Semana_Carnaval</code>, <code>Flag_Recesso_Fim_Ano</code>, <code>Flag_Retomada</code></li>
                                    <li><code>Flag_Ponta</code> (18h–21h) e <code>Flag_Cava_Solar</code> (11h–15h)</li>
                                </ul>
                            </div>
                            <div>
                                <b>3. Termo-Higrometria Ponderada IBGE (10):</b>
                                <ul style="margin:4px 0 0 0; padding-left:18px;">
                                    <li><code>Temp_Pond</code> (temperatura ponderada pelos polos)</li>
                                    <li><code>Temp_Lag_3h</code>, <code>Temp_Lag_24h</code>, <code>Temp_Media_Movel_72h</code> (inércia térmica das edificações)</li>
                                    <li><code>CDH_Calor</code> e <code>HDH_Frio</code> (graus-hora adaptativos calibrados pelos percentis empíricos <b>P65</b> e <b>P25</b> da temperatura de cada região)</li>
                                    <li><code>Radiacao_Pond</code>, <code>Umidade_Pond</code>, <code>Chuva_Pond</code>, <code>Vento_Pond</code></li>
                                </ul>
                            </div>
                        </div>
                    </div>

                    <div class="readme-box" style="background:#F8FAFC; border-left:4px solid #15803D;">
                        <h4>📐 Formulação Matemática e Janela de Avaliação (720h / 30 Dias)</h4>
                        <p style="margin:0 0 10px 0;font-size:13px;">As métricas exibidas no painel <b>não</b> são calculadas sobre os dados de treino (<i>in-sample</i>), mas sim <b>fora da amostra (Out-of-Sample)</b> sobre uma janela deslizante das últimas <b>720 horas (30 dias)</b>, confrontando a <b>previsão congelada antes do evento</b> (<i>F<sub>t</sub></i>) contra a <b>carga real verificada posteriormente pelo ONS</b> (<i>A<sub>t</sub></i>), em paralelo com o mesmo cálculo aplicado à <b>Carga Programada oficial do ONS</b>:</p>

                        <div style="background:#FFFFFF; border:1px solid #CBD5E1; border-radius:8px; padding:14px 18px; margin-bottom:10px; color:#0F172A;">
                            <div style="display:flex; align-items:center; flex-wrap:wrap; gap:10px; padding:8px 0; border-bottom:1px dashed #E2E8F0; font-size:14px;">
                                <span style="font-weight:700; min-width:115px;">MAPE (%) =</span>
                                <span style="display:inline-flex; flex-direction:column; align-items:center; line-height:1.15; font-size:12.5px; padding:0 4px;">
                                    <span style="border-bottom:1px solid #0F172A; padding:0 4px 2px 4px;">100</span>
                                    <span style="padding-top:2px;">n</span>
                                </span>
                                <span style="font-size:15px;">&times;</span>
                                <span style="display:inline-flex; flex-direction:column; align-items:center; line-height:1.05; padding:0 4px;">
                                    <span style="font-size:10.5px;">n</span>
                                    <span style="font-size:20px;">&sum;</span>
                                    <span style="font-size:10.5px;">t=1</span>
                                </span>
                                <span style="font-size:15px; font-family:'Cambria Math', Georgia, serif;">
                                    | (A<sub>t</sub> &minus; F<sub>t</sub>) / A<sub>t</sub> |
                                </span>
                            </div>

                            <div style="display:flex; align-items:center; flex-wrap:wrap; gap:10px; padding:10px 0 4px 0; font-size:14px;">
                                <span style="font-weight:700; min-width:115px;">MAE (MW) =</span>
                                <span style="display:inline-flex; flex-direction:column; align-items:center; line-height:1.15; font-size:12.5px; padding:0 4px;">
                                    <span style="border-bottom:1px solid #0F172A; padding:0 6px 2px 6px;">1</span>
                                    <span style="padding-top:2px;">n</span>
                                </span>
                                <span style="display:inline-flex; flex-direction:column; align-items:center; line-height:1.05; padding:0 4px;">
                                    <span style="font-size:10.5px;">n</span>
                                    <span style="font-size:20px;">&sum;</span>
                                    <span style="font-size:10.5px;">t=1</span>
                                </span>
                                <span style="font-size:15px; font-family:'Cambria Math', Georgia, serif;">
                                    | A<sub>t</sub> &minus; F<sub>t</sub> |
                                </span>
                            </div>
                        </div>

                        <p style="margin:0 0 6px 0;font-size:12px;color:#475569;">
                            <b>Onde:</b> <i>n</i> = quantidade de horas avaliadas (720h na janela de 30 dias); <i>A<sub>t</sub></i> = carga real consolidada do ONS no instante <i>t</i>; <i>F<sub>t</sub></i> = previsão congelada no S3 para o instante <i>t</i>.
                        </p>
                        <p style="margin:0;font-size:12.5px;color:#475569;">Além do erro global nas 720 horas (<b>MAPE 24h</b>), o sistema audita isoladamente as horas críticas de demanda máxima (<b>MAPE Ponta 18h–21h</b>) e o erro fechado de cada ciclo diário de 24 horas na tabela tática da Aba 3.</p>
                    </div>

                    <div class="readme-box" style="margin-top:18px; background:#FFFFFF;">
                        <h4>📜 Créditos das Fontes de Dados e Antecedência Operacional</h4>
                        <p style="margin:0 0 8px 0;font-size:12.8px;">
                            • <b>ONS (Dados Abertos):</b> Curva de Carga Horária, Carga de Energia Programada e Geração por Usina. A Carga Programada do ONS possui horizonte e antecedência operativos próprios, enquanto as projeções da Etapa 1 utilizam o clima disponível na rodada; portanto, a comparação de MAE/MAPE deve ser lida como referência operacional e não como benchmark de mesma antecedência exata.<br>
                            • <b>IBGE:</b> API SIDRA (população e participação industrial/VAB) e API de Malhas Geográficas.<br>
                            • <b>Open-Meteo:</b> Historical Weather API e Weather Forecast API (licença <b>CC BY 4.0</b> para uso não comercial). Os painéis estaduais da Aba 2 são <b>indicativos</b>, pois a meteorologia é ponderada nos polos municipais e a carga/geração do ONS reflete o sistema despachado e a dinâmica da MMGD.
                        </p>
                    </div>
                </div>
            </div>
        </div>

    </div>

    <div id="lightbox-modal" class="lightbox-modal" onclick="fecharLightbox()">
        <span class="lightbox-close">&times;</span>
        <img id="lightbox-img" class="lightbox-content" src="" alt="Visualização Ampliada 200 DPI" />
    </div>

    <script>
        const PORTAL = {json_portal_str_safe};
        let regiaoAtiva = PORTAL.regiao_default || 'SUL';
        let ufAtivaPorRegiao = {{
            'SUL': 'PR',
            'SUDESTE': 'SP',
            'CENTRO_OESTE': 'GO',
            'NORDESTE': 'BA',
            'NORTE': 'PA'
        }};
        let modoVisualizacao = 'plotly';
        let escopoGaleria = 'REGIAO';

        function fmtNum(val, casas = 0) {{
            if (val === null || val === undefined || isNaN(val)) return '--';
            return Number(val).toLocaleString('pt-BR', {{
                minimumFractionDigits: casas,
                maximumFractionDigits: casas
            }});
        }}

        function abrirLightbox(srcImg) {{
            const modal = document.getElementById('lightbox-modal');
            const img = document.getElementById('lightbox-img');
            img.src = srcImg;
            modal.classList.add('open');
        }}

        function fecharLightbox() {{
            document.getElementById('lightbox-modal').classList.remove('open');
        }}

        function selecionarAba(idAba, btnEl) {{
            document.querySelectorAll('.tab-page').forEach(p => p.classList.remove('active'));
            document.querySelectorAll('.tab-btn').forEach(b => b.classList.remove('active'));
            document.getElementById(idAba).classList.add('active');
            if (btnEl) btnEl.classList.add('active');

            const boxModo = document.getElementById('box-modo-exibicao');
            const boxFiltroGlobal = document.getElementById('barra-controles-globais');
            const boxKPIsTopo = document.getElementById('painel-kpis-topo');

            if (boxModo) {{
                boxModo.style.display = (idAba === 'aba-3' || idAba === 'aba-4') ? 'none' : 'flex';
            }}

            if (idAba === 'aba-4') {{
                if (boxFiltroGlobal) boxFiltroGlobal.style.display = 'none';
                if (boxKPIsTopo) boxKPIsTopo.style.display = 'none';
            }} else {{
                if (boxFiltroGlobal) boxFiltroGlobal.style.display = 'flex';
                if (boxKPIsTopo) boxKPIsTopo.style.display = 'grid';
                atualizarInterfaceCompleta();
            }}

            setTimeout(() => window.dispatchEvent(new Event('resize')), 60);
        }}

        function alterarModoVisualizacao(modo, btnEl) {{
            modoVisualizacao = modo;
            document.querySelectorAll('.view-btn').forEach(b => b.classList.remove('active'));
            if (btnEl) btnEl.classList.add('active');

            document.querySelectorAll('.bloco-modo-png').forEach(el => {{
                el.style.display = (modo === 'png') ? 'block' : 'none';
            }});
            document.querySelectorAll('.bloco-modo-plotly').forEach(el => {{
                el.style.display = (modo === 'plotly') ? 'block' : 'none';
            }});
            setTimeout(() => window.dispatchEvent(new Event('resize')), 60);
        }}

        function selecionarRegiao(novaRegiao) {{
            if (!PORTAL.regioes[novaRegiao]) return;
            regiaoAtiva = novaRegiao;

            document.querySelectorAll('.reg-btn[data-reg]').forEach(btn => {{
                btn.classList.toggle('active', btn.getAttribute('data-reg') === novaRegiao);
            }});

            atualizarInterfaceCompleta();
        }}

        function selecionarUF(siglaUF) {{
            ufAtivaPorRegiao[regiaoAtiva] = siglaUF;
            document.querySelectorAll('.uf-btn[data-uf]').forEach(btn => {{
                btn.classList.toggle('active', btn.getAttribute('data-uf') === siglaUF);
            }});
            atualizarAba2UF();
        }}

        function atualizarKPIsTopo(r) {{
            document.querySelectorAll('.lbl-regiao-curto').forEach(el => el.textContent = r.codigo);
            document.getElementById('hdr-corte').textContent = r.ultima_atualizacao_ons || PORTAL.ultima_atualizacao_ons;

            document.getElementById('kpi-mape-v2').textContent = fmtNum(r.mape_v2_global, 2) + '%';
            document.getElementById('kpi-mae-v2').innerHTML = `MAE: <b>${{fmtNum(r.mae_v2_global, 0)}} MW</b> | RMSE: <b>${{fmtNum(r.rmse_v2_global, 0)}} MW</b>`;

            document.getElementById('kpi-mape-ons').textContent = fmtNum(r.mape_ons_global, 2) + '%';
            document.getElementById('kpi-mae-ons').innerHTML = `MAE Carga Programada ONS: <b>${{fmtNum(r.mae_ons_global, 0)}} MW</b> (${{r.cobertura_ons_oficial_pct !== null && r.cobertura_ons_oficial_pct !== undefined ? fmtNum(r.cobertura_ons_oficial_pct, 0) + '% ONS' : '— ONS'}})`;

            const sinal = r.ganho_mae_vs_ons_pct >= 0 ? '+' : '';
            const elGanho = document.getElementById('kpi-ganho');
            elGanho.textContent = sinal + fmtNum(r.ganho_mae_vs_ons_pct, 1) + '%';
            elGanho.style.color = (r.ganho_mae_vs_ons_pct >= 0) ? '#15803D' : '#B45309';
            const diffMae = (r.mae_ons_global || 0) - (r.mae_v2_global || 0);
            const lblDiff = diffMae >= 0 ? `Redução média de erro: <b>${{fmtNum(diffMae, 0)}} MW/h</b>` : `Diferença média de erro: <b>+${{fmtNum(Math.abs(diffMae), 0)}} MW/h</b>`;
            document.getElementById('kpi-economia').innerHTML = lblDiff;

            document.getElementById('kpi-mape-ponta').textContent = fmtNum(r.mape_v2_ponta_18_21h, 2) + '%';
            document.getElementById('kpi-polos-info').innerHTML = `MAE Ponta: <b>${{fmtNum(r.mae_v2_ponta_18_21h, 0)}} MW</b> | <b>${{r.total_polos}} Polos IBGE</b>`;
        }}

        function atualizarAba1Regiao() {{
            const r = PORTAL.regioes[regiaoAtiva];
            if (!r) return;

            document.getElementById('titulo-png-aba1').textContent =
                `Painel Preditivo Oficial (200 DPI) — ${{r.nome_exibicao}} (${{r.total_polos}} Polos IBGE / ${{r.janela_exibicao_dias}} Dias): Ensemble Ponderado + Kalman vs. ${{r.fonte_benchmark_ons}}`;
            document.getElementById('img-predicao-aba1').src = r.painel_png;
            document.getElementById('link-download-aba1').href = r.painel_png;

            document.getElementById('titulo-plotly-aba1').textContent =
                `Explorador Interativo Hora a Hora (Plotly.js) — ${{r.nome_exibicao}} (Subsistema ONS: ${{r.subsistema_ons}})`;

            const s = r.series;
            const divPlot = document.getElementById('plot-regiao-aba1');
            if (!s || !s.tempo || s.tempo.length === 0) {{
                divPlot.innerHTML = `<div style="padding:40px;text-align:center;color:#64748B;">Séries horárias interativas ainda não disponíveis no cache local para ${{r.nome_exibicao}}.</div>`;
                return;
            }}
            divPlot.innerHTML = '';

            const nomePatamarV1 = s.patamar_v1_oficial
                ? `Referência V1 (${{r.fonte_referencia_v1}})`
                : 'Média Diária V2 (Patamar 24h)';

            const traces = [
                {{
                    x: s.tempo, y: s.solar_hist, name: 'Solar Real ONS (MW)',
                    type: 'scatter', mode: 'lines', fill: 'tozeroy',
                    fillcolor: 'rgba(250, 204, 21, 0.28)', line: {{color: '#EAB308', width: 1}},
                    yaxis: 'y2', xaxis: 'x'
                }},
                {{
                    x: s.tempo, y: s.solar_fut, name: 'Solar Projetada Open-Meteo (MW)',
                    type: 'scatter', mode: 'lines', fill: 'tozeroy',
                    fillcolor: 'rgba(253, 224, 71, 0.16)', line: {{color: '#CA8A04', width: 1.5, dash: 'dot'}},
                    yaxis: 'y2', xaxis: 'x'
                }},
                {{
                    x: s.tempo, y: s.patamar_v1, name: nomePatamarV1,
                    type: 'scatter', mode: 'lines',
                    line: {{color: '#64748B', width: 1.8, dash: 'dot', shape: 'hv'}},
                    yaxis: 'y1', xaxis: 'x'
                }},
                {{
                    x: s.tempo, y: s.naive_168h, name: 'Baseline Ingênuo Lag-168h (MW)',
                    type: 'scatter', mode: 'lines',
                    line: {{color: '#94A3B8', width: 1.3, dash: 'dash'}},
                    yaxis: 'y1', xaxis: 'x'
                }},
                {{
                    x: s.tempo, y: s.prev_ons, name: `${{r.fonte_benchmark_ons}} (MW)`,
                    type: 'scatter', mode: 'lines',
                    line: {{color: '#0284C7', width: 1.8, dash: 'dashdot'}},
                    yaxis: 'y1', xaxis: 'x'
                }},
                {{
                    x: s.tempo, y: s.carga_real, name: 'Carga Real Verificada ONS (MW)',
                    type: 'scatter', mode: 'lines',
                    line: {{color: '#1E3A8A', width: 2.6}},
                    yaxis: 'y1', xaxis: 'x'
                }},
                {{
                    x: s.tempo, y: s.v2_hist, name: `Modelo V2 Híbrido [${{r.modelo_ensemble || 'RF+XGB'}}] Consolidado (MW)`,
                    type: 'scatter', mode: 'lines',
                    line: {{color: '#EA580C', width: 2.2}},
                    yaxis: 'y1', xaxis: 'x'
                }},
                {{
                    x: s.tempo, y: s.v2_fut, name: `Projeção Horária V2 Híbrida [até ${{r.ultima_atualizacao_programada_ons}}] (MW)`,
                    type: 'scatter', mode: 'lines+markers',
                    marker: {{size: 4, color: '#DC2626'}},
                    line: {{color: '#DC2626', width: 2.3, dash: 'dash'}},
                    yaxis: 'y1', xaxis: 'x'
                }},
                {{
                    x: s.tempo, y: s.erro_ons, name: 'Erro Absoluto Carga Programada ONS (MW)',
                    type: 'scatter', mode: 'lines', fill: 'tozeroy',
                    fillcolor: 'rgba(2, 132, 199, 0.12)',
                    line: {{color: '#0284C7', width: 1.6, dash: 'dashdot'}},
                    yaxis: 'y3', xaxis: 'x2'
                }},
                {{
                    x: s.tempo, y: s.erro_v2, name: 'Erro Absoluto Modelo V2 Híbrido (MW)',
                    type: 'scatter', mode: 'lines', fill: 'tozeroy',
                    fillcolor: 'rgba(234, 88, 12, 0.22)',
                    line: {{color: '#EA580C', width: 2.0}},
                    yaxis: 'y3', xaxis: 'x2'
                }},
                {{
                    x: s.tempo, y: s.div_fut, name: 'Divergência Futura |V2 - Carga Programada ONS| (MW)',
                    type: 'scatter', mode: 'lines',
                    line: {{color: '#7C3AED', width: 2.0, dash: 'dash'}},
                    yaxis: 'y3', xaxis: 'x2'
                }}
            ];

            const layout = {{
                title: {{ text: `Benchmark Horário de Carga e Auditoria de Erro — ${{r.nome_exibicao}} (${{r.janela_exibicao_dias}} Dias / ${{r.qtd_horas_janela}} Horas)`, font: {{size: 15}} }},
                grid: {{ rows: 2, columns: 1, pattern: 'independent', roworder: 'top to bottom' }},
                hovermode: 'x unified',
                legend: {{ orientation: 'h', y: -0.11, x: 0.5, xanchor: 'center', font: {{size: 11.5}} }},
                margin: {{ l: 65, r: 65, t: 50, b: 95 }},
                xaxis:  {{ domain: [0, 1], anchor: 'y1', matches: 'x2', showticklabels: true }},
                yaxis:  {{ domain: [0.44, 1], title: 'Carga Horária (MW)', titlefont: {{color: '#1E3A8A'}}, tickformat: ',.0f' }},
                yaxis2: {{ domain: [0.44, 1], title: 'Geração Solar FV (MW)', titlefont: {{color: '#CA8A04'}}, overlaying: 'y1', side: 'right', showgrid: false, tickformat: ',.0f', rangemode: 'tozero' }},
                xaxis2: {{ domain: [0, 1], anchor: 'y3', title: `Data e Hora (Janela Alinhada ao ONS — ${{r.janela_exibicao_dias}} Dias)` }},
                yaxis3: {{ domain: [0, 0.34], title: 'Erro |Real - Prev| (MW)', anchor: 'x2', tickformat: ',.0f' }},
                shapes: [
                    {{ type: 'line', x0: r.corte_iso, x1: r.corte_iso, y0: 0, y1: 1, yref: 'paper', line: {{color: '#111827', width: 2, dash: 'dashdot'}} }}
                ]
            }};

            Plotly.newPlot('plot-regiao-aba1', traces, layout, {{responsive: true}});
        }}

        function popularBotoesUFAba2() {{
            const r = PORTAL.regioes[regiaoAtiva];
            if (!r) return;
            const container = document.getElementById('container-botoes-uf');
            const ufs = r.ufs || [];

            if (ufs.length === 0) {{
                container.innerHTML = '<span class="pill-label">Nenhuma UF carregada</span>';
                return;
            }}

            let ufEscolhida = ufAtivaPorRegiao[regiaoAtiva];
            if (!ufs.some(u => u.sigla_uf === ufEscolhida)) {{
                ufEscolhida = ufs[0].sigla_uf;
                ufAtivaPorRegiao[regiaoAtiva] = ufEscolhida;
            }}

            let htmlBtns = `<span class="pill-label">📍 Estado (UF) de ${{r.nome_exibicao}}:</span>`;
            ufs.forEach(u => {{
                const clsAtivo = (u.sigla_uf === ufEscolhida) ? 'active' : '';
                htmlBtns += `<button class="uf-btn ${{clsAtivo}}" data-uf="${{u.sigla_uf}}" onclick="selecionarUF('${{u.sigla_uf}}')">
                    ${{u.uf_nome}} (${{u.sigla_uf}})
                </button>`;
            }});
            container.innerHTML = htmlBtns;
        }}

        function atualizarAba2UF() {{
            const r = PORTAL.regioes[regiaoAtiva];
            if (!r) return;

            const sigUF = ufAtivaPorRegiao[regiaoAtiva];
            const infoUF = (r.ufs || []).find(u => u.sigla_uf === sigUF) || (r.ufs || [])[0];
            if (!infoUF) return;

            document.querySelectorAll('.lbl-uf-ativa').forEach(el => el.textContent = infoUF.sigla_uf);
            document.getElementById('resumo-rapido-uf').innerHTML =
                `Peso Regional de <b>${{infoUF.uf_nome}}</b> na malha de ${{r.nome_exibicao}}: <b>${{fmtNum(infoUF.peso_regional_pct, 1)}}%</b> (${{infoUF.qtd_polos}} Polos IBGE)`;

            document.getElementById('uf-kpi-clima').textContent =
                `${{fmtNum(infoUF.temp_media_c, 1)}} °C | ${{fmtNum(infoUF.chuva_acum_mm, 1)}} mm`;
            document.getElementById('uf-kpi-polos').textContent =
                `Apuração consolidada em ${{infoUF.data_apuracao}} (${{infoUF.qtd_polos}} Polos IBGE)`;

            document.getElementById('uf-kpi-eolica').textContent =
                `Média: ${{fmtNum(infoUF.eolica_media_mw, 1)}} MW`;
            document.getElementById('uf-kpi-eolica-pico').textContent =
                `Pico horário no dia base: ${{fmtNum(infoUF.eolica_pico_mw, 1)}} MW`;

            document.getElementById('uf-kpi-solar').textContent =
                `Média: ${{fmtNum(infoUF.solar_media_mw, 1)}} MW`;
            document.getElementById('uf-kpi-solar-pico').textContent =
                `Pico horário no dia base: ${{fmtNum(infoUF.solar_pico_mw, 1)}} MW`;

            if (infoUF.cidades && infoUF.cidades.length > 0) {{
                const strCids = infoUF.cidades.map(c => `${{c.municipio.split(' (')[0]}} (<b>${{fmtNum(c.peso_uf_pct, 1)}}%</b>)`).join(' • ');
                document.getElementById('banner-cidades-uf').innerHTML =
                    `🏭 <b>Polos Geo-Industriais Monitorados em ${{infoUF.uf_nome}} (${{infoUF.sigla_uf}}):</b> ${{strCids}}`;
            }} else {{
                document.getElementById('banner-cidades-uf').innerHTML =
                    `🏭 <b>Auditoria Estadual — ${{infoUF.uf_nome}} (${{infoUF.sigla_uf}}):</b> Ponderação demográfica e industrial via API SIDRA/IBGE.`;
            }}

            document.getElementById('titulo-png-aba2').textContent =
                `Painel Estadual de Auditoria Climática, Eólica (100m) e Fotovoltaica (200 DPI) — ${{infoUF.uf_nome}} (${{infoUF.sigla_uf}})`;
            document.getElementById('img-geracao-aba2').src = infoUF.painel_png;
            document.getElementById('link-download-aba2').href = infoUF.painel_png;

            document.getElementById('titulo-plotly-aba2').textContent =
                `Explorador Interativo Estadual (Plotly.js) — ${{infoUF.uf_nome}} (${{infoUF.sigla_uf}})`;

            const u = PORTAL.estados[infoUF.sigla_uf];
            const divUF = document.getElementById('plot-uf-aba2');
            if (!u || !u.tempo || u.tempo.length === 0) {{
                divUF.innerHTML = `<div style="padding:40px;text-align:center;color:#64748B;">Séries horárias estaduais não disponíveis no cache local para ${{infoUF.uf_nome}} (${{infoUF.sigla_uf}}).</div>`;
                return;
            }}
            divUF.innerHTML = '';

            const traces = [
                {{ x: u.tempo, y: u.chuva_h, name: 'Chuva Consolidada (mm/h)', type: 'bar', marker: {{color: '#1E3A8A'}}, yaxis: 'y5', xaxis: 'x' }},
                {{ x: u.tempo, y: u.chuva_f, name: 'Chuva Projetada (mm/h)', type: 'bar', marker: {{color: '#2563EB'}}, yaxis: 'y5', xaxis: 'x' }},
                {{ x: u.tempo, y: u.umid_h, name: 'Umidade Consolidada (%)', type: 'scatter', mode: 'lines', fill: 'tozeroy', fillcolor: 'rgba(126, 34, 206, 0.15)', line: {{color: '#7E22CE', width: 1.7}}, yaxis: 'y4', xaxis: 'x' }},
                {{ x: u.tempo, y: u.umid_f, name: 'Umidade Projetada (%)', type: 'scatter', mode: 'lines', fill: 'tozeroy', fillcolor: 'rgba(147, 51, 234, 0.10)', line: {{color: '#9333EA', width: 1.7, dash: 'dash'}}, yaxis: 'y4', xaxis: 'x' }},
                {{ x: u.tempo, y: u.temp_h, name: 'Temperatura Consolidada (°C)', type: 'scatter', mode: 'lines', line: {{color: '#DC2626', width: 2.3}}, yaxis: 'y', xaxis: 'x' }},
                {{ x: u.tempo, y: u.temp_f, name: 'Temperatura Projetada (°C)', type: 'scatter', mode: 'lines', line: {{color: '#EF4444', width: 2.1, dash: 'dash'}}, yaxis: 'y', xaxis: 'x' }},

                {{ x: u.tempo, y: u.eol_h, name: 'Eólica Real ONS (MW)', type: 'scatter', mode: 'lines', fill: 'tozeroy', fillcolor: 'rgba(20, 184, 166, 0.22)', line: {{color: '#0F766E', width: 2.2}}, yaxis: 'y2', xaxis: 'x2' }},
                {{ x: u.tempo, y: u.eol_f, name: 'Eólica Projetada (MW)', type: 'scatter', mode: 'lines', fill: 'tozeroy', fillcolor: 'rgba(45, 212, 191, 0.14)', line: {{color: '#0D9488', width: 2.0, dash: 'dash'}}, yaxis: 'y2', xaxis: 'x2' }},
                {{ x: u.tempo, y: u.vento_h, name: 'Vento 100m Consolidado (km/h)', type: 'scatter', mode: 'lines', line: {{color: '#334155', width: 1.6}}, yaxis: 'y6', xaxis: 'x2' }},
                {{ x: u.tempo, y: u.vento_f, name: 'Vento 100m Projetado (km/h)', type: 'scatter', mode: 'lines', line: {{color: '#64748B', width: 1.6, dash: 'dash'}}, yaxis: 'y6', xaxis: 'x2' }},

                {{ x: u.tempo, y: u.nuv_h, name: 'Nebulosidade Consolidada (%)', type: 'scatter', mode: 'lines', fill: 'tozeroy', fillcolor: 'rgba(148, 163, 184, 0.20)', line: {{color: '#64748B', width: 1.0}}, yaxis: 'y8', xaxis: 'x3' }},
                {{ x: u.tempo, y: u.nuv_f, name: 'Nebulosidade Projetada (%)', type: 'scatter', mode: 'lines', fill: 'tozeroy', fillcolor: 'rgba(203, 213, 225, 0.18)', line: {{color: '#64748B', width: 1.0, dash: 'dash'}}, yaxis: 'y8', xaxis: 'x3' }},
                {{ x: u.tempo, y: u.sol_h, name: 'Solar FV Real ONS (MW)', type: 'scatter', mode: 'lines', fill: 'tozeroy', fillcolor: 'rgba(250, 204, 21, 0.35)', line: {{color: '#D97706', width: 2.3}}, yaxis: 'y3', xaxis: 'x3' }},
                {{ x: u.tempo, y: u.sol_f, name: 'Solar FV Projetada (MW)', type: 'scatter', mode: 'lines', fill: 'tozeroy', fillcolor: 'rgba(253, 224, 71, 0.22)', line: {{color: '#EA580C', width: 2.1, dash: 'dash'}}, yaxis: 'y3', xaxis: 'x3' }},
                {{ x: u.tempo, y: u.rad_h, name: 'Irradiação Consolidada (W/m²)', type: 'scatter', mode: 'lines', line: {{color: '#1D4ED8', width: 1.8}}, yaxis: 'y7', xaxis: 'x3' }},
                {{ x: u.tempo, y: u.rad_f, name: 'Irradiação Projetada (W/m²)', type: 'scatter', mode: 'lines', line: {{color: '#2563EB', width: 1.8, dash: 'dash'}}, yaxis: 'y7', xaxis: 'x3' }}
            ];

            const layout = {{
                title: {{ text: `Auditoria Horária Termo-Higrométrica, Eólica (100m) e Fotovoltaica — ${{infoUF.uf_nome}} (${{infoUF.sigla_uf}})`, font: {{size: 15}} }},
                hovermode: 'x unified',
                legend: {{ orientation: 'h', y: -0.08, x: 0.5, xanchor: 'center', font: {{size: 11}} }},
                margin: {{ l: 65, r: 75, t: 50, b: 95 }},

                xaxis:  {{ domain: [0, 0.94], anchor: 'y', matches: 'x3', showticklabels: false }},
                yaxis:  {{ domain: [0.70, 1.0], title: 'Temp (°C)', titlefont: {{color: '#DC2626'}}, tickformat: ',.1f' }},
                yaxis4: {{ domain: [0.70, 1.0], title: 'Umidade (%)', titlefont: {{color: '#7E22CE'}}, overlaying: 'y', side: 'right', anchor: 'x', showgrid: false }},
                yaxis5: {{ domain: [0.70, 1.0], title: 'Chuva (mm/h)', titlefont: {{color: '#0284C7'}}, overlaying: 'y', side: 'right', position: 1.0, showgrid: false }},

                xaxis2: {{ domain: [0, 0.94], anchor: 'y2', matches: 'x3', showticklabels: false }},
                yaxis2: {{ domain: [0.35, 0.63], title: 'Eólica (MW)', titlefont: {{color: '#0F766E'}}, tickformat: ',.0f', rangemode: 'tozero' }},
                yaxis6: {{ domain: [0.35, 0.63], title: 'Vento 100m (km/h)', titlefont: {{color: '#334155'}}, overlaying: 'y2', side: 'right', anchor: 'x2', showgrid: false, rangemode: 'tozero' }},

                xaxis3: {{ domain: [0, 0.94], anchor: 'y3', title: `Data e Hora (Janela Alinhada ao ONS — ${{r.janela_exibicao_dias}} Dias)` }},
                yaxis3: {{ domain: [0.0, 0.28], title: 'Solar FV (MW)', titlefont: {{color: '#D97706'}}, tickformat: ',.0f', rangemode: 'tozero' }},
                yaxis7: {{ domain: [0.0, 0.28], title: 'Irradiação (W/m²)', titlefont: {{color: '#1D4ED8'}}, overlaying: 'y3', side: 'right', anchor: 'x3', showgrid: false, rangemode: 'tozero' }},
                yaxis8: {{ domain: [0.0, 0.28], title: 'Nuvens (%)', titlefont: {{color: '#475569'}}, overlaying: 'y3', side: 'right', position: 1.0, showgrid: false, rangemode: 'tozero' }},

                shapes: [
                    {{ type: 'line', x0: r.corte_iso, x1: r.corte_iso, y0: 0, y1: 1, yref: 'paper', line: {{color: '#111827', width: 2, dash: 'dashdot'}} }}
                ]
            }};

            Plotly.newPlot('plot-uf-aba2', traces, layout, {{responsive: true}});
        }}

        function atualizarAba3ResumoEDownloads() {{
            const rAtiva = PORTAL.regioes[regiaoAtiva];
            if (!rAtiva) return;

            let htmlNac = '';
            Object.values(PORTAL.regioes).forEach(reg => {{
                const isSel = (reg.codigo === regiaoAtiva);
                const bg = isSel ? '#FFF7ED' : '#FFFFFF';
                const bordaEsq = isSel ? 'border-left:4px solid #EA580C;' : '';
                const ganhoPos = (reg.ganho_mae_vs_ons_pct >= 0);
                const ganhoSinal = ganhoPos ? '+' : '';
                const corGanho = ganhoPos ? '#15803D' : '#B45309';
                const bgGanho = ganhoPos ? '#DCFCE7' : '#FEF3C7';

                htmlNac += `
                <tr style="background:${{bg}};cursor:pointer;${{bordaEsq}}" onclick="selecionarRegiao('${{reg.codigo}}')">
                    <td style="font-weight:800;color:#0F172A;">${{reg.nome_exibicao}} ${{isSel ? '🔹' : ''}}</td>
                    <td style="text-align:center;color:#475569;"><b>${{reg.subsistema_ons}}</b> (${{fmtNum(reg.fator_participacao_pct, 1)}}%)</td>
                    <td style="text-align:center;font-weight:700;">${{reg.total_polos}} cidades</td>
                    <td style="text-align:center;font-size:11.5px;color:#334155;"><b>${{reg.cobertura_congelada_s3_pct !== null && reg.cobertura_congelada_s3_pct !== undefined ? fmtNum(reg.cobertura_congelada_s3_pct, 0) + '%' : '—'}}</b> S3 | <b>${{reg.cobertura_ons_oficial_pct !== null && reg.cobertura_ons_oficial_pct !== undefined ? fmtNum(reg.cobertura_ons_oficial_pct, 0) + '%' : '—'}}</b> ONS</td>
                    <td style="text-align:right;color:#EA580C;font-weight:800;">${{fmtNum(reg.mape_v2_global, 2)}}%</td>
                    <td style="text-align:right;color:#0284C7;font-weight:700;">${{fmtNum(reg.mape_ons_global, 2)}}%</td>
                    <td style="text-align:right;"><b>${{fmtNum(reg.mae_v2_global, 0)}} MW</b> <span style="color:#64748B;font-size:11.5px;">(ONS: ${{fmtNum(reg.mae_ons_global, 0)}} MW)</span></td>
                    <td style="text-align:center;"><span style="background:${{bgGanho}};color:${{corGanho}};padding:3px 8px;border-radius:6px;font-weight:800;">${{ganhoSinal}}${{fmtNum(reg.ganho_mae_vs_ons_pct, 1)}}%</span></td>
                    <td style="text-align:right;background:#FEF2F2;color:#DC2626;font-weight:800;">${{fmtNum(reg.mape_v2_ponta_18_21h, 2)}}% <span style="font-size:11px;color:#64748B;">(${{fmtNum(reg.mae_v2_ponta_18_21h, 0)}} MW)</span></td>
                </tr>`;
            }});
            document.getElementById('tbody-resumo-nacional').innerHTML = htmlNac;

            document.getElementById('titulo-tabela-10d').textContent =
                `2. Síntese Tática da Janela Alinhada ao ONS (${{rAtiva.janela_exibicao_dias}} Dias / ${{rAtiva.qtd_horas_janela}} Horas: Média 24h vs. Pico de Ponta 18h–21h) — ${{rAtiva.nome_exibicao}}`;

            let html10d = '';
            (rAtiva.tabela_10d || []).forEach(d => {{
                const temReal = (d.real_med_24h !== null && d.real_med_24h !== undefined);
                let badge = '';
                let bgRow = '#FFFFFF';

                if (d.consolidado) {{
                    badge = `<span style="background:#DCFCE7;color:#166534;padding:3px 7px;border-radius:4px;font-weight:bold;font-size:11px;">CONSOLIDADO S3</span>`;
                    bgRow = '#FFFFFF';
                }} else if (d.parcial) {{
                    const hTxt = d.qtd_horas_reais ? ` (${{d.qtd_horas_reais}}h)` : '';
                    badge = `<span style="background:#DBEAFE;color:#1E40AF;padding:3px 7px;border-radius:4px;font-weight:bold;font-size:11px;">PARCIAL${{hTxt}}</span>`;
                    bgRow = '#F8FAFC';
                }} else {{
                    badge = `<span style="background:#FEF3C7;color:#92400E;padding:3px 7px;border-radius:4px;font-weight:bold;font-size:11px;">PROJEÇÃO D+</span>`;
                    bgRow = '#FFFBEB';
                }}

                const strRealMed = temReal ? `<b>${{fmtNum(d.real_med_24h, 0)}} MW</b>` : `<span style="color:#94A3B8;">Aguardando ONS</span>`;
                const strRealPico = (d.real_pico_ponta !== null && d.real_pico_ponta !== undefined)
                    ? `<b>${{fmtNum(d.real_pico_ponta, 0)}} MW</b>`
                    : `<span style="color:#94A3B8;">Aguardando ONS</span>`;

                let strAuditoria = '';
                if (temReal && d.mape_dia_v2 !== null && d.mape_dia_v2 !== undefined) {{
                    const corMape = (d.mape_dia_v2 <= d.mape_dia_ons) ? '#15803D' : '#B45309';
                    const sufixoP = d.parcial ? ' [parcial]' : '';
                    strAuditoria = `<span style="color:${{corMape}};font-weight:bold;">V2: ${{fmtNum(d.mape_dia_v2, 2)}}%${{sufixoP}}</span> <span style="color:#64748B;font-size:11px;">(ONS: ${{fmtNum(d.mape_dia_ons, 2)}}%)</span>`;
                }} else {{
                    strAuditoria = `<span style="color:#7C3AED;font-weight:bold;">Δ Diverg.: ±${{fmtNum(d.div_med_mw, 0)}} MW</span>`;
                }}

                html10d += `
                <tr style="background:${{bgRow}};">
                    <td style="font-weight:bold;color:#1E293B;">${{d.data_fmt}}</td>
                    <td style="text-align:center;">${{badge}}</td>
                    <td style="text-align:center;color:#DC2626;font-weight:bold;">${{fmtNum(d.temp_med, 1)}} °C</td>
                    <td style="text-align:right;">${{strRealMed}}</td>
                    <td style="text-align:right;color:#EA580C;font-weight:bold;">${{fmtNum(d.v2_med_24h, 0)}} MW</td>
                    <td style="text-align:right;color:#0284C7;">${{fmtNum(d.ons_med_24h, 0)}} MW</td>
                    <td style="text-align:right;background:#FEF2F2;">${{strRealPico}}</td>
                    <td style="text-align:right;background:#FEF2F2;color:#DC2626;font-weight:bold;">${{fmtNum(d.v2_pico_ponta, 0)}} MW</td>
                    <td style="text-align:center;">${{strAuditoria}}</td>
                </tr>`;
            }});
            document.getElementById('tbody-tabela-10d').innerHTML = html10d;

            document.getElementById('titulo-tabela-ufs').textContent =
                `3. Balanço Termo-Higrométrico, Geração Renovável e Polos Geo-Industriais (IBGE) — ${{rAtiva.nome_exibicao}}`;

            let htmlUFs = '';
            (rAtiva.ufs || []).forEach(u => {{
                const listaCids = (u.cidades || []).map(c => `${{c.municipio.split(' (')[0]}} (${{fmtNum(c.peso_uf_pct, 1)}}%)`).join(', ') || `${{u.qtd_polos}} polos monitorados`;
                htmlUFs += `
                <tr>
                    <td style="font-weight:bold;color:#0F172A;">${{u.uf_nome}} (${{u.sigla_uf}})</td>
                    <td style="text-align:center;font-weight:700;color:#334155;">${{fmtNum(u.peso_regional_pct, 1)}}%</td>
                    <td style="text-align:center;color:#DC2626;font-weight:bold;">${{fmtNum(u.temp_media_c, 1)}} °C</td>
                    <td style="text-align:center;color:#0284C7;font-weight:bold;">${{fmtNum(u.chuva_acum_mm, 1)}} mm</td>
                    <td style="text-align:right;color:#0F766E;font-weight:bold;">${{fmtNum(u.eolica_media_mw, 1)}} MW <span style="font-size:11px;color:#64748B;">(Pico: ${{fmtNum(u.eolica_pico_mw, 1)}})</span></td>
                    <td style="text-align:right;color:#D97706;font-weight:bold;">${{fmtNum(u.solar_media_mw, 1)}} MW <span style="font-size:11px;color:#64748B;">(Pico: ${{fmtNum(u.solar_pico_mw, 1)}})</span></td>
                    <td style="font-size:12px;color:#475569;">${{listaCids}}</td>
                </tr>`;
            }});
            document.getElementById('tbody-tabela-ufs').innerHTML = htmlUFs;

            renderizarGaleriaDownloads(escopoGaleria);
        }}

        function renderizarGaleriaDownloads(escopo) {{
            escopoGaleria = escopo;
            document.getElementById('btn-gal-regiao').classList.toggle('active', escopo === 'REGIAO');
            document.getElementById('btn-gal-todas').classList.toggle('active', escopo === 'TODAS');

            const regioesParaListar = (escopo === 'TODAS')
                ? Object.values(PORTAL.regioes)
                : [PORTAL.regioes[regiaoAtiva]];

            let htmlCards = '';
            regioesParaListar.forEach(reg => {{
                if (!reg) return;
                htmlCards += `
                <div class="gallery-item" style="border-top:4px solid #EA580C;">
                    <div>
                        <div style="font-size:11px;font-weight:800;color:#EA580C;text-transform:uppercase;">Painel Regional de Carga & Benchmark ONS</div>
                        <h4 style="margin:4px 0 6px 0;font-size:14.5px;color:#0F172A;">${{reg.nome_exibicao}} — Predição Horária V2 vs. Carga Programada (ONS)</h4>
                        <img src="${{reg.painel_png}}" alt="${{reg.nome_exibicao}}" onclick="abrirLightbox(this.src)" />
                    </div>
                    <div style="display:flex;justify-content:space-between;align-items:center;margin-top:6px;">
                        <span style="font-size:11.5px;color:#64748B;">MAPE 24h: <b>${{fmtNum(reg.mape_v2_global, 2)}}%</b> | 200 DPI</span>
                        <a href="${{reg.painel_png}}" download class="btn-download">⬇ Baixar PNG (200 DPI)</a>
                    </div>
                </div>`;

                (reg.ufs || []).forEach(u => {{
                    htmlCards += `
                    <div class="gallery-item" style="border-top:4px solid #0284C7;">
                        <div>
                            <div style="font-size:11px;font-weight:800;color:#0284C7;text-transform:uppercase;">Auditoria Climática e Renovável (${{reg.codigo}})</div>
                            <h4 style="margin:4px 0 6px 0;font-size:14.5px;color:#0F172A;">${{u.uf_nome}} (${{u.sigla_uf}}) — Clima, Eólica e Solar FV</h4>
                            <img src="${{u.painel_png}}" alt="${{u.uf_nome}}" onclick="abrirLightbox(this.src)" />
                        </div>
                        <div style="display:flex;justify-content:space-between;align-items:center;margin-top:6px;">
                            <span style="font-size:11.5px;color:#64748B;">${{u.qtd_polos}} Polos IBGE | 200 DPI</span>
                            <a href="${{u.painel_png}}" download class="btn-download">⬇ Baixar PNG (200 DPI)</a>
                        </div>
                    </div>`;
                }});
            }});

            document.getElementById('galeria-downloads-grid').innerHTML = htmlCards;
        }}

        function atualizarInterfaceCompleta() {{
            const r = PORTAL.regioes[regiaoAtiva];
            if (!r) return;
            atualizarKPIsTopo(r);
            atualizarAba1Regiao();
            popularBotoesUFAba2();
            atualizarAba2UF();
            atualizarAba3ResumoEDownloads();
        }}

        window.addEventListener('DOMContentLoaded', () => {{
            atualizarInterfaceCompleta();
        }});
    </script>
</body>
</html>"""


def montar_html_email_smtp(payload_portal, regiao_foco='SUL', usar_cid_inline=True):
    ultima_dh_str = payload_portal['ultima_atualizacao_ons']
    dt_exec_global = payload_portal['data_execucao']
    r_foco = payload_portal['regioes'].get(regiao_foco) or payload_portal['regioes'].get('SUL', {})
    ufs_foco = r_foco.get('ufs', [])

    paineis_email = [
        ('painel_reg', r_foco.get('painel_png', 'V2_1_painel_preditivo_sul.png'),
         f"Painel 1 — Benchmark Horário {r_foco.get('nome_exibicao', 'Região Sul')} (RF+XGB+Kalman vs. Carga Programada ONS)")
    ]
    for idx_u, u_info in enumerate(ufs_foco, start=2):
        paineis_email.append((
            f"painel_uf_{u_info['sigla_uf'].lower()}",
            u_info['painel_png'],
            f"Painel {idx_u} — Auditoria Climática, Eólica (100m) e Fotovoltaica — {u_info['uf_nome']} ({u_info['sigla_uf']})"
        ))

    linhas_nac_html = ""
    for reg_k in TODAS_REGIOES_BRASIL:
        rm = payload_portal['regioes'].get(reg_k, {})
        ganho_v = float(rm.get('ganho_mae_vs_ons_pct', 0.0))
        cor_g = "#15803D" if ganho_v >= 0 else "#B45309"
        linhas_nac_html += f"""
        <tr style="border-bottom:1px solid #E2E8F0;">
            <td style="padding:8px 10px;font-weight:bold;color:#0F172A;">{rm.get('nome_exibicao', reg_k)}</td>
            <td style="padding:8px 10px;text-align:center;">{rm.get('subsistema_ons', reg_k)} ({rm.get('fator_participacao_pct', 100.0):.1f}%)</td>
            <td style="padding:8px 10px;text-align:center;">{rm.get('total_polos', 0)}</td>
            <td style="padding:8px 10px;text-align:right;color:#EA580C;font-weight:bold;">{rm.get('mape_v2_global', 0.0):.2f}%</td>
            <td style="padding:8px 10px;text-align:right;color:#0284C7;">{rm.get('mape_ons_global', 0.0):.2f}%</td>
            <td style="padding:8px 10px;text-align:center;color:{cor_g};font-weight:bold;">{ganho_v:+.1f}%</td>
            <td style="padding:8px 10px;text-align:right;color:#DC2626;font-weight:bold;">{rm.get('mape_v2_ponta_18_21h', 0.0):.2f}%</td>
        </tr>"""

    linhas_10d_html = ""
    for d in r_foco.get('tabela_10d', []):
        tem_real = d.get('real_med_24h') is not None
        if d.get('consolidado'):
            badge = "<span style='background:#DCFCE7;color:#166534;padding:3px 7px;border-radius:4px;font-weight:bold;font-size:11px;'>CONSOLIDADO S3</span>"
            bg_r  = "#FFFFFF"
        elif d.get('parcial'):
            h_txt = f" ({d['qtd_horas_reais']}h)" if d.get('qtd_horas_reais') else ""
            badge = f"<span style='background:#DBEAFE;color:#1E40AF;padding:3px 7px;border-radius:4px;font-weight:bold;font-size:11px;'>PARCIAL{h_txt}</span>"
            bg_r  = "#F8FAFC"
        else:
            badge = "<span style='background:#FEF3C7;color:#92400E;padding:3px 7px;border-radius:4px;font-weight:bold;font-size:11px;'>PROJEÇÃO D+</span>"
            bg_r  = "#FFFBEB"

        s_rmed = f"<b>{d['real_med_24h']:,.0f} MW</b>" if tem_real else "<span style='color:#94A3B8;'>Aguardando ONS</span>"
        s_rpic = f"<b>{d['real_pico_ponta']:,.0f} MW</b>" if d.get('real_pico_ponta') is not None else "<span style='color:#94A3B8;'>Aguardando ONS</span>"

        if tem_real and d.get('mape_dia_v2') is not None and d.get('mape_dia_ons') is not None:
            cor_m = "#15803D" if d['mape_dia_v2'] <= d['mape_dia_ons'] else "#B45309"
            suf_p = " [parcial]" if d.get('parcial') else ""
            s_aud = f"<b style='color:{cor_m};'>V2: {d['mape_dia_v2']:.2f}%{suf_p}</b> (ONS: {d['mape_dia_ons']:.2f}%)"
        else:
            s_aud = f"<b style='color:#7C3AED;'>Δ Diverg.: ±{d['div_med_mw']:,.0f} MW</b>"

        linhas_10d_html += f"""
        <tr style="background-color:{bg_r};border-bottom:1px solid #E2E8F0;">
            <td style="padding:8px 10px;font-weight:bold;">{d['data_fmt']}</td>
            <td style="padding:8px 10px;text-align:center;">{badge}</td>
            <td style="padding:8px 10px;text-align:center;color:#DC2626;font-weight:bold;">{d['temp_med']:.1f} °C</td>
            <td style="padding:8px 10px;text-align:right;">{s_rmed}</td>
            <td style="padding:8px 10px;text-align:right;color:#EA580C;font-weight:bold;">{d['v2_med_24h']:,.0f} MW</td>
            <td style="padding:8px 10px;text-align:right;color:#0284C7;">{d['ons_med_24h']:,.0f} MW</td>
            <td style="padding:8px 10px;text-align:right;background:#FEF2F2;">{s_rpic}</td>
            <td style="padding:8px 10px;text-align:right;background:#FEF2F2;color:#DC2626;font-weight:bold;">{d['v2_pico_ponta']:,.0f} MW</td>
            <td style="padding:8px 10px;text-align:center;">{s_aud}</td>
        </tr>"""

    blocos_img = ""
    for cid_id, nome_png, titulo_img in paineis_email:
        src_img = f"cid:{cid_id}" if usar_cid_inline else nome_png
        blocos_img += f"""
        <div style="margin-top:24px;background:#FFFFFF;border:1px solid #CBD5E1;border-radius:8px;padding:14px;">
            <h3 style="margin:0 0 10px 0;color:#0F172A;font-size:15px;border-left:4px solid #EA580C;padding-left:10px;">{titulo_img}</h3>
            <img src="{src_img}" alt="{titulo_img}" style="width:100%;max-width:1100px;height:auto;border-radius:4px;display:block;margin:0 auto;" />
        </div>"""

    html_out = f"""<!DOCTYPE html>
<html lang="pt-BR">
<head><meta charset="UTF-8"><title>Report Executivo Horário V2.0</title></head>
<body style="font-family:'Segoe UI',Roboto,Arial,sans-serif;background-color:#F1F5F9;margin:0;padding:20px;color:#1E293B;">
    <div style="max-width:1140px;margin:0 auto;background:#FFFFFF;border-radius:10px;overflow:hidden;border:1px solid #E2E8F0;">
        <div style="background:linear-gradient(135deg,#0F172A 0%,#1E3A8A 100%);color:#FFFFFF;padding:24px 30px;">
            <div style="font-size:12px;text-transform:uppercase;color:#93C5FD;font-weight:bold;">
                IFSC • Projeto Integrador II • Arquitetura MLOps Horária V2.0 Nacional
            </div>
            <h1 style="margin:8px 0 6px 0;font-size:22px;">
                Boletim Preditivo Horário de Carga e Geração Renovável — Foco: {r_foco.get('nome_exibicao', regiao_foco)}
            </h1>
            <div style="font-size:13px;color:#E2E8F0;">
                <b>Marco ONS S3:</b> {ultima_dh_str} &nbsp;|&nbsp; <b>Execução:</b> {dt_exec_global} (BRT)
            </div>
        </div>
        <div style="padding:24px 30px;">
            <h2 style="font-size:16px;color:#0F172A;border-bottom:2px solid #E2E8F0;padding-bottom:8px;">
                1. Resumo Comparativo Nacional (5 Regiões)
            </h2>
            <table width="100%" cellspacing="0" cellpadding="0" style="border-collapse:collapse;font-size:12.5px;margin-bottom:24px;border:1px solid #CBD5E1;">
                <thead>
                    <tr style="background-color:#0F172A;color:#FFFFFF;">
                        <th style="padding:9px;text-align:left;">Região</th>
                        <th style="padding:9px;text-align:center;">Subsistema ONS</th>
                        <th style="padding:9px;text-align:center;">Polos IBGE</th>
                        <th style="padding:9px;text-align:right;">MAPE 24h V2</th>
                        <th style="padding:9px;text-align:right;">MAPE 24h ONS</th>
                        <th style="padding:9px;text-align:center;">Dif. V2 vs. ONS</th>
                        <th style="padding:9px;text-align:right;background:#7F1D1D;">MAPE Ponta</th>
                    </tr>
                </thead>
                <tbody>{linhas_nac_html}</tbody>
            </table>

            <h2 style="font-size:16px;color:#0F172A;border-bottom:2px solid #E2E8F0;padding-bottom:8px;">
                2. Síntese Tática da Janela Alinhada ao ONS ({r_foco.get('janela_exibicao_dias', 9)} Dias) — {r_foco.get('nome_exibicao', regiao_foco)}
            </h2>
            <table width="100%" cellspacing="0" cellpadding="0" style="border-collapse:collapse;font-size:12.5px;margin-bottom:24px;border:1px solid #CBD5E1;">
                <thead>
                    <tr style="background-color:#0F172A;color:#FFFFFF;">
                        <th style="padding:9px;text-align:left;">Data (Dia)</th>
                        <th style="padding:9px;text-align:center;">Estágio S3</th>
                        <th style="padding:9px;text-align:center;">Temp. Pond.</th>
                        <th style="padding:9px;text-align:right;">Real 24h (ONS)</th>
                        <th style="padding:9px;text-align:right;">V2 Híbrido (24h)</th>
                        <th style="padding:9px;text-align:right;">Prog. ONS (24h)</th>
                        <th style="padding:9px;text-align:right;background:#7F1D1D;">Pico Real (18-21h)</th>
                        <th style="padding:9px;text-align:right;background:#7F1D1D;">Pico V2 (18-21h)</th>
                        <th style="padding:9px;text-align:center;">Auditoria / Divergência</th>
                    </tr>
                </thead>
                <tbody>{linhas_10d_html}</tbody>
            </table>
            {blocos_img}
        </div>
    </div>
</body>
</html>"""
    return html_out, paineis_email


# ============================================================================
# 3. EXECUÇÃO PRINCIPAL (CARREGAMENTO, COMPILAÇÃO DO PORTAL E DISPARO SMTP)
# ============================================================================
def executar_script_3():
    print("\n[1/4] Sincronizando manifestos nacionais, métricas e séries horárias (5 Regiões / 27 UFs)...")

    for arq_global in [ARQ_JSON_POLOS_HTML, ARQ_METRICAS_NACIONAL, ARQ_CACHE_CLIMA_UF, ARQ_CACHE_GERACAO_UF]:
        if not os.path.exists(arq_global):
            s3_download_v2(arq_global, os.path.basename(arq_global))

    metadados_polos = {'regioes': {}}
    if os.path.exists(ARQ_JSON_POLOS_HTML):
        try:
            with open(ARQ_JSON_POLOS_HTML, 'r', encoding='utf-8') as f:
                metadados_polos = json.load(f)
        except Exception as e:
            print(f"   [AVISO JSON] Falha ao ler '{os.path.basename(ARQ_JSON_POLOS_HTML)}': {e}")

    metricas_nac_raw = {'regioes': {}}
    if os.path.exists(ARQ_METRICAS_NACIONAL):
        try:
            with open(ARQ_METRICAS_NACIONAL, 'r', encoding='utf-8') as f:
                metricas_nac_raw = json.load(f)
        except Exception as e:
            print(f"   [AVISO JSON] Falha ao ler '{os.path.basename(ARQ_METRICAS_NACIONAL)}': {e}")

    metricas_por_regiao = {}
    for reg in TODAS_REGIOES_BRASIL:
        cam_m = obter_caminhos_regiao(reg)['metricas']
        if not os.path.exists(cam_m):
            s3_download_v2(cam_m, os.path.basename(cam_m), obrigatorio=False)
        dados_m = metricas_nac_raw.get('regioes', {}).get(reg, {}).copy()
        if os.path.exists(cam_m):
            try:
                with open(cam_m, 'r', encoding='utf-8') as f:
                    lido_m = json.load(f)
                dados_m.update(lido_m)
            except Exception as e:
                print(f"   [AVISO JSON] Falha ao ler '{os.path.basename(cam_m)}': {e}")
        if dados_m:
            metricas_por_regiao[reg] = dados_m

    agora_br = core.agora_brt()
    ultima_dh_str = (
        metricas_por_regiao.get('SUL', {}).get('ultima_atualizacao_ons') or
        next((m.get('ultima_atualizacao_ons') for m in metricas_por_regiao.values() if m.get('ultima_atualizacao_ons')), None) or
        agora_br.strftime('%d/%m/%Y 23:00')
    )
    ultima_dh_ons_global = pd.to_datetime(ultima_dh_str, format='%d/%m/%Y %H:%M', errors='coerce')
    if pd.isna(ultima_dh_ons_global):
        ultima_dh_ons_global = (agora_br - pd.Timedelta(days=1)).normalize() + pd.Timedelta(hours=23)

    dt_exec_global = (
        metricas_nac_raw.get('ultima_execucao_pipeline') or
        metricas_por_regiao.get('SUL', {}).get('data_execucao') or
        agora_br.strftime('%d/%m/%Y %H:%M')
    )

    dias_semana_pt = ['Segunda', 'Terça', 'Quarta', 'Quinta', 'Sexta', 'Sábado', 'Domingo']

    payload_portal = {
        'regiao_default': REGIAO_DEFAULT_PORTAL,
        'ultima_atualizacao_ons': ultima_dh_str,
        'data_execucao': dt_exec_global,
        'criterios_ibge': metadados_polos.get('criterios_aplicados', {}),
        'regioes': {},
        'estados': {}
    }

    marcos_janela_por_regiao = {}

    for reg in TODAS_REGIOES_BRASIL:
        cams = obter_caminhos_regiao(reg)
        for k_arq in ['polos_csv', 'memoria_s3', 'carga_cache', 'clima_cache', 'solar_cache']:
            if not os.path.exists(cams[k_arq]):
                s3_download_v2(cams[k_arq], os.path.basename(cams[k_arq]))

        met_r = metricas_por_regiao.get(reg, {})
        dh_str_r = met_r.get('ultima_atualizacao_ons', ultima_dh_str)
        dh_corte_r = pd.to_datetime(dh_str_r, format='%d/%m/%Y %H:%M', errors='coerce')
        if pd.isna(dh_corte_r):
            dh_corte_r = ultima_dh_ons_global

        dia_corte_r = dh_corte_r.normalize()
        dt_ini_10d = dia_corte_r - pd.Timedelta(days=5)

        dh_prog_str_r = met_r.get('ultima_atualizacao_programada_ons')
        dh_prog_r = pd.to_datetime(dh_prog_str_r, format='%d/%m/%Y %H:%M', errors='coerce') if dh_prog_str_r else pd.NaT
        if pd.isna(dh_prog_r) or dh_prog_r <= dh_corte_r:
            dh_prog_r = dia_corte_r + pd.Timedelta(days=2, hours=23)
        dt_fim_10d = dh_prog_r

        qtd_dias_jan_r  = int((dt_fim_10d.normalize() - dt_ini_10d).days) + 1
        qtd_horas_jan_r = int((dt_fim_10d - dt_ini_10d).total_seconds() // 3600) + 1
        marcos_janela_por_regiao[reg] = {
            'corte': dh_corte_r,
            'inicio': dt_ini_10d,
            'fim': dt_fim_10d,
            'dias': qtd_dias_jan_r,
            'horas': qtd_horas_jan_r
        }

        df_10d = pd.DataFrame()
        if os.path.exists(cams['memoria_s3']):
            try:
                df_mem = pd.read_csv(cams['memoria_s3'])
                df_mem['DataHora'] = pd.to_datetime(df_mem['DataHora']).dt.tz_localize(None).dt.floor('h')
                if 'Carga_Programada_ONS' not in df_mem.columns and 'PrevCarga_ONS_Benchmark' in df_mem.columns:
                    df_mem['Carga_Programada_ONS'] = df_mem['PrevCarga_ONS_Benchmark']
                df_10d = df_mem[(df_mem['DataHora'] >= dt_ini_10d) & (df_mem['DataHora'] <= dt_fim_10d)].copy()
            except Exception as e:
                print(f"   [AVISO MEMÓRIA {reg}] Falha ao ler '{os.path.basename(cams['memoria_s3'])}': {e}")

        patamar_v1_oficial = False
        if not df_10d.empty:
            df_c_full = pd.DataFrame()
            if os.path.exists(cams['carga_cache']):
                try:
                    df_c_full = pd.read_csv(cams['carga_cache'])
                    df_c_full['DataHora'] = pd.to_datetime(df_c_full['DataHora']).dt.tz_localize(None).dt.floor('h')
                    df_10d = pd.merge(df_10d, df_c_full[['DataHora', 'Carga_MW']], on='DataHora', how='left')
                except Exception:
                    df_10d['Carga_MW'] = np.nan
            else:
                df_10d['Carga_MW'] = np.nan

            # Calcula Baseline Ingênuo Lag-168h sobre a série histórica COMPLETA antes do recorte
            df_10d = anexar_naive_168h_sem_recorte(df_10d, df_c_full)

            if os.path.exists(cams['clima_cache']):
                try:
                    df_cl = pd.read_csv(cams['clima_cache'])
                    df_cl['DataHora'] = pd.to_datetime(df_cl['DataHora']).dt.tz_localize(None).dt.floor('h')
                    cols_cl = [c for c in ['DataHora', 'Temp_Pond', 'Radiacao_Pond', 'Umidade_Pond', 'Chuva_Pond', 'Vento_Pond'] if c in df_cl.columns]
                    df_10d = pd.merge(df_10d, df_cl[cols_cl], on='DataHora', how='left')
                except Exception:
                    df_10d['Temp_Pond'] = np.nan
                    df_10d['Radiacao_Pond'] = 0.0
            else:
                df_10d['Temp_Pond'] = np.nan
                df_10d['Radiacao_Pond'] = 0.0

            if os.path.exists(cams['solar_cache']):
                try:
                    df_sol = pd.read_csv(cams['solar_cache'])
                    df_sol['DataHora'] = pd.to_datetime(df_sol['DataHora']).dt.tz_localize(None).dt.floor('h')
                    df_10d = pd.merge(df_10d, df_sol[['DataHora', 'Solar_Real_ONS_MW']], on='DataHora', how='left')
                except Exception:
                    df_10d['Solar_Real_ONS_MW'] = np.nan
            else:
                df_10d['Solar_Real_ONS_MW'] = np.nan

            df_10d = df_10d.sort_values('DataHora').reset_index(drop=True)
            df_10d['Data'] = df_10d['DataHora'].dt.normalize()
            df_10d['Hora'] = df_10d['DataHora'].dt.hour
            df_10d['Eh_Ponta'] = (df_10d['Hora'] >= 18) & (df_10d['Hora'] <= 21)

            # Usa Patamar_V1_Diario oficial persistido pelo Script 1 (com fallback honesto se legado)
            if 'Patamar_V1_Diario' in df_10d.columns and df_10d['Patamar_V1_Diario'].notna().any():
                df_10d['Patamar_V1'] = pd.to_numeric(df_10d['Patamar_V1_Diario'], errors='coerce')
                patamar_v1_oficial = True
            else:
                df_10d['Patamar_V1'] = df_10d.groupby('Data')['Pred_Congelada_S3'].transform('mean')
                patamar_v1_oficial = False

            mask_sol_v = df_10d['Solar_Real_ONS_MW'].notna() & (df_10d['Radiacao_Pond'] > 10)
            fator_sol = float(df_10d.loc[mask_sol_v, 'Solar_Real_ONS_MW'].sum() / df_10d.loc[mask_sol_v, 'Radiacao_Pond'].sum()) if mask_sol_v.sum() > 5 else 0.0
            df_10d['Solar_Proj_MW'] = df_10d['Radiacao_Pond'].fillna(0.0) * fator_sol
            df_10d['Solar_Consolidada_MW'] = df_10d['Solar_Real_ONS_MW'].fillna(df_10d['Solar_Proj_MW'])

        tabela_10d_lista = []
        if not df_10d.empty:
            for data_d, grp in df_10d.groupby('Data'):
                nome_dia = dias_semana_pt[data_d.dayofweek]
                data_fmt = f"{data_d.strftime('%d/%m/%Y')} ({nome_dia[:3]})"

                qtd_horas_reais = int(grp['Carga_MW'].notna().sum())
                eh_consolidado = bool(data_d <= dia_corte_r and qtd_horas_reais >= 24)
                eh_parcial = bool(data_d <= dia_corte_r and 0 < qtd_horas_reais < 24)
                tem_real_valido = bool(eh_consolidado or eh_parcial)
                status_estagio = 'CONSOLIDADO' if eh_consolidado else ('PARCIAL' if eh_parcial else 'PROJECAO')

                v2_med_24h  = float(grp['Pred_Congelada_S3'].mean())
                ons_med_24h = float(grp['Carga_Programada_ONS'].mean())
                temp_med    = float(grp['Temp_Pond'].mean()) if 'Temp_Pond' in grp.columns and grp['Temp_Pond'].notna().any() else 0.0

                grp_ponta = grp[grp['Eh_Ponta']]
                v2_pico_ponta = float(grp_ponta['Pred_Congelada_S3'].max() if not grp_ponta.empty else grp['Pred_Congelada_S3'].max())

                if tem_real_valido:
                    grp_real = grp.dropna(subset=['Carga_MW'])
                    grp_real_ponta = grp_real[grp_real['Eh_Ponta']]
                    real_med_24h    = float(grp_real['Carga_MW'].mean())
                    real_pico_ponta = float(grp_real_ponta['Carga_MW'].max()) if not grp_real_ponta.empty else None
                    grp_real_pos = grp_real[grp_real['Carga_MW'] > 0]
                    if not grp_real_pos.empty:
                        mape_dia_v2  = float((np.abs(grp_real_pos['Carga_MW'] - grp_real_pos['Pred_Congelada_S3']) / grp_real_pos['Carga_MW']).mean() * 100)
                        mape_dia_ons = float((np.abs(grp_real_pos['Carga_MW'] - grp_real_pos['Carga_Programada_ONS']) / grp_real_pos['Carga_MW']).mean() * 100)
                    else:
                        mape_dia_v2  = None
                        mape_dia_ons = None
                else:
                    real_med_24h    = None
                    real_pico_ponta = None
                    mape_dia_v2     = None
                    mape_dia_ons    = None

                tabela_10d_lista.append({
                    'data_fmt': data_fmt,
                    'consolidado': eh_consolidado,
                    'parcial': eh_parcial,
                    'qtd_horas_reais': qtd_horas_reais,
                    'status_estagio': status_estagio,
                    'temp_med': round(temp_med, 1),
                    'real_med_24h': round(real_med_24h, 0) if real_med_24h is not None else None,
                    'v2_med_24h': round(v2_med_24h, 0),
                    'ons_med_24h': round(ons_med_24h, 0),
                    'real_pico_ponta': round(real_pico_ponta, 0) if real_pico_ponta is not None else None,
                    'v2_pico_ponta': round(v2_pico_ponta, 0),
                    'mape_dia_v2': round(mape_dia_v2, 2) if mape_dia_v2 is not None else None,
                    'mape_dia_ons': round(mape_dia_ons, 2) if mape_dia_ons is not None else None,
                    'div_med_mw': round(abs(v2_med_24h - ons_med_24h), 0)
                })

        series_plotly_reg = {}
        if not df_10d.empty:
            mask_h = df_10d['DataHora'] <= dh_corte_r
            mask_f = df_10d['DataHora'] >= dh_corte_r
            erro_ons = np.where(mask_h, np.abs(df_10d['Carga_Programada_ONS'] - df_10d['Carga_MW']), np.nan)
            erro_v2  = np.where(mask_h, np.abs(df_10d['Pred_Congelada_S3'] - df_10d['Carga_MW']), np.nan)
            div_fut  = np.where(mask_f, np.abs(df_10d['Pred_Congelada_S3'] - df_10d['Carga_Programada_ONS']), np.nan)

            series_plotly_reg = {
                'patamar_v1_oficial': patamar_v1_oficial,
                'tempo':      df_10d['DataHora'].dt.strftime('%Y-%m-%d %H:%M').tolist(),
                'carga_real': serie_para_lista(np.where(mask_h, df_10d['Carga_MW'], np.nan), 1),
                'v2_hist':    serie_para_lista(np.where(mask_h, df_10d['Pred_Congelada_S3'], np.nan), 1),
                'v2_fut':     serie_para_lista(np.where(mask_f, df_10d['Pred_Congelada_S3'], np.nan), 1),
                'prev_ons':   serie_para_lista(df_10d['Carga_Programada_ONS'], 1),
                'patamar_v1': serie_para_lista(df_10d['Patamar_V1'], 1),
                'naive_168h': serie_para_lista(df_10d['Naive_168h'], 1),
                'solar_hist': serie_para_lista(np.where(mask_h, df_10d['Solar_Consolidada_MW'], np.nan), 1),
                'solar_fut':  serie_para_lista(np.where(mask_f, df_10d['Solar_Proj_MW'], np.nan), 1),
                'erro_ons':   serie_para_lista(erro_ons, 1),
                'erro_v2':    serie_para_lista(erro_v2, 1),
                'div_fut':    serie_para_lista(div_fut, 1)
            }

        ufs_regiao_info = []
        meta_reg_ibge = metadados_polos.get('regioes', {}).get(reg, {}).get('estados', {})
        balanco_uf_reg = met_r.get('balanco_renovavel_uf', {})

        for sig_uf, nome_uf_padrao in MAPA_UFS_POR_REGIAO_PADRAO.get(reg, []):
            dados_ibge_uf = meta_reg_ibge.get(nome_uf_padrao, {})
            dados_bal_uf  = balanco_uf_reg.get(nome_uf_padrao, {})
            cidades_uf    = dados_ibge_uf.get('cidades', [])

            ufs_regiao_info.append({
                'sigla_uf': sig_uf,
                'uf_nome': nome_uf_padrao,
                'peso_regional_pct': dados_ibge_uf.get('peso_regional_pct', round(100.0 / max(1, len(MAPA_UFS_POR_REGIAO_PADRAO[reg])), 1)),
                'qtd_polos': dados_bal_uf.get('qtd_polos') or dados_ibge_uf.get('qtd_polos') or len(cidades_uf),
                'painel_png': obter_nome_png_uf(sig_uf),
                'data_apuracao': dados_bal_uf.get('data_apuracao', dia_corte_r.strftime('%d/%m/%Y')),
                'temp_media_c': dados_bal_uf.get('temp_media_c', 0.0),
                'chuva_acum_mm': dados_bal_uf.get('chuva_acum_mm', 0.0),
                'eolica_media_mw': dados_bal_uf.get('eolica_media_mw', 0.0),
                'eolica_pico_mw': dados_bal_uf.get('eolica_pico_mw', 0.0),
                'solar_media_mw': dados_bal_uf.get('solar_media_mw', 0.0),
                'solar_pico_mw': dados_bal_uf.get('solar_pico_mw', 0.0),
                'cidades': cidades_uf
            })

        aud_cob = met_r.get('auditoria_cobertura_30d', {})
        fonte_bench = met_r.get('fonte_benchmark_ons') or met_r.get('versao_prevcarga_benchmark', 'Carga Programada Oficial (ONS)')
        sub_default = 'SUDESTE' if reg == 'CENTRO_OESTE' else reg

        payload_portal['regioes'][reg] = {
            'codigo': reg,
            'nome_exibicao': NOMES_REGIOES_EXIBICAO.get(reg, reg),
            'subsistema_ons': met_r.get('subsistema_ons', sub_default),
            'fator_participacao_pct': met_r.get('fator_participacao_subsistema_pct', 100.0),
            'total_polos': met_r.get('total_polos_monitorados') or metadados_polos.get('regioes', {}).get(reg, {}).get('total_polos', 0),
            'data_inicio_historico': met_r.get('data_inicio_historico'),
            'ultima_atualizacao_ons': dh_str_r,
            'ultima_atualizacao_programada_ons': dt_fim_10d.strftime('%d/%m/%Y %H:%M'),
            'janela_exibicao_dias': qtd_dias_jan_r,
            'qtd_horas_janela': qtd_horas_jan_r,
            'corte_iso': dh_corte_r.strftime('%Y-%m-%d %H:%M:%S'),
            'fonte_benchmark_ons': fonte_bench,
            'fonte_referencia_v1': met_r.get('fonte_referencia_v1', 'Motor V1 Diário (RF 300 Árvores OOS)'),
            'modelo_ensemble': met_r.get('modelo_ensemble', 'RF+XGB'),
            'cobertura_congelada_s3_pct': aud_cob.get('cobertura_congelada_s3_pct'),
            'cobertura_ons_oficial_pct': aud_cob.get('cobertura_ons_oficial_pct'),
            'mape_v2_global': met_r.get('mape_v2_global', 0.0),
            'mae_v2_global': met_r.get('mae_v2_global', 0.0),
            'rmse_v2_global': met_r.get('rmse_v2_global', 0.0),
            'mape_ons_global': met_r.get('mape_ons_global', 0.0),
            'mae_ons_global': met_r.get('mae_ons_global', 0.0),
            'ganho_mae_vs_ons_pct': met_r.get('ganho_mae_vs_ons_pct', 0.0),
            'mape_v2_ponta_18_21h': met_r.get('mape_v2_ponta_18_21h', 0.0),
            'mae_v2_ponta_18_21h': met_r.get('mae_v2_ponta_18_21h', 0.0),
            'mae_ons_ponta_18_21h': met_r.get('mae_ons_ponta_18_21h', 0.0),
            'mape_congelado_s3': aud_cob.get('mape_congelado_s3'),
            'mape_holdout_clima_reanalise': aud_cob.get('mape_holdout_clima_reanalise'),
            'mape_baseline_naive_168h': met_r.get('mape_baseline_naive_168h'),
            'painel_png': cams['painel_png'],
            'ufs': ufs_regiao_info,
            'tabela_10d': tabela_10d_lista,
            'series': series_plotly_reg
        }

    # ------------------------------------------------------------------------
    # 2. CARREGAMENTO DAS SÉRIES HORÁRIAS ESTADUAIS (27 UFs - CLIMA + RENOVÁVEIS)
    # ------------------------------------------------------------------------
    print("\n[2/4] Processando séries horárias estaduais (Clima, Eólica 100m e Solar FV) para as 27 UFs...")

    if os.path.exists(ARQ_CACHE_CLIMA_UF):
        try:
            df_c_uf = pd.read_csv(ARQ_CACHE_CLIMA_UF)
            df_c_uf['DataHora'] = pd.to_datetime(df_c_uf['DataHora']).dt.tz_localize(None).dt.floor('h')
            if 'Sigla_UF' in df_c_uf.columns:
                df_c_uf['Sigla_UF'] = df_c_uf['Sigla_UF'].astype(str).str.upper().str.strip()
        except Exception:
            df_c_uf = pd.DataFrame()
    else:
        df_c_uf = pd.DataFrame()

    if os.path.exists(ARQ_CACHE_GERACAO_UF):
        try:
            df_g_uf = pd.read_csv(ARQ_CACHE_GERACAO_UF)
            df_g_uf['DataHora'] = pd.to_datetime(df_g_uf['DataHora']).dt.tz_localize(None).dt.floor('h')
            if 'Sigla_UF' in df_g_uf.columns:
                df_g_uf['Sigla_UF'] = df_g_uf['Sigla_UF'].astype(str).str.upper().str.strip()
        except Exception:
            df_g_uf = pd.DataFrame()
    else:
        df_g_uf = pd.DataFrame()

    if not df_c_uf.empty:
        for reg, lista_ufs in MAPA_UFS_POR_REGIAO_PADRAO.items():
            marco_r = marcos_janela_por_regiao.get(reg, {
                'corte': ultima_dh_ons_global,
                'inicio': ultima_dh_ons_global.normalize() - pd.Timedelta(days=5),
                'fim': ultima_dh_ons_global.normalize() + pd.Timedelta(days=2, hours=23)
            })
            dh_corte_reg = marco_r['corte']
            dt_ini_uf    = marco_r['inicio']
            dt_fim_uf    = marco_r['fim']

            for sig_uf, nome_uf in lista_ufs:
                if 'Sigla_UF' in df_c_uf.columns:
                    sub_c = df_c_uf[(df_c_uf['Sigla_UF'].astype(str).str.upper() == sig_uf) & (df_c_uf['DataHora'] >= dt_ini_uf) & (df_c_uf['DataHora'] <= dt_fim_uf)].copy()
                elif 'UF_Padrao' in df_c_uf.columns:
                    sub_c = df_c_uf[(df_c_uf['UF_Padrao'].astype(str).str.upper() == nome_uf) & (df_c_uf['DataHora'] >= dt_ini_uf) & (df_c_uf['DataHora'] <= dt_fim_uf)].copy()
                else:
                    sub_c = pd.DataFrame()

                if sub_c.empty:
                    continue

                if not df_g_uf.empty:
                    if 'Sigla_UF' in df_g_uf.columns:
                        sub_g = df_g_uf[(df_g_uf['Sigla_UF'].astype(str).str.upper() == sig_uf) & (df_g_uf['DataHora'] >= dt_ini_uf) & (df_g_uf['DataHora'] <= dt_fim_uf)].copy()
                    elif 'UF_Padrao' in df_g_uf.columns:
                        sub_g = df_g_uf[(df_g_uf['UF_Padrao'].astype(str).str.upper() == nome_uf) & (df_g_uf['DataHora'] >= dt_ini_uf) & (df_g_uf['DataHora'] <= dt_fim_uf)].copy()
                    elif 'nom_estado' in df_g_uf.columns:
                        sub_g = df_g_uf[(df_g_uf['nom_estado'].astype(str).str.upper() == nome_uf) & (df_g_uf['DataHora'] >= dt_ini_uf) & (df_g_uf['DataHora'] <= dt_fim_uf)].copy()
                    else:
                        sub_g = pd.DataFrame(columns=['DataHora', 'Eolica_ONS_MW', 'Solar_ONS_MW'])

                    df_u = pd.merge(sub_c, sub_g[['DataHora', 'Eolica_ONS_MW', 'Solar_ONS_MW']], on='DataHora', how='left')
                else:
                    df_u = sub_c.copy()
                    df_u['Eolica_ONS_MW'] = np.nan
                    df_u['Solar_ONS_MW']  = np.nan

                # Grade horária contínua e preservação de NaN (em paridade com o Script 2)
                df_u = core.reindexar_grade_horaria(df_u, col_tempo='DataHora')
                for col_n in ['Temp_UF', 'Umidade_UF', 'Chuva_UF', 'Vento100_UF', 'Radiacao_UF', 'Nuvens_UF', 'Eolica_ONS_MW', 'Solar_ONS_MW']:
                    if col_n in df_u.columns:
                        df_u[col_n] = pd.to_numeric(df_u[col_n], errors='coerce')

                mh = df_u['DataHora'] <= dh_corte_reg
                mf = df_u['DataHora'] >= dh_corte_reg

                msol = mh & (df_u['Radiacao_UF'] > 15) & (df_u['Solar_ONS_MW'] > 0)
                f_sol = float(df_u.loc[msol, 'Solar_ONS_MW'].sum() / df_u.loc[msol, 'Radiacao_UF'].sum()) if msol.sum() > 5 else 0.0
                df_u['Solar_Proj_MW'] = np.where(df_u['Radiacao_UF'] > 5, df_u['Radiacao_UF'] * f_sol, 0.0) if f_sol > 0 else np.nan

                max_eh = float(df_u.loc[mh, 'Eolica_ONS_MW'].max()) if (mh.sum() > 0 and df_u.loc[mh, 'Eolica_ONS_MW'].notna().any()) else 0.0
                if max_eh > 1.0:
                    denom_e = float(np.maximum(1.0, (df_u.loc[mh, 'Vento100_UF'] ** 2.5)).sum())
                    f_eol = float(df_u.loc[mh, 'Eolica_ONS_MW'].sum() / denom_e) if denom_e > 0 else 0.0
                    df_u['Eolica_Proj_MW'] = np.clip((df_u['Vento100_UF'] ** 2.5) * f_eol, 0.0, max_eh * 1.15)
                else:
                    df_u['Eolica_Proj_MW'] = np.nan

                payload_portal['estados'][sig_uf] = {
                    'sigla_uf': sig_uf,
                    'uf_nome':  nome_uf,
                    'regiao':   reg,
                    'painel_png': obter_nome_png_uf(sig_uf),
                    'tempo':    df_u['DataHora'].dt.strftime('%Y-%m-%d %H:%M').tolist(),
                    'temp_h':   serie_para_lista(np.where(mh, df_u['Temp_UF'], np.nan), 1),
                    'temp_f':   serie_para_lista(np.where(mf, df_u['Temp_UF'], np.nan), 1),
                    'umid_h':   serie_para_lista(np.where(mh, df_u['Umidade_UF'], np.nan), 1),
                    'umid_f':   serie_para_lista(np.where(mf, df_u['Umidade_UF'], np.nan), 1),
                    'chuva_h':  serie_para_lista(np.where(mh, df_u['Chuva_UF'], np.nan), 2),
                    'chuva_f':  serie_para_lista(np.where(mf, df_u['Chuva_UF'], np.nan), 2),
                    'vento_h':  serie_para_lista(np.where(mh, df_u['Vento100_UF'], np.nan), 1),
                    'vento_f':  serie_para_lista(np.where(mf, df_u['Vento100_UF'], np.nan), 1),
                    'eol_h':    serie_para_lista(np.where(mh, df_u['Eolica_ONS_MW'], np.nan), 1),
                    'eol_f':    serie_para_lista(np.where(mf, df_u['Eolica_Proj_MW'], np.nan), 1),
                    'rad_h':    serie_para_lista(np.where(mh, df_u['Radiacao_UF'], np.nan), 1),
                    'rad_f':    serie_para_lista(np.where(mf, df_u['Radiacao_UF'], np.nan), 1),
                    'nuv_h':    serie_para_lista(np.where(mh, df_u['Nuvens_UF'], np.nan), 1),
                    'nuv_f':    serie_para_lista(np.where(mf, df_u['Nuvens_UF'], np.nan), 1),
                    'sol_h':    serie_para_lista(np.where(mh, df_u['Solar_ONS_MW'], np.nan), 1),
                    'sol_f':    serie_para_lista(np.where(mf, df_u['Solar_Proj_MW'], np.nan), 1)
                }

    json_portal_str = json.dumps(payload_portal, ensure_ascii=False)
    json_portal_str_safe = json_portal_str.replace('</', '<\\/')

    print("\n[3/4] Gerando Portal Web Interativo Nacional (index.html com 4 Abas + Seleção Regional/UF)...")
    html_portal_4_abas = montar_portal_interativo_4_abas(payload_portal, json_portal_str_safe)
    salvar_texto_atomico(html_portal_4_abas, ARQ_INDEX_PAGES)
    s3_upload_v2(ARQ_INDEX_PAGES, 'index.html')
    print(f"      -> [OK] Portal Web Nacional (4 Abas + README Revisado) salvo em: {ARQ_INDEX_PAGES}")

    html_preview_email, _ = montar_html_email_smtp(payload_portal, REGIAO_EMAIL_PADRAO, usar_cid_inline=False)
    salvar_texto_atomico(html_preview_email, ARQ_HTML_PREVIEW)
    print(f"      -> [OK] Preview do E-mail Executivo salvo em: {ARQ_HTML_PREVIEW}")

    print("\n[4/4] Verificando credenciais para envio do Report Diário via SMTP...")
    if not (EMAIL_REMETENTE and EMAIL_SENHA and EMAIL_DESTINATARIO):
        print("      [MODO LOCAL / DRY-RUN] Variáveis EMAIL_REMETENTE / EMAIL_SENHA não definidas no ambiente.")
        print(f"      -> Abra '{ARQ_INDEX_PAGES}' no navegador para explorar o Portal Interativo de 4 Abas!")
    else:
        try:
            r_mail = payload_portal['regioes'].get(REGIAO_EMAIL_PADRAO, payload_portal['regioes']['SUL'])
            msg = MIMEMultipart('related')
            assunto = (
                f"[MLOps V2.0 Nacional - {REGIAO_EMAIL_PADRAO}] Report Horário | "
                f"MAPE 24h: {r_mail.get('mape_v2_global', 0.0):.2f}% "
                f"(Ponta: {r_mail.get('mape_v2_ponta_18_21h', 0.0):.2f}%) | "
                f"Dif. vs ONS: {r_mail.get('ganho_mae_vs_ons_pct', 0.0):+.1f}%"
            )
            msg['Subject'] = assunto
            msg['From'] = EMAIL_REMETENTE
            lista_dest = [d.strip() for d in EMAIL_DESTINATARIO.replace(';', ',').split(',') if d.strip()]
            msg['To'] = ", ".join(lista_dest)

            alternativa = MIMEMultipart('alternative')
            msg.attach(alternativa)

            html_email_cid, paineis_cid = montar_html_email_smtp(payload_portal, REGIAO_EMAIL_PADRAO, usar_cid_inline=True)
            alternativa.attach(MIMEText(html_email_cid, 'html', 'utf-8'))

            for cid_id, nome_png, _ in paineis_cid:
                caminho_img = os.path.join(PASTA_DADOS, nome_png)
                if os.path.exists(caminho_img):
                    with open(caminho_img, 'rb') as f_img:
                        dados_bytes = f_img.read()
                    img_inline = MIMEImage(dados_bytes)
                    img_inline.add_header('Content-ID', f'<{cid_id}>')
                    img_inline.add_header('Content-Disposition', 'inline', filename=nome_png)
                    msg.attach(img_inline)

            ssl_ctx = ssl.create_default_context()
            if SMTP_PORT == 465:
                with smtplib.SMTP_SSL(SMTP_SERVER, SMTP_PORT, timeout=45, context=ssl_ctx) as server:
                    server.login(EMAIL_REMETENTE, EMAIL_SENHA)
                    server.sendmail(EMAIL_REMETENTE, lista_dest, msg.as_string())
            else:
                with smtplib.SMTP(SMTP_SERVER, SMTP_PORT, timeout=45) as server:
                    server.ehlo()
                    server.starttls(context=ssl_ctx)
                    server.ehlo()
                    server.login(EMAIL_REMETENTE, EMAIL_SENHA)
                    server.sendmail(EMAIL_REMETENTE, lista_dest, msg.as_string())

            print(f"      -> [SUCESSO SMTP] E-mail executivo enviado para {len(lista_dest)} destinatário(s).")
        except Exception as e:
            print(f"      [ERRO SMTP] Falha ao enviar o e-mail ({type(e).__name__}).")
            raise

    print("\n" + "=" * 88)
    print("[SUCESSO] Script 3/3 concluído! Portal Interativo 'index.html' (4 Abas + README) pronto.")
    print("=" * 88)


if __name__ == '__main__':
    executar_script_3()
