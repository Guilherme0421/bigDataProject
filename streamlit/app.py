import os

import numpy as np
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from sqlalchemy import create_engine
from sqlalchemy.exc import OperationalError, ProgrammingError

NO2_LIMIT = 200.0
CO_8H_LIMIT = 10.0
CORES = {"CO": "#0891b2", "NO2": "#7c3aed", "Temperatura": "#ea580c", "Alerta": "#e11d48"}
REGRAS = {"NO2_1H": "NO₂ horário", "CO_8H": "CO média de 8 h"}

st.set_page_config(page_title="Dashboard | Qualidade do Ar", layout="wide")


@st.cache_resource
def get_engine():
    url = (
        f"postgresql+psycopg2://{os.getenv('POSTGRES_USER', 'admin')}:{os.getenv('POSTGRES_PASSWORD', 'admin')}"
        f"@{os.getenv('POSTGRES_HOST', 'postgres-dw')}:{os.getenv('POSTGRES_PORT', '5432')}"
        f"/{os.getenv('POSTGRES_DB', 'airquality')}"
    )
    return create_engine(url, pool_pre_ping=True)


@st.cache_data(ttl=300)
def carregar_dados():
    engine = get_engine()
    readings = pd.read_sql(
        "SELECT datetime, co, no2, nox, c6h6, temperature, relative_humidity FROM readings ORDER BY datetime",
        engine, parse_dates=["datetime"],
    )
    alerts = pd.read_sql("SELECT * FROM gold_alerts ORDER BY datetime", engine, parse_dates=["datetime"])
    hourly = pd.read_sql("SELECT * FROM gold_hourly_profile ORDER BY hour", engine)
    alerts_month = pd.read_sql("SELECT * FROM vw_alerts_by_month ORDER BY month", engine, parse_dates=["month"])
    return readings, alerts, hourly, alerts_month


def mostrar(fig, altura=450):
    fig.update_layout(height=altura, margin=dict(l=10, r=10, t=50, b=10))
    st.plotly_chart(fig, use_container_width=True)


try:
    readings, alerts, hourly, alerts_month = carregar_dados()
except (OperationalError, ProgrammingError):
    st.error("Não foi possível consultar o PostgreSQL (postgres-dw). Verifique se o contêiner está ativo.")
    st.stop()

if readings.empty:
    st.warning("A tabela readings está vazia. Execute a DAG airquality_pipeline no Airflow.")
    st.stop()

readings["co_8h"] = readings.set_index("datetime")["co"].rolling("8h", min_periods=6).mean().to_numpy()
primeiro_dia = readings["datetime"].min().date()
ultimo_dia = readings["datetime"].max().date()
meses = ["Todo o período"] + [m.strftime("%m/%Y") for m in readings["datetime"].dt.to_period("M").unique()]

with st.sidebar:
    st.markdown("### Dashboard")
    st.caption("Projeto Big Data e NoSQL")
    st.markdown("---")
    modo = st.radio("Buscar por", ["Mês", "Dia específico"], horizontal=True)
    if modo == "Mês":
        mes = st.selectbox("Mês", meses)
    else:
        dia = st.date_input("Dia", value=primeiro_dia, min_value=primeiro_dia, max_value=ultimo_dia,
                            format="DD/MM/YYYY")
    horas = st.slider("Faixa de horário", 0, 23, (0, 23), format="%dh")
    regras = st.multiselect("Tipo de alerta", list(REGRAS), default=list(REGRAS), format_func=REGRAS.get)
    st.markdown("---")
    st.caption(f"Limites (Diretiva 2008/50/CE): NO₂ {NO2_LIMIT:.0f} µg/m³ por hora · "
               f"CO {CO_8H_LIMIT:.0f} mg/m³ na média de 8 h")

if modo == "Mês" and mes == "Todo o período":
    filtro, titulo = pd.Series(True, index=readings.index), "todo o período"
elif modo == "Mês":
    periodo = pd.Period(f"{mes[3:]}-{mes[:2]}", freq="M")
    filtro, titulo = readings["datetime"].dt.to_period("M") == periodo, mes
else:
    filtro, titulo = readings["datetime"].dt.date == dia, dia.strftime("%d/%m/%Y")

filtro &= readings["datetime"].dt.hour.between(*horas)
df = readings[filtro].copy()
eventos = alerts[alerts["datetime"].isin(df["datetime"]) & alerts["rule"].isin(regras)]

if df.empty:
    st.warning("Nenhuma leitura encontrada para os filtros selecionados.")
    st.stop()

df["nivel"] = np.where(df["datetime"].isin(eventos["datetime"]), "Alerta", "Normal")
n_alertas = int((df["nivel"] == "Alerta").sum())

st.title("Dashboard")
st.caption(f"Qualidade do ar · {titulo} · das {horas[0]}h às {horas[1]}h")

c1, c2, c3, c4 = st.columns(4)
c1.metric("CO · média", f"{df['co'].mean():.2f} mg/m³")
c2.metric("NO₂ · média", f"{df['no2'].mean():.0f} µg/m³")
c3.metric("Temperatura média", f"{df['temperature'].mean():.1f} °C")
c4.metric("Leituras em alerta", f"{n_alertas}", f"{100 * n_alertas / len(df):.1f}% das leituras", delta_color="off")

aba1, aba2, aba3 = st.tabs(["Monitoramento", "Exploração", "Eventos"])

with aba1:
    variavel = st.radio("Variável", ["CO", "NO₂", "Temperatura"], horizontal=True, label_visibility="collapsed")
    fig = go.Figure()
    if variavel == "CO":
        fig.add_scatter(x=df["datetime"], y=df["co"], mode="lines", name="CO horário",
                        line=dict(color=CORES["CO"], width=1), opacity=.45)
        fig.add_scatter(x=df["datetime"], y=df["co_8h"], mode="lines", name="Média de 8 h",
                        line=dict(color=CORES["CO"], width=2.5))
        fig.add_hline(y=CO_8H_LIMIT, line_color=CORES["Alerta"], line_dash="dash", annotation_text="Limite")
        fig.update_layout(title="Concentração de CO", yaxis_title="mg/m³")
    elif variavel == "NO₂":
        fig.add_scatter(x=df["datetime"], y=df["no2"], mode="lines", name="NO₂",
                        line=dict(color=CORES["NO2"], width=1.5))
        fig.add_hline(y=NO2_LIMIT, line_color=CORES["Alerta"], line_dash="dash", annotation_text="Limite")
        fig.update_layout(title="Concentração de NO₂", yaxis_title="µg/m³")
    else:
        fig.add_scatter(x=df["datetime"], y=df["temperature"], mode="lines", name="Temperatura",
                        line=dict(color=CORES["Temperatura"], width=1.5))
        fig.update_layout(title="Temperatura", yaxis_title="°C")
    fig.update_layout(hovermode="x unified", legend=dict(orientation="h", y=1.08, x=1, xanchor="right"))
    mostrar(fig, 500)

    with st.expander("Perfil médio por hora do dia (Gold · período completo)"):
        coluna, cor, unidade = {
            "CO": ("avg_co", CORES["CO"], "mg/m³"),
            "NO₂": ("avg_no2", CORES["NO2"], "µg/m³"),
            "Temperatura": ("avg_temperature", CORES["Temperatura"], "°C"),
        }[variavel]
        fig = px.bar(hourly, x="hour", y=coluna, color_discrete_sequence=[cor])
        fig.update_layout(xaxis_title="Hora", yaxis_title=unidade)
        mostrar(fig, 380)

with aba2:
    fig = px.scatter(df, x="temperature", y="co", color="nivel", hover_data=["datetime", "no2"],
                     color_discrete_map={"Normal": CORES["CO"], "Alerta": CORES["Alerta"]},
                     title="Temperatura × CO")
    fig.update_layout(xaxis_title="Temperatura (°C)", yaxis_title="CO (mg/m³)", legend_title="")
    mostrar(fig, 500)

    with st.expander("Correlação entre variáveis"):
        corr = df[["co", "no2", "nox", "c6h6", "temperature", "relative_humidity"]].corr()
        fig = px.imshow(corr, text_auto=".2f", zmin=-1, zmax=1, color_continuous_scale="RdBu_r")
        mostrar(fig, 450)

    with st.expander("Dados filtrados"):
        tabela = df.drop(columns=["co_8h"]).sort_values("datetime", ascending=False)
        st.dataframe(tabela, use_container_width=True, hide_index=True)
        st.download_button("Baixar CSV", tabela.to_csv(index=False).encode("utf-8-sig"),
                           "airquality_dados.csv", "text/csv")

with aba3:
    if len(eventos):
        st.warning(f"{len(eventos)} {'alerta' if len(eventos) == 1 else 'alertas'} para os filtros selecionados.")
    else:
        st.success("Nenhum alerta para os filtros selecionados.")

    por_hora = (
        eventos.assign(hora=eventos["datetime"].dt.hour, regra=eventos["rule"].map(REGRAS))
        .groupby(["hora", "regra"]).size().reset_index(name="alertas")
    )
    fig = px.bar(por_hora, x="hora", y="alertas", color="regra", title="Alertas por hora do dia",
                 color_discrete_map={REGRAS["NO2_1H"]: CORES["NO2"], REGRAS["CO_8H"]: CORES["CO"]})
    fig.update_layout(xaxis_title="Hora", yaxis_title="Quantidade de alertas", legend_title="",
                      xaxis=dict(range=[horas[0] - .5, horas[1] + .5], dtick=1))
    mostrar(fig)

    with st.expander("Lista de alertas"):
        st.dataframe(eventos.sort_values("datetime", ascending=False), use_container_width=True, hide_index=True)

    with st.expander("Alertas por mês (período completo)"):
        mensal = alerts_month[alerts_month["rule"].isin(regras)].assign(regra=lambda d: d["rule"].map(REGRAS))
        fig = px.bar(mensal, x="month", y="alerts", color="regra", barmode="group",
                     color_discrete_map={REGRAS["NO2_1H"]: CORES["NO2"], REGRAS["CO_8H"]: CORES["CO"]})
        fig.update_layout(xaxis_title="", yaxis_title="Quantidade de alertas", legend_title="")
        mostrar(fig, 380)

st.caption("Air Quality Dashboard")
