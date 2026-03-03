from airflow.decorators import dag, task
from airflow.providers.http.hooks.http import HttpHook
from datetime import datetime, timedelta
import sqlite3

@dag(
    dag_id="open_api_dag",
    start_date=datetime(2025, 2, 25),
    schedule=timedelta(days=1),
    catchup=False,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(minutes=1)
    },
    tags=["estudo", "api", "weather"]
)
def open_api_pipeline():

    @task
    def extrai_dados():

        hook = HttpHook(method="GET", http_conn_id="openweather_api")
        conn = hook.get_connection("openweather_api")
        api_key = conn.extra_dejson.get("api_key")

        cidades = [
            "São Paulo", "Rio de Janeiro", "Belo Horizonte",
            "Curitiba", "Porto Alegre", "Brasília",
            "Salvador", "Fortaleza", "Recife", "Manaus"
        ]

        dados = []

        for cidade in cidades:
            endpoint = f"/data/2.5/weather?q={cidade}&appid={api_key}"
            response = hook.run(endpoint)

            if response.status_code == 200:
                dados.append(response.json())
            else:
                print(f"Erro ao buscar {cidade}")

        return dados


    @task
    def transforma_dados(dados_climaticos):

        dados_transformados = []

        for dado in dados_climaticos:
            cidade = dado["name"]
            temperatura = round(dado["main"]["temp"] - 273.15, 2)
            umidade = dado["main"]["humidity"]
            descricao = dado["weather"][0]["description"]
            tempo = datetime.fromtimestamp(dado["dt"]).strftime("%Y-%m-%d %H:%M:%S")

            dados_transformados.append(
                (cidade, temperatura, umidade, descricao, tempo)
            )

        return dados_transformados


    @task
    def carrega_dados(dados_transformados):

        conn = sqlite3.connect("/opt/airflow/dags/dados_climaticos.db")
        cursor = conn.cursor()

        cursor.execute("""
            CREATE TABLE IF NOT EXISTS dados_climaticos (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                cidade TEXT,
                temperatura REAL,
                umidade INTEGER,
                descricao TEXT,
                tempo TEXT
            )
        """)

        cursor.executemany(
            "INSERT INTO dados_climaticos (cidade, temperatura, umidade, descricao, tempo) VALUES (?, ?, ?, ?, ?)",
            dados_transformados
        )

        conn.commit()
        conn.close()


    dados_extraidos = extrai_dados()
    dados_transformados = transforma_dados(dados_extraidos)
    carrega_dados(dados_transformados)


dag = open_api_pipeline()