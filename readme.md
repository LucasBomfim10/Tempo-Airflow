# 🌦️ Pipeline ETL com Apache Airflow e Docker

## 📌 Objetivo do Projeto

Este projeto implementa um pipeline ETL automatizado utilizando Apache Airflow executando em ambiente Docker.

O pipeline consome dados climáticos da API OpenWeather, realiza transformação dos dados e persiste as informações em um banco SQLite.

O objetivo principal foi aprender e consolidar conhecimentos em:

* Orquestração de workflows com Airflow
* Execução de pipelines em ambiente Docker
* Consumo de API externa
* Uso de Connections no Airflow
* Estruturação de projeto ETL
* Conceitos de scheduler e DAG

---

## 🧱 Arquitetura

O projeto roda em containers Docker utilizando o docker-compose oficial do Apache Airflow.

Serviços executados:

* airflow-webserver
* airflow-scheduler
* postgres
* redis

O scheduler é responsável por monitorar e executar a DAG conforme o agendamento definido.

Fluxo da pipeline:

Extração → Transformação → Carga

---

## 🔄 Estrutura da DAG

A DAG open_api_dag executa diariamente e é composta por três tasks:

### 1️⃣ Extrai Dados

* Consome a API OpenWeather
* Utiliza HttpHook
* Usa Airflow Connection para armazenar a chave da API
* Retorna dados via XCom automático (TaskFlow API)

### 2️⃣ Transforma Dados

* Converte temperatura de Kelvin para Celsius
* Seleciona campos relevantes
* Estrutura dados para persistência

### 3️⃣ Carrega Dados

* Cria tabela caso não exista
* Insere registros no SQLite
* Usa executemany para melhor performance

---

## 🔐 Gerenciamento de Credenciais

A chave da API não está hardcoded no código.

Ela é armazenada como Airflow Connection:

Connection ID: openweather_api
Connection Type: HTTP
Host: api.openweathermap.org
Extra:
{
"api_key": "SUA_CHAVE"
}

Isso demonstra uso adequado de gerenciamento de credenciais em pipelines.

---

## 🐳 Execução com Docker

Subir o ambiente:

docker compose up -d

Inicializar banco (primeira execução apenas):

docker compose up airflow-init

Acessar interface:

http://localhost:8080

Login padrão:
airflow / airflow

---

## 🧠 Conceitos Aplicados

* Orquestração de pipelines
* Scheduler vs Webserver
* XCom automático via TaskFlow API
* Containers Docker
* Volumes persistentes
* Comunicação entre containers
* HTTP Hook
* ETL modular

---

## 📂 Estrutura do Projeto

dags/
main.py

docker-compose.yml
.env (opcional)
README.md

---

## 📊 Melhorias Futuras

* Substituir SQLite por PostgreSQL
* Persistir dados em volume dedicado
* Implementar validação de schema
* Deploy em VM na nuvem
* Adicionar logs estruturados
* Implementar testes unitários nas transformações

---

## 🎯 Objetivo Profissional

Este projeto foi desenvolvido com foco em aprendizado prático de orquestração de dados utilizando Airflow em ambiente conteinerizado.

Demonstra capacidade de:

* Estruturar pipelines reais
* Resolver problemas de configuração
* Trabalhar com Docker
* Utilizar boas práticas de organização

---

## 📌 Tecnologias Utilizadas

* Python
* Apache Airflow
* Docker
* Docker Compose
* SQLite
* OpenWeather API

---

## 🚀 Como Executar a DAG Manualmente

1. Subir containers com docker compose up -d
2. Acessar a interface
3. Ativar a DAG
4. Clicar em Trigger DAG

---

## 📎 Observações

O projeto foi desenvolvido em ambiente local para fins de aprendizado.

Em ambiente produtivo, o Airflow deve ser executado em servidor dedicado ou ambiente cloud para garantir execução contínua.

---

Desenvolvido como projeto de estudo para consolidação de conhecimentos em Engenharia de Dados.
