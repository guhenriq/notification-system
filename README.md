# Sistema de Notificações com RabbitMQ

Sistema de processamento de notificações assíncrono baseado em filas RabbitMQ, implementado em Python com FastAPI e arquitetura em camadas.

## 📋 Visão Geral

O sistema processa notificações (email, SMS, push) através de uma pipeline de workers que garantem confiabilidade e resiliência através de retry automático e Dead Letter Queue (DLQ).

## 🏗️ Arquitetura

### Estrutura do Projeto
```
teste-vr-software/
├── src/
│   ├── api/                    # Camada de API
│   │   ├── config/            # Configuração do FastAPI
│   │   ├── routers/           # Rotas da API
│   │   └── schemas/           # Modelos Pydantic
│   ├── controllers/           # Controladores da aplicação
│   ├── domain/               # Domínio da aplicação
│   │   └── enums/            # Enums do domínio
│   ├── infra/                # Infraestrutura
│   │   ├── providers/        # Provedores externos
│   │   ├── repositories/     # Repositórios de dados
│   │   └── workers/          # Workers de processamento
│   └── services/             # Serviços de negócio
├── tests/                    # Testes unitários
├── main.py                   # Ponto de entrada da aplicação
├── settings.py              # Configurações
└── pyproject.toml           # Dependências do projeto
```

## 🔄 Fluxo de Processamento

### 1. Recebimento da Notificação
- **Endpoint**: `POST /api/notificacao/notificar`
- **Ação**: Recebe notificação e envia para fila de entrada
- **Status**: `RECEBIDO`

### 2. Processamento Inicial (Worker Entry)
- **Fila**: `fila.notificacao.entrada.gustavo`
- **Ação**: Processa mensagem e envia para validação
- **Status**: `PROCESSADO_INTERMEDIARIO`
- **Falha**: Envia para fila de retry

### 3. Validação (Worker Validation)
- **Fila**: `fila.notificacao.validacao.gustavo`
- **Ação**: Valida e simula envio da notificação
- **Status**: `ENVIADO_COM_SUCESSO` ou `FALHA_ENVIO_FINAL`

### 4. Retry (Worker Retry)
- **Fila**: `fila.notificacao.retry.gustavo`
- **Ação**: Reprocessa mensagens que falharam
- **Status**: `REPROCESSADO_COM_SUCESSO` ou `FALHA_FINAL_REPROCESSAMENTO`

### 5. Dead Letter Queue (Worker DLQ)
- **Fila**: `fila.notificacao.dlq.gustavo`
- **Ação**: Processa mensagens que falharam definitivamente
- **Status**: Mantém status de falha

## 📊 Status das Notificações

| Status | Descrição |
|--------|-----------|
| `RECEBIDO` | Notificação recebida e salva |
| `FALHA_PROCESSAMENTO_INICIAL` | Falha no processamento inicial |
| `PROCESSADO_INTERMEDIARIO` | Processamento inicial concluído |
| `FALHA_FINAL_REPROCESSAMENTO` | Falha após tentativas de retry |
| `REPROCESSADO_COM_SUCESSO` | Sucesso após retry |
| `FALHA_ENVIO_FINAL` | Falha no envio final |
| `ENVIADO_COM_SUCESSO` | Notificação enviada com sucesso |

## 🚀 Como Executar

### Pré-requisitos
- Python 3.13+
- RabbitMQ (configurado via CloudAMQP)

### Instalação
```bash
# Clonar o repositório
git clone <repository-url>
cd teste-vr-software

# Instalar dependências
pip install -r requirements.txt .
```

### Execução
```bash
# Executar aplicação completa (API + Workers)
python main.py
```

### Executar apenas a API
```bash
uvicorn src.api.config.app:app --host 0.0.0.0 --port 8000
```

## 📡 API Endpoints

### Enviar Notificação
```http
POST /api/notificacao/notificar
Content-Type: application/json

{
  "mensagemId": "optional-uuid",
  "conteudoMensagem": "Sua notificação aqui",
  "tipoNotificacao": "email|sms|push"
}
```

**Resposta:**
```json
{
  "mensagemId": "uuid",
  "traceId": "uuid"
}
```

### Consultar Status
```http
GET /api/notificacao/status/{trace_id}
```

**Resposta:**
```json
{
  "traceId": "uuid",
  "mensagemId": "uuid",
  "conteudoMensagem": "Sua notificação aqui",
  "tipoNotificacao": "email",
  "status": "ENVIADO_COM_SUCESSO"
}
```

## 🧪 Testes

### Executar Testes
```bash
# Todos os testes
pytest

# Teste específico
pytest tests/test_notification_entry.py -v

# Testes com mais detalhes
pytest -v
```

### Cobertura de Testes
- Teste unitário para função de publicação de mensagens
- Mock completo do RabbitMQ
- Verificação de argumentos e filas corretas

## ⚙️ Configuração

### Variáveis de Ambiente
As configurações estão em `settings.py`:

```python
RABBITMQ_CONNECTION_STRING = 'amqp://user:pass@host:port/vhost'
RABBITMQ_QUEUE_NOTIFICATION_ENTRY = 'fila.notificacao.entrada.gustavo'
RABBITMQ_QUEUE_NOTIFICATION_RETRY = 'fila.notificacao.retry.gustavo'
RABBITMQ_QUEUE_NOTIFICATION_VALIDATION = 'fila.notificacao.validacao.gustavo'
RABBITMQ_QUEUE_NOTIFICATION_DLQ = 'fila.notificacao.dlq.gustavo'
```

## 🔧 Tecnologias Utilizadas

- **Python 3.13**: Linguagem principal
- **FastAPI**: Framework web para API
- **Pydantic**: Validação de dados
- **aio-pika**: Cliente assíncrono para RabbitMQ
- **pytest**: Framework de testes
- **uvicorn**: Servidor ASGI

## 📈 Características

### ✅ Pontos Fortes
- **Arquitetura em camadas**: Separação clara de responsabilidades
- **Processamento assíncrono**: Workers independentes
- **Resiliência**: Sistema de retry e DLQ
- **Testabilidade**: Mocks e testes unitários
- **Escalabilidade**: Workers podem ser escalados independentemente

### 🔄 Padrões Utilizados
- **Clean Architecture**: Separação de domínio, aplicação e infraestrutura
- **Repository Pattern**: Abstração de acesso a dados
- **Worker Pattern**: Processamento assíncrono
- **Dead Letter Queue**: Tratamento de falhas
- **Circuit Breaker**: Simulação de falhas para teste

## 🚨 Monitoramento

O sistema inclui logs detalhados para monitoramento:
- Status de cada worker
- Processamento de mensagens
- Falhas e retries
- Conexões com RabbitMQ

## 📝 Logs de Exemplo

```
🚀 Iniciando aplicação...
✅ API iniciada
✅ Worker de entrada iniciado
✅ Worker de retry iniciado
✅ Worker de validação iniciado
✅ Worker de DLQ iniciado
📨 Mensagem recebida: {"traceId": "uuid", "conteudoMensagem": "..."}
✅ Mensagem processada com sucesso: uuid
```
