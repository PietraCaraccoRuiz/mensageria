# Sistema de Mensageria Distribuída com Relógio Lógico de Lamport

Projeto acadêmico desenvolvido sobre as classes RTSP/RTP existentes, implementando um sistema de mensageria distribuída com carimbo lógico de tempo, suporte a unicast, multicast e broadcast, criptografia e log de auditoria.

Baseado nos conceitos das seções **17.4, 17.5 e 17.6** do livro Deitel (sincronização, produtor-consumidor e monitores).

---

## Índice

- [Estrutura do Projeto](#estrutura-do-projeto)
- [Pré-requisitos](#pré-requisitos)
- [Instalação](#instalação)
- [Como Rodar os Testes](#como-rodar-os-testes)
- [Como Rodar o Demo de Mensageria](#como-rodar-o-demo-de-mensageria)
- [Como Rodar o Servidor + Cliente RTSP Integrado](#como-rodar-o-servidor--cliente-rtsp-integrado)
- [Entendendo o Log Gerado](#entendendo-o-log-gerado)
- [Arquitetura e Decisões de Projeto](#arquitetura-e-decisões-de-projeto)
- [Protocolo de Testes](#protocolo-de-testes)
- [Resultados dos Testes Executados](#resultados-dos-testes-executados)
- [Problemas Comuns](#problemas-comuns)

---

## Estrutura do Projeto

```
meu_projeto/
│
├── lamport_clock.py            # Relógio lógico de Lamport (thread-safe)
├── logger.py                   # Logger de auditoria em arquivo .log
├── message_buffer.py           # Buffer de mensagens (unicast/multicast/broadcast)
├── crypto_stub.py              # Stub de criptografia (substituir pela classe real)
│
├── ServerWorker_integrated.py  # ServerWorker original + integração com MessageBuffer
├── Server_integrated.py        # Server original + integração com MessageBuffer
│
├── VideoStream.py              # Leitura de frames MJPEG (original)
├── RtpPacket.py                # Empacotamento RTP (original)
│
├── test_buffer.py              # 11 testes unitários do sistema de mensageria
├── demo.py                     # Demo interativo do sistema de mensageria
│
├── video.mjpeg                 # Arquivo de vídeo para streaming
└── messages.log                # Gerado automaticamente ao rodar
```

---

## Pré-requisitos

- **Python 3.8 ou superior**
- **pip** (gerenciador de pacotes do Python)
- Sistema operacional: Windows, macOS ou Linux

Para verificar se já tem o Python instalado, abra o terminal e digite:

```bash
python --version
```

ou

```bash
python3 --version
```

Se aparecer `Python 3.x.x`, está pronto. Se não tiver, baixe em [python.org/downloads](https://python.org/downloads).

> **Windows:** durante a instalação, marque obrigatoriamente a opção **"Add Python to PATH"**.

---

## Instalação

### 1. Clone ou baixe o projeto

**Opção A — via Git:**
```bash
git clone https://github.com/SEU_USUARIO/mensageria-distribuida.git
cd mensageria-distribuida
```

**Opção B — manual:**
Coloque todos os arquivos listados em [Estrutura do Projeto](#estrutura-do-projeto) dentro de uma mesma pasta.

### 2. (Opcional) Crie um ambiente virtual

Recomendado para não misturar dependências com outros projetos:

```bash
# Criar
python -m venv venv

# Ativar no Linux/Mac
source venv/bin/activate

# Ativar no Windows
venv\Scripts\activate
```

### 3. Instale as dependências

O sistema de mensageria em si usa apenas a biblioteca padrão do Python (sem instalação extra). Para rodar o cliente RTSP com interface gráfica, instale:

```bash
pip install Pillow
```

---

## Como Rodar os Testes

Os testes unitários cobrem todas as funcionalidades do sistema de mensageria. Rode com:

```bash
python -m unittest test_buffer -v
```

**Saída esperada:**

```
test_tick_increments ... ok
test_update_local_wins ... ok
test_update_takes_max ... ok
test_TC01_unicast_delivery ... TC01 PASS — Unicast Alice->Bob ok
test_TC02_multicast_only_channel_members ... TC02 PASS — Multicast canal 'noticias' ok
test_TC03_broadcast_all_except_producer ... TC03 PASS — Broadcast ok
test_TC04_timestamps_are_ordered ... TC04 PASS — Ordenação Lamport ok
test_TC05_crypto_encrypts_in_buffer ... TC05 PASS — Criptografia no buffer ok
test_TC06_log_file_written ... TC06 PASS — Log gerado corretamente
test_TC07_thread_safety ... TC07 PASS — Thread-safety ok (15 msgs recebidas)
test_TC08_unknown_target_does_not_crash ... TC08 PASS

Ran 11 tests in 0.01s   OK
```

Se todos mostram `ok` no final, o sistema está funcionando corretamente.

---

## Como Rodar o Demo de Mensageria

O demo mostra unicast, multicast e broadcast em ação, sem precisar do servidor RTSP.

Crie um arquivo `demo.py` na pasta do projeto com o seguinte conteúdo:

```python
from message_buffer import MessageBuffer
from crypto_stub import CryptoStub

buffer = MessageBuffer()
crypto = CryptoStub()

def callback(msg, producer):
    print("  RECEBIDO | de={} ts={} msg={}".format(
          producer, msg['timestamp'], msg['raw']))

buffer.register_client("Alice", callback)
buffer.register_client("Bob",   callback)
buffer.register_client("Carol", callback)

buffer.join_channel("Bob",   "noticias")
buffer.join_channel("Carol", "noticias")

print("\n=== UNICAST: Alice -> Bob ===")
buffer.send_unicast("Alice", "Bob", "Oi Bob!", crypto)

print("\n=== MULTICAST: Alice -> canal noticias ===")
buffer.send_multicast("Alice", "noticias", "Noticia importante!", crypto)

print("\n=== BROADCAST: Carol -> todos ===")
buffer.send_broadcast("Carol", "Ola a todos!", crypto)

print("\n=== CONTEÚDO DO LOG (messages.log) ===")
with open("messages.log") as f:
    print(f.read())
```

Execute:

```bash
python demo.py
```

**Saída esperada:**

```
[BUFFER] Cliente 'Alice' registrado.
[BUFFER] Cliente 'Bob' registrado.
[BUFFER] Cliente 'Carol' registrado.
[BUFFER] 'Bob' entrou no canal 'noticias'.
[BUFFER] 'Carol' entrou no canal 'noticias'.

=== UNICAST: Alice -> Bob ===
  RECEBIDO | de=Alice ts=2 msg=Oi Bob!

=== MULTICAST: Alice -> canal noticias ===
  RECEBIDO | de=Alice ts=4 msg=Noticia importante!
  RECEBIDO | de=Alice ts=6 msg=Noticia importante!

=== BROADCAST: Carol -> todos ===
  RECEBIDO | de=Carol ts=8 msg=Ola a todos!
  RECEBIDO | de=Carol ts=10 msg=Ola a todos!

=== CONTEÚDO DO LOG (messages.log) ===
[PRODUCED] ts=1 | from=Alice | to=Bob | ...
[CONSUMED] ts=2 | consumer=Bob | from=Alice | ...
...
```

---

## Como Rodar o Servidor + Cliente RTSP Integrado

O servidor original foi escrito em Python 2. É necessário converter para Python 3 antes de rodar.

### Passo 1 — Converter arquivos Python 2 para Python 3

```bash
pip install 2to3
2to3 -w VideoStream.py RtpPacket.py
```

Isso modifica os arquivos no lugar. Os originais ficam salvos com extensão `.bak`.

### Passo 2 — Garantir que o arquivo de vídeo está na pasta

O arquivo `video.mjpeg` (ou `video3.mjpeg`) deve estar na mesma pasta que os scripts. O servidor vai procurar pelo nome configurado no `ClientLauncher.py` (padrão: `movie.Mjpeg`).

Renomeie um dos arquivos de vídeo se necessário:

```bash
# Linux/Mac
cp video.mjpeg movie.Mjpeg

# Windows
copy video.mjpeg movie.Mjpeg
```

### Passo 3 — Abrir dois terminais na pasta do projeto

**Terminal 1 — Servidor:**

```bash
python Server_integrated.py
```

Você verá:
```
[BUFFER] Cliente 'server' registrado.
RTSP Listening for incoming requests on port 25000...
```

**Terminal 2 — Cliente:**

```bash
python ClientLauncher.py
```

Uma janela gráfica vai abrir com os botões Setup, Play, Pause e Teardown.

### Passo 4 — Usar a interface

1. Clique em **Setup** — estabelece a sessão RTSP
2. Clique em **Play** — inicia o streaming de vídeo
3. Clique em **Pause** — pausa o streaming
4. Clique em **Teardown** — encerra a sessão e fecha a janela

### Passo 5 — Verificar o log

Após usar a interface, abra o arquivo `messages.log` na pasta do projeto. Você verá os registros de cada frame enviado, cada requisição RTSP e cada conexão/desconexão de cliente.

---

## Entendendo o Log Gerado

O arquivo `messages.log` é gerado automaticamente. Cada linha tem o seguinte formato:

```
[PRODUCED] ts=3 | from=server | to=client_127.0.0.1:50432 | time=2026-04-27T10:23:01 | msg=RTP_FRAME:1
[CONSUMED] ts=4 | consumer=client_127.0.0.1:50432 | from=server | time=2026-04-27T10:23:01 | msg=RTP_FRAME:1
```

| Campo | Significado |
|---|---|
| `ts` | Timestamp lógico de Lamport (garante ordenação) |
| `from` | Quem produziu a mensagem |
| `to` | Destinatário (nome, `canal:X` ou `BROADCAST`) |
| `consumer` | Quem consumiu a mensagem |
| `time` | Horário real do sistema (ISO 8601) |
| `msg` | Conteúdo da mensagem (já descriptografado) |

---

## Arquitetura e Decisões de Projeto

### Relógio de Lamport (seção 17.4 — sincronização)

Cada mensagem recebe um timestamp lógico gerado por `LamportClock.tick()`. O relógio é incrementado a cada envio e atualizado com `max(local, recebido) + 1` ao receber mensagens externas, garantindo ordenação causal entre eventos distribuídos.

### Produtor-Consumidor (seção 17.5)

O `MessageBuffer` separa claramente produção (`send_unicast`, `send_multicast`, `send_broadcast`) do consumo (callbacks registrados por cada cliente). O buffer armazena todas as mensagens produzidas, e a entrega ao consumidor é registrada no log com um segundo timestamp de Lamport.

### Thread-safety com Lock (seção 17.6 — monitores)

Todas as operações críticas sobre o estado interno do buffer (lista de clientes, canais e mensagens) são protegidas por `threading.Lock()`. Isso age como um monitor, garantindo exclusão mútua sem deadlock.

### Integração com RTSP/RTP

O `ServerWorker_integrated.py` mantém 100% da lógica original de streaming e adiciona três pontos de integração com o `MessageBuffer`:
- Registro do cliente ao conectar
- Log de cada requisição RTSP como unicast
- Log de cada frame RTP enviado como unicast servidor → cliente
- Broadcast de desconexão no TEARDOWN

---

## Protocolo de Testes

| ID | Descrição | Critério de Aceite |
|---|---|---|
| TC-L1 | Tick sempre incrementa o relógio | `t2 > t1` após dois ticks consecutivos |
| TC-L2 | Update usa `max(local, recebido) + 1` | Relógio local=1, recebido=10 → resultado=11 |
| TC-L3 | Update quando local é maior | Relógio local=5, recebido=2 → resultado=6 |
| TC01 | Unicast entrega só ao destinatário | Bob recebe, Carol não recebe |
| TC02 | Multicast entrega só a membros do canal | Bob e Carol recebem, Alice (produtora) não |
| TC03 | Broadcast entrega a todos exceto produtor | Alice e Bob recebem, Carol (produtora) não |
| TC04 | Timestamps de Lamport são crescentes | `ts(msg1) < ts(msg2)` para mensagens em sequência |
| TC05 | Conteúdo cifrado no buffer, raw preservado | `buffer._buffer[-1]["content"] != "segredo"` e `raw == "segredo"` |
| TC06 | Log registra PRODUCED e CONSUMED | Arquivo `.log` contém `from=Alice` e `consumer=Bob` |
| TC07 | Thread-safety com produtores simultâneos | 3 threads simultâneas, 0 erros, 10 mensagens recebidas por Bob |
| TC08 | Unicast para cliente inexistente não quebra | Nenhuma exceção lançada |

---

## Resultados dos Testes Executados

Executado em: **Python 3.12.3**

```
test_tick_increments (TestLamportClock) ... ok
test_update_local_wins (TestLamportClock) ... ok
test_update_takes_max (TestLamportClock) ... ok
test_TC01_unicast_delivery (TestMessageBuffer) ... TC01 PASS — Unicast Alice->Bob ok
test_TC02_multicast_only_channel_members (TestMessageBuffer) ... TC02 PASS — Multicast canal 'noticias' ok
test_TC03_broadcast_all_except_producer (TestMessageBuffer) ... TC03 PASS — Broadcast ok
test_TC04_timestamps_are_ordered (TestMessageBuffer) ... TC04 PASS — Ordenação Lamport ok
test_TC05_crypto_encrypts_in_buffer (TestMessageBuffer) ... TC05 PASS — Criptografia no buffer ok
test_TC06_log_file_written (TestMessageBuffer) ... TC06 PASS — Log gerado corretamente
test_TC07_thread_safety (TestMessageBuffer) ... TC07 PASS — Thread-safety ok (15 msgs recebidas)
test_TC08_unknown_target_does_not_crash (TestMessageBuffer) ... TC08 PASS

----------------------------------------------------------------------
Ran 11 tests in 0.01s

OK
```

**Resultado: 11/11 testes passando.**

---

## Problemas Comuns

**`ModuleNotFoundError: No module named 'message_buffer'`**
Todos os arquivos `.py` precisam estar na mesma pasta. Verifique se está rodando o comando de dentro da pasta correta com `cd caminho/da/pasta`.

**`SyntaxError: Missing parentheses in call to 'print'`**
Os arquivos originais (`VideoStream.py`, `RtpPacket.py`) são Python 2. Rode a conversão:
```bash
2to3 -w VideoStream.py RtpPacket.py
```

**`FileNotFoundError: movie.Mjpeg`**
O arquivo de vídeo precisa ter exatamente o nome `movie.Mjpeg` (com M maiúsculo). Renomeie o `video.mjpeg`:
```bash
cp video.mjpeg movie.Mjpeg
```

**`OSError: [Errno 98] Address already in use`**
A porta 25000 já está em uso. Encerre o servidor anterior com `Ctrl+C` e aguarde alguns segundos antes de rodar novamente.

**`pip install` não funciona no Windows**
Use `py -m pip install Pillow` em vez de `pip install Pillow`.

---

## Referências

- Deitel, P. & Deitel, H. — *Java: How to Program* — Cap. 17 (Multithreading e Concorrência)
- Lamport, L. (1978) — *Time, Clocks, and the Ordering of Events in a Distributed System*
- RFC 2326 — Real Time Streaming Protocol (RTSP)
- RFC 3550 — RTP: A Transport Protocol for Real-Time Applications