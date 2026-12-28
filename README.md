# Ретранслятор Token Harbor

Модуль принимает OpenAI-совместимые запросы и пересылает их в
`https://tokenharbor.ai`. Ключ API передаётся клиентом в заголовке
`Authorization: Bearer <ключ>`. Своей веб-панели и админки нет.

## Запуск под панелью

Модуль объявляется в `conf.yaml` раннера:

```yaml
modules:
  - repo: https://github.com/koti162tyt/retro-slave-module.git
```

Раннер клонирует репозиторий и запускает `relay.py`. Внешний порт занимает
панель. Модуль получает локальный порт через `PANEL_MODULE_PORT` и слушает
только `127.0.0.1`.

Для модуля с ключом `retro-slave-module` путь будет таким:

```
POST /m/retro-slave-module/v1/chat/completions
Authorization: Bearer <ключ Token Harbor>
```

В `module.yaml` задано `public: true`, поэтому панель пропускает запросы без
своей админской авторизации. Клиентский заголовок `Authorization` передаётся
в Token Harbor без изменений. Токен панели внешнему клиенту не нужен.

Осторожно: модуль доступен всем, кто знает адрес. Он не проверяет ключ сам,
а передаёт его в Token Harbor; поэтому любой запрос расходует API-ключ того,
кто его отправил.

Внутри панели другие модули могут обращаться к ретранслятору через шину.
Например, `gh-tg-ai-module` берёт ответы модели так:

```
POST {PANEL_URL}/link/call/retro-slave-module/v1/chat/completions
X-Panel-Token: <PANEL_INTERNAL_TOKEN>
X-Panel-Module: gh-tg-ai-module
Authorization: Bearer <ключ Token Harbor>
Content-Type: application/json
```

Панель проверяет `X-Panel-Token`, убирает префикс `/link/call/retro-slave-module`
и переправляет запрос на локальный порт ретранслятора. Заголовок
`Authorization` доходит до Token Harbor без изменений; тело запроса и ответ
передаются целиком. Заголовки `X-Panel-*` и параметр `panel_token` в
Token Harbor не пересылаются.

## Локальные пути модуля

| Метод | Путь | Назначение |
|---|---|---|
| `GET` | `/health` | проверка, что процесс отвечает |
| `GET` | `/stats` | счётчики запросов, ошибок и время работы |
| любые, включая `HEAD` | `/{path}` | пересылка запроса в Token Harbor |

Ответ передаётся потоком и на участке «модуль → Token Harbor», и через
прокси `collibri`: оба читают тело через `read1()` и отдают куски сразу,
поэтому SSE-стрим (`stream: true`) работает.

## Зависимости

Внешних зависимостей нет: модуль работает на стандартной библиотеке
Python. Устанавливать пакеты и иметь доступ к PyPI не нужно.

## Проверка

Офлайн, без токенов и сети — upstream Token Harbor подменяется заглушкой:

```bash
python -m py_compile relay.py check_api.py
python check_api.py
```

Эти же команды объявлены в `checks` в `module.yaml` и запускаются
workflow `.github/workflows/ci.yml` на Python 3.11 и 3.12.