# ws

WebSocket-пакет поверх [gin](https://github.com/gin-gonic/gin) + [gorilla/websocket](https://github.com/gorilla/websocket).

## Установка

```bash
go get github.com/exgamer/gosdk-websocket-core
```

Пакет `ws`: `import ws "github.com/exgamer/gosdk-websocket-core"`.

Три понятия:
- **Hub** — комната: управляет подключениями, рассылает события всем клиентам
- **Client** — одно соединение
- **Server** — HTTP→WS апгрейдер, привязывает маршруты к роутеру

---

## Push-only маршрут (клиент только слушает)

Самый распространённый сценарий: сервер пушит события, клиент ничего не шлёт.

```go
hub := ws.NewHub(ctx)
server := ws.NewServer(router, ws.Config{})

// одна строка — маршрут готов
server.Serve("/ws/v1/cities", hub)
```

---

## Middleware и аутентификация

`NewServer` принимает `gin.IRouter` — можно передать `*gin.RouterGroup` с уже навешанными middleware.

```go
wsGroup := router.Group("/ws")
wsGroup.Use(middleware.AuthMiddleware())   // проверяет JWT, кладёт user_id через c.Set
wsGroup.Use(middleware.LoggerMiddleware())

server := ws.NewServer(wsGroup, ws.Config{})
```

В `ServeFunc` gin.Context доступен в `onConnect` — middleware-значения уже установлены:

```go
server.Handle("/v1/chat", server.ServeFunc(hub, func(c *gin.Context, client *ws.Client) func([]byte) {
    userID := c.GetString("user_id") // установлен middleware.AuthMiddleware
    return func(raw []byte) {
        // обработка сообщений от аутентифицированного пользователя
    }
}))
```

Из сервисного слоя шлём события:

```go
func (s *Service) Create(ctx context.Context, model *City) (*City, error) {
    model, err := s.repository.Create(ctx, model)
    if err != nil {
        return nil, err
    }
    s.hub.Publish("city.created", model) // все подключённые клиенты получат событие
    return model, nil
}
```

`hub.Publish` сам маршалит конверт `{"type":"...","data":...}` и рассылает всем.

`ServeFunc(hub, nil)` и `onConnect`, вернувший `nil`, — входящие сообщения игнорируются, как в `Serve` (с v1.2.0; раньше
рассылались всем клиентам хаба). Переслать всем — явно: `client.Hub().Broadcast(raw)` в своём обработчике.
Паника в `onConnect` перехватывается: клиент закрывается с кодом `1011`, снимается с хаба, вызывается `OnDisconnect`,
в лог — запись о панике.

---

## Маршрут с обработкой входящих сообщений

Когда клиент тоже должен что-то отправлять на сервер.

```go
server.Handle("/ws/v1/chat", server.ServeFunc(hub, func(c *gin.Context, client *ws.Client) func([]byte) {
    // вызывается один раз при подключении
    return func(raw []byte) {
        // вызывается на каждое сообщение от этого клиента
        var msg ws.Message
        json.Unmarshal(raw, &msg)

        switch msg.Type {
        case "ping":
            client.Publish("pong", nil)         // ответ только этому клиенту
        case "chat.message":
            client.Hub().Broadcast(raw)          // переслать всем
        }
    }
}))
```

---

## Клиент (JavaScript)

> Сервер может упаковать несколько сообщений в один WebSocket-фрейм через `\n`.
> Разбивай каждый фрейм на строки перед парсингом.

```js
const ws = new WebSocket('ws://localhost:8080/ws/v1/cities')

ws.onmessage = (event) => {
    for (const line of event.data.split('\n')) {
        if (!line) continue
        const msg = JSON.parse(line)

        switch (msg.type) {
            case 'city.created':
                console.log('new city:', msg.data)
                break
            case 'city.updated':
                console.log('updated city:', msg.data)
                break
            case 'city.deleted':
                console.log('deleted city id:', msg.data.id)
                break
        }
    }
}
```

---

## Тестовый клиент

В корне пакета лежит `socket-test.html` — готовая страница для ручного тестирования сокетов в браузере.

Открыть локально:
```bash
open socket-test.html   # macOS
# или просто перетащить файл в браузер
```

Возможности:
- Два таба: push-only маршрут и интерактивный
- Поле `Authorization: Bearer <token>` — перед подключением делает preflight HTTP GET, чтобы показать реальный HTTP-статус (401, 403 и т.д.)
- Токен автоматически добавляется в URL как `?token=` (браузер не поддерживает кастомные WS-заголовки)
- Расшифровка кодов закрытия соединения (код 1006 — сервер отклонил апгрейд)
- Цветной лог событий по типу (`city.created`, `city.updated`, `city.deleted` и др.)

---

## Отладка (wscat)

```bash
wscat -c ws://localhost:8080/ws/v1/cities

# после REST POST /cities все клиенты получат:
< {"type":"city.created","data":{"id":1,"name":"Алматы","status":1}}

# после REST PUT /cities/1:
< {"type":"city.updated","data":{"id":1,"name":"Алматы updated","status":1}}

# после REST DELETE /cities/1:
< {"type":"city.deleted","data":{"id":1}}
```

---

## Config

| Поле              | Тип                                 | По умолчанию | Описание                                                        |
|-------------------|-------------------------------------|--------------|-----------------------------------------------------------------|
| `AllowedOrigins`  | `[]string`                          | `nil`        | Разрешённые Origin (точное совпадение); nil или пустой — только свой хост и клиенты без Origin; любой сайт — только явно `[]string{ws.AnyOrigin}` (`"*"`, с WARN в лог) |
| `StrictOrigin`    | `bool`                              | `false`      | Оставлено для совместимости, с v1.2.0 ни на что не влияет: проверка своего хоста — по умолчанию (env `WS_STRICT_ORIGIN` не читается) |
| `ReadBufferSize`  | `int`                               | `1024`       | Размер буфера чтения (байт)                                     |
| `WriteBufferSize` | `int`                               | `1024`       | Размер буфера записи (байт)                                     |
| `WriteWait`       | `time.Duration`                     | `10s`        | Таймаут записи одного сообщения и close-кадра                   |
| `PongWait`        | `time.Duration`                     | `60s`        | Сколько ждать любого входящего кадра (в т.ч. pong) до обрыва    |
| `PingPeriod`      | `time.Duration`                     | `54s`        | Период ping; `PingPeriod >= PongWait` → `PongWait*9/10`         |
| `OnDisconnect`    | `func(*ws.Client, ws.DisconnectReason)` | `nil`    | Колбэк отключения клиента, см. ниже                             |

> ⚠️ **Origin (с v1.2.0).** Пустой `AllowedOrigins` пропускает только свой хост (хост Origin = Host запроса, с портом)
> и клиентов без Origin (не браузер) — защита от cross-site WebSocket hijacking: страница злоумышленника не откроет
> соединение с cookie пользователя. Фронтенд на другом домене — перечислите его в `AllowedOrigins`
> (`[]string{"https://app.example.com"}`). Любой сайт — только явно `[]string{ws.AnyOrigin}`; `NewServer` пишет
> об этом WARN в лог. За прокси, переписывающим `Host` (gateway: `req.Host = target.Host`), свой хост — и первое
> значение `X-Forwarded-Host`, если TCP-адрес запроса доверенный: частные сети, loopback и `100.64.0.0/10` (тот же
> список, что доверенные прокси http-core); с публичного адреса заголовок не учитывается.

Ноль и отрицательные значения таймаутов — значения по умолчанию (как в v1.0.4). `ws.NewClient(hub, conn)` всегда создаёт клиента со значениями по умолчанию и без `OnDisconnect`; клиенты из `Serve`/`ServeFunc` получают настройки своего `Server`.

---

## Таймауты и ping

Сервер шлёт ping каждые `PingPeriod`; если за `PongWait` от клиента не пришло ни одного кадра (браузер отвечает на ping сам), соединение считается оборванным и закрывается.

```go
server := ws.NewServer(router, ws.Config{
    PingPeriod: 30 * time.Second,
    PongWait:   130 * time.Second,
})
```

---

## Отключение клиента: `OnDisconnect`

Вызывается ровно один раз на клиента — после закрытия соединения и снятия клиента с хаба, из горутины чтения этого клиента. Долгую работу из колбэка выносите в свою горутину.

```go
server := ws.NewServer(router, ws.Config{
    OnDisconnect: func(client *ws.Client, r ws.DisconnectReason) {
        userID, _ := client.Get("user_id")
        log.Printf("disconnect user=%v code=%d text=%q by_server=%t err=%v", userID, r.Code, r.Text, r.ByServer, r.Err)
    },
})
```

| Причина                                   | `Code`               | `ByServer` | `Err`          |
|-------------------------------------------|----------------------|------------|----------------|
| клиент прислал close-кадр                 | код клиента, `Text`  | `false`    | `nil`          |
| `client.Close(code, text)`                | `code`, `text`       | `true`     | `nil`          |
| обрыв: TCP, нет pong за `PongWait`        | `1006`               | `false`    | ошибка чтения  |
| остановка хаба (`ctx` отменён)            | `1001`               | `true`     | `nil`          |
| переполнен буфер клиента на `Broadcast`   | `1013`               | `true`     | `nil`          |
| входящее сообщение больше 4096 байт       | `1009`               | `true`     | `ErrReadLimit` |

При остановке хаба и переполнении буфера клиент получает close-кадр с тем же кодом (в v1.0.4 — close-кадр без кода).

---

## Закрыть одного клиента: `Client.Close`

```go
client.Close(4001, "replaced by a new connection")
```

- сначала дописываются сообщения, уже принятые в буфер (`Send`/`TrySend`/`Broadcast`), — не дольше `WriteWait`;
- затем клиенту уходит close-кадр с кодом и причиной (причина обрезается до 123 байт);
- затем соединение закрывается, клиент снимается с хаба, вызывается `OnDisconnect`.

`Close` возвращается сразу, запись делает `WritePump`. Повторный вызов и вызов после обрыва ничего не делают. Коды — по RFC 6455: свои коды приложения — `4000–4999`.

---

## Отправка одному клиенту: `Send` и `TrySend`

`Send` — как раньше: не блокирует, при полном буфере или закрытом клиенте сообщение отбрасывается. После закрытия клиента и остановки хаба не паникует.

`TrySend` сообщает результат:

```go
switch err := client.TrySend(payload); {
case err == nil:
    // принято в буфер записи: будет отправлено раньше close-кадра
case errors.Is(err, ws.ErrBufferFull):
    // клиент не успевает читать
case errors.Is(err, ws.ErrClosed):
    // клиент закрыт или хаб остановлен
}
```

`nil` значит «принято в буфер», а не «прочитано клиентом»: подтверждение доставки — на уровне протокола приложения. `Send`, `TrySend` и `Close` можно вызывать из любых горутин одновременно.

---

## Данные клиента: `Set` / `Get`

Значения, привязанные к соединению, — например, идентификатор пользователя, чтобы прочитать его в `OnDisconnect`. Потокобезопасно.

```go
server.ServeFunc(hub, func(c *gin.Context, client *ws.Client) func([]byte) {
    client.Set("user_id", c.GetString("user_id"))
    return func(raw []byte) {}
})
```

---

## Id корреляции: `Client.Context`

При апгрейде соединение получает сквозной id корреляции (gosdk-core, с v1.2.0): первый допустимый из заголовков
запроса апгрейда `X-Correlation-Id` → `X-Request-Id` (ingress-nginx) → `Request-Id`, иначе новый UUID. Он — в
`c.Request.Context()` внутри `onConnect`, в `client.Context()` и в заголовке ответа апгрейда `X-Correlation-Id`.

```go
srv.Handle("/ws/orders", srv.ServeFunc(hub, func(c *gin.Context, client *ws.Client) func([]byte) {
    return func(raw []byte) {
        ctx := client.Context() // sdkctx.CorrelationID(ctx) — id соединения; уходит в логи, builder, rabbit
        _ = ordersService.Handle(ctx, raw)
    }
}))
```

`client.Context()` не отменяется закрытием соединения (для отмены — свой ctx). Клиент из `NewClient` —
`context.Background()`.

## Несколько Hub'ов

Каждый маршрут — свой Hub. Клиенты разных Hub'ов изолированы друг от друга.

```go
cityHub  := ws.NewHub(ctx)
orderHub := ws.NewHub(ctx)

server.Serve("/ws/v1/cities", cityHub)
server.Serve("/ws/v1/orders", orderHub)
```

Сервис городов пишет в `cityHub` — клиенты на `/ws/v1/orders` ничего не получают, и наоборот.
