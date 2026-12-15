# Cheatsheet – DEZSYS_GK72_FLOODMONITOR_GRPC

**Muhammed Akkus, 4CHIT** · Repo: https://github.com/makkus66/DEZSYS_GK72_FLOODMONITOR_GRPC_AKKUS

---

## Auf einen Blick

| Was | Wert |
|---|---|
| Vertrag | `src/main/proto/flood_monitor.proto`, Paket `floodmonitor.v1` |
| Server | Spring Boot + gRPC Java 1.70, `grpc-netty-shaded`, Port **9090** (REST parallel auf 8080) |
| Code-Generierung | Gradle-Plugin `com.google.protobuf`, bei jedem `gradlew build` |
| Client | Python, `grpcio`, blockierender Stub (Unary) + `grpc.aio` (Abo) |
| Tests | 38, gRPC-Tests mit In-Process-Server über generierte Stubs |

| Befehl | Zweck |
|---|---|
| `.\gradlew.bat clean build` | generieren, kompilieren, testen |
| `.\gradlew.bat bootRun` | Server starten |
| `python generate_stubs.py` | Python-Stubs aus der `.proto` erzeugen |
| `python flood_client.py stations --active false` | Unary mit Presence-Filter |
| `python flood_client.py subscribe ST-001 --count 3` | Server-Streaming |

**6 RPCs:** `ListStations`, `GetStation`, `GetLatestMeasurement`, `ListMeasurements`, `ListAlerts` (Unary), `SubscribeMeasurements` (Server-Streaming)

**Wichtige Klassen:**

| Klasse | Aufgabe |
|---|---|
| `FloodMonitorGrpcService` | erbt von der generierten `FloodMonitorServiceImplBase`, ruft Services auf, keine Logik |
| `GrpcMapper` | Domäne ↔ Protobuf (Instant ↔ Timestamp, Enums mit Präfix) |
| `GrpcExceptionInterceptor` + `GrpcStatusMapper` | Exception → gRPC-Status, zentral |
| `MeasurementPublisher` | verteilt neue Messwerte an Abonnenten, ein Simulator für alle |
| `MeasurementSubscription` | ein Abo: Filter, `isReady()`, Puffer max. 100, Cancel-Handler |
| `GrpcServerRunner` | `SmartLifecycle`: startet/stoppt den Server mit Spring |
| `ClockConfig` | zentrale Uhr, in Tests `Clock.fixed` |

**Fehler:** fehlt/ungültig → `INVALID_ARGUMENT` · nicht gefunden → `NOT_FOUND` · Puffer voll → `RESOURCE_EXHAUSTED` · Deadline → `DEADLINE_EXCEEDED` · Abbruch → `CANCELLED` · Server weg → `UNAVAILABLE` · sonst → `INTERNAL`

**Veraltet:** Messung älter als 5 Minuten → `UNKNOWN`

---

## Antworten auf die Fragen

### 1. Was ist gRPC, und wie unterscheidet sich das Kommunikationsmodell von der REST-Schnittstelle?

gRPC ist ein Open-Source-Framework für **Remote Procedure Calls**. Der Client ruft Methoden auf einem entfernten Server so auf, als wären sie lokal (`stub.GetStation(...)`). Die Schnittstelle wird vorher in einer `.proto`-Datei festgelegt, und daraus wird Code für Server und Client in verschiedenen Sprachen generiert (bei uns Java und Python).

| | REST (GK7.1) | gRPC (GK7.2) |
|---|---|---|
| Modell | Ressourcen + HTTP-Methoden (`GET /stations/ST-001`) | Methodenaufrufe (`GetStation`) |
| Vertrag | locker, nachträglich mit OpenAPI beschrieben | fest in `.proto`, daraus generierter Code |
| Format | JSON/XML (Text) | Protocol Buffers (binär) |
| Transport | HTTP/1.1 | HTTP/2 |
| Streaming | nein (Webclient pollt alle 10 s) | ja, z. B. Server-Streaming für Live-Messwerte |

*Quellen:* https://grpc.io/docs/what-is-grpc/introduction/ · https://grpc.io/docs/what-is-grpc/core-concepts/

### 2. Welche Rolle spielt HTTP/2 bei gRPC?

gRPC verwendet HTTP/2 als Transport. HTTP/2 bringt:
- **Multiplexing:** viele Aufrufe gleichzeitig über **eine** TCP-Verbindung, jeder Aufruf ist ein eigener Stream.
- **Streams in beide Richtungen:** Damit sind Server-, Client- und bidirektionales Streaming überhaupt erst möglich.
- **Binäre Frames und Header-Kompression (HPACK):** weniger Overhead.
- **Flow-Control pro Stream:** Der Empfänger bestimmt, wie viel er annehmen kann. Darauf basiert `isReady()` in meinem Abo.
- **Trailer:** Der gRPC-Status (`grpc-status`) wird am Ende eines Streams als Trailer geschickt.

*Quellen:* https://grpc.io/docs/what-is-grpc/core-concepts/ · RFC 9113 (HTTP/2): https://www.rfc-editor.org/rfc/rfc9113

### 3. Was sind Protocol Buffers, und wozu dient eine `.proto`-Datei?

Protocol Buffers sind ein **sprachneutrales, binäres Serialisierungsformat** von Google. Die `.proto`-Datei ist der **Vertrag**: Sie beschreibt die Nachrichten (Felder mit Typ und Nummer), Enums und den Service mit seinen RPCs. Der Compiler `protoc` erzeugt daraus Klassen und Stubs für jede Sprache. So nutzen Java-Server und Python-Client garantiert dieselben Datenstrukturen.

*Quellen:* https://protobuf.dev/overview/ · https://protobuf.dev/programming-guides/proto3/

### 4. Welche Teile des Java-Codes werden generiert, und welche muss man selbst schreiben?

**Generiert** (in `build/generated/source/proto/main`):
- je Nachricht eine Klasse mit Builder, Gettern, `has...()`-Methoden und Serialisierung (`Station`, `ListStationsRequest`, …) sowie ein `...OrBuilder`-Interface
- die Enums (`WarningLevel`, `StationStatus`)
- `FloodMonitorServiceGrpc` mit der **abstrakten Server-Basisklasse** `FloodMonitorServiceImplBase` und den **Client-Stubs** (blockierend, asynchron, Future)

**Selbst geschrieben:** die Service-Implementierung (`FloodMonitorGrpcService`), den Serverstart (`GrpcServerRunner`), den Mapper, die Fehlerbehandlung, die Abo-Verwaltung, die Geschäftslogik und die Tests.

*Quellen:* https://grpc.io/docs/languages/java/generated-code/ · https://grpc.io/docs/languages/java/basics/

### 5. Wie unterscheiden sich Unary-, Server-Streaming-, Client-Streaming- und bidirektionale RPCs?

| Art | Client schickt | Server antwortet | Beispiel |
|---|---|---|---|
| Unary | 1 Nachricht | 1 Nachricht | `GetStation` |
| Server-Streaming | 1 Nachricht | Strom von Nachrichten | `SubscribeMeasurements` |
| Client-Streaming | Strom von Nachrichten | 1 Nachricht | z. B. viele Messwerte hochladen, eine Zusammenfassung zurück |
| Bidirektional | Strom | Strom, unabhängig voneinander | z. B. Chat |

In der `.proto` erkennt man es am Wort `stream` vor dem Request und/oder der Response.

*Quellen:* https://grpc.io/docs/what-is-grpc/core-concepts/ · https://grpc.io/docs/languages/java/basics/

### 6. Warum müssen Feldnummern stabil bleiben?

Im Binärformat wird **nicht der Feldname**, sondern nur die **Feldnummer** (plus Typ) übertragen. Ändert man eine Nummer, interpretieren alte Clients oder Server die Daten falsch oder gar nicht. Deshalb gilt: Nummern nie ändern, gelöschte Nummern mit `reserved` sperren, neue Felder immer mit einer neuen Nummer hinzufügen (so wie `current_warning_level = 10` in meiner abwärtskompatiblen Änderung).

*Quellen:* https://protobuf.dev/programming-guides/proto3/ (Abschnitte „Assigning Field Numbers", „Updating A Message Type") · https://protobuf.dev/programming-guides/dos-donts/

### 7. Was ist der Unterschied zwischen einem ausgelassenen Skalarfeld und einem Feld mit dem Standardwert? Wie stellt man Presence dar?

Ohne `optional` hat ein proto3-Skalarfeld **keine Presence**: Ein ausgelassenes `bool is_active` und ein `is_active = false` sehen beim Empfänger gleich aus (beides `false`, der Standardwert wird gar nicht übertragen). Mit dem Schlüsselwort **`optional`** bekommt das Feld **explizite Presence**, und protoc erzeugt `hasIsActive()`. Das nutze ich bei allen Filtern (`river`, `is_active`, `limit`, `warning_level`). Nachrichtenfelder wie `google.protobuf.Timestamp` haben immer Presence (`hasFromTime()`). Weitere Möglichkeiten sind `oneof` oder Wrapper-Typen wie `google.protobuf.BoolValue`.

*Quellen:* https://protobuf.dev/programming-guides/field_presence/

### 8. Wie unterscheiden sich gRPC-Statuscodes von HTTP-Statuscodes?

- gRPC hat **eigene Codes** (0–16), z. B. `OK`, `INVALID_ARGUMENT`, `NOT_FOUND`, `DEADLINE_EXCEEDED`, `UNAVAILABLE`, `RESOURCE_EXHAUSTED`.
- Sie werden **nicht** als HTTP-Status übertragen. Die HTTP/2-Antwort ist fast immer `200 OK`. Der eigentliche Status steht im **Trailer `grpc-status`** und die Beschreibung in `grpc-message`.
- Sie sind auf RPC ausgelegt. Einige Codes erzeugt die Bibliothek selbst (z. B. `DEADLINE_EXCEEDED`, `UNAVAILABLE`, `CANCELLED`), andere nur der Anwendungscode (z. B. `INVALID_ARGUMENT`, `NOT_FOUND`).
- Es gibt keine 1:1-Zuordnung zu HTTP. Ungefähr entsprechen `NOT_FOUND` ↔ 404, `INVALID_ARGUMENT` ↔ 400, `UNAUTHENTICATED` ↔ 401, `PERMISSION_DENIED` ↔ 403, `INTERNAL` ↔ 500.

*Quellen:* https://grpc.io/docs/guides/status-codes/ · https://grpc.io/docs/guides/error/

### 9. Was sind Deadlines und Cancellation, und warum sind sie bei langen Streams wichtig?

- **Deadline:** Der Client legt fest, **bis wann** ein Aufruf fertig sein muss. Danach bricht gRPC ab, und es kommt `DEADLINE_EXCEEDED`. Die Deadline wird an den Server weitergegeben (Header `grpc-timeout`), und auch der Server erfährt den Abbruch. Ohne Deadline kann ein Aufruf ewig warten.
- **Cancellation:** Client oder Server können einen laufenden Aufruf **jederzeit abbrechen** (bei mir Strg+C → `call.cancel()`). Der Server wird benachrichtigt (`onCancelHandler`).
- **Bei langen Streams** sind beide besonders wichtig: Ein Abo läuft potenziell unendlich lang. Ohne Abbruch würde der Server Ressourcen (Abo, Puffer, Threads) für Clients behalten, die längst weg sind. Mein Server räumt deshalb bei Abbruch und Deadline das Abo auf und meldet es beim Publisher ab.

*Quellen:* https://grpc.io/docs/guides/deadlines/ · https://grpc.io/docs/guides/cancellation/ · https://grpc.io/blog/deadlines/

### 10. Welche Aufgaben haben Channel, Stub und Server-Interceptor?

- **Channel:** die (virtuelle) Verbindung zum Server, z. B. `grpc.insecure_channel("localhost:9090")`. Er verwaltet die HTTP/2-Verbindungen, Verbindungsaufbau und Wiederverbindung. Er ist teuer und wird deshalb **wiederverwendet** und am Ende geschlossen.
- **Stub:** der generierte Client-Proxy auf Basis eines Channels. Er bietet die RPC-Methoden als normale Funktionen an und übernimmt die Serialisierung (blockierend, asynchron oder Future).
- **Server-Interceptor:** sitzt vor den Service-Methoden und kann jeden Aufruf abfangen, z. B. für Logging, Authentifizierung oder (bei mir) zentrale Fehlerbehandlung: Exception → gRPC-Status.

*Quellen:* https://grpc.io/docs/what-is-grpc/core-concepts/ · https://grpc.io/docs/guides/interceptors/

### 11. Warum kann man einen nativen gRPC-Service im Browser nicht einfach wie einen REST-Endpunkt aufrufen?

Browser-JavaScript (`fetch`, `XMLHttpRequest`) hat keine ausreichende Kontrolle über HTTP/2. Man kann damit nicht erzwingen, dass HTTP/2 verwendet wird, und man kann die **Trailer**, in denen gRPC den Status schickt, nicht lesen. Außerdem gibt es keine Steuerung der Frames. Deshalb gibt es **gRPC-Web**, ein angepasstes Protokoll. Ein **Proxy** (z. B. Envoy) übersetzt zwischen gRPC-Web im Browser und echtem gRPC am Server. gRPC-Web unterstützt nur Unary und Server-Streaming. Für meinen Browser-Client bleibt daher die REST-Schnittstelle bestehen.

*Quellen:* https://github.com/grpc/grpc-web · https://grpc.io/blog/state-of-grpc-web/ · https://grpc.io/docs/tutorials/basic/web/

### 12. Was muss geändert werden, wenn in diesem Projekt ein neuer RPC hinzukommt?

1. **`flood_monitor.proto`:** neuen `rpc` und neue Request/Response-Nachrichten mit neuen Namen und Nummern anlegen.
2. **Build:** `gradlew build` generiert die Java-Klassen und die neue Methode in `FloodMonitorServiceImplBase` neu.
3. **`FloodMonitorGrpcService`:** die neue Methode überschreiben (Request lesen → Service → Mapper → `onNext`/`onCompleted`).
4. **Service/Repository:** falls neue Logik oder Daten gebraucht werden.
5. **`GrpcMapper`:** falls neue Nachrichtentypen umgewandelt werden müssen.
6. **Fehlerbehandlung:** nur bei neuen Exception-Arten `GrpcStatusMapper` erweitern, der Interceptor gilt automatisch.
7. **Python-Client:** `python generate_stubs.py` und einen neuen Befehl in `flood_client.py`.
8. **Tests und README** ergänzen.

*Quellen:* https://grpc.io/docs/languages/java/basics/ · https://grpc.io/docs/languages/python/basics/

### 13. Ist gRPC immer schneller oder besser geeignet als REST? Welche Bedingungen sind entscheidend?

**Nein.** Es kommt auf die Last und die Messbedingungen an:
- **Vorteile von gRPC:** binäres Format (kleinere Nachrichten, schnelleres Parsen), eine wiederverwendete HTTP/2-Verbindung mit Multiplexing, echtes Streaming. Das lohnt sich bei **vielen kleinen Aufrufen**, **Service-zu-Service-Kommunikation**, **Streaming** und **mehreren Sprachen**.
- **Wann kaum ein Unterschied besteht:** bei wenigen, großen oder seltenen Anfragen dominiert die Netzwerklatenz oder die Datenbank, nicht das Format.
- **Wann REST besser ist:** Browser-Clients (gRPC braucht gRPC-Web + Proxy), öffentliche APIs, einfaches Debugging mit curl und Browser, HTTP-Caching, menschenlesbare Daten.
- **Für einen fairen Vergleich zählen:** Nachrichtengröße, Anzahl der Aufrufe, ob Verbindungen wiederverwendet werden (Warmup, Keep-Alive), Kompression, Serialisierungsaufwand, Netzwerklatenz, Streaming vs. Polling, und dass man mehrere Läufe misst und nicht nur einen einzelnen Aufruf.

*Quellen:* https://grpc.io/docs/guides/performance/ · https://grpc.io/docs/what-is-grpc/introduction/
