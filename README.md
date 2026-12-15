# DEZSYS_GK72_FLOODMONITOR_GRPC

**Autor:** Muhammed Akkus, 4CHIT
**Ausgangspunkt:** [DEZSYS_GK71_FLOODMONITOR_REST_AKKUS](https://github.com/makkus66/DEZSYS_GK71_FLOODMONITOR_REST_AKKUS)

Erweiterung des Hochwasser-Frühwarnsystems um eine **gRPC-Schnittstelle**. Simulation, Repositories und Warnstufenberechnung aus der REST-Aufgabe werden wiederverwendet. Ein **Python-Client** ruft Stationen, historische Messwerte und Warnungen über generierte Stubs ab und kann neue Messwerte **live abonnieren** (Server-Streaming).

**Cheatsheet mit den Antworten auf die Fragen:** [docs/CHEATSHEET.md](docs/CHEATSHEET.md)

---

## Inhalt

1. [Technologien](#technologien)
2. [Startanleitung](#startanleitung)
3. [Konfiguration](#konfiguration)
4. [Architektur](#architektur)
5. [Service-Vertrag (API-Dokumentation)](#service-vertrag-api-dokumentation)
6. [Mapping- und Enum-Konventionen](#mapping--und-enum-konventionen)
7. [Simulations- und Warnregeln](#simulations--und-warnregeln)
8. [Fehlerbehandlung](#fehlerbehandlung)
9. [Streaming: Deadlines, Abbruch und Aufräumen](#streaming-deadlines-abbruch-und-aufräumen)
10. [Python-Client und Beispiele](#python-client-und-beispiele)
11. [Abwärtskompatible Vertragsänderung](#abwärtskompatible-vertragsänderung)
12. [Tests](#tests)
13. [Vergleich mit der REST-Implementierung](#vergleich-mit-der-rest-implementierung)
14. [Reflexion](#reflexion)
15. [AI-Prompts](#ai-prompts)

---

## Technologien

| Bereich | Technologie |
|---|---|
| Server | Java 17+ (getestet mit Java 23), Spring Boot 3.2.0 |
| Build | Gradle 8.10.2 (Wrapper), Plugin `com.google.protobuf` 0.9.5 |
| gRPC | gRPC Java 1.70.0, Transport `grpc-netty-shaded` (HTTP/2) |
| Protocol Buffers | protobuf-java / protoc 3.25.8 |
| Client | Python 3.10+, `grpcio`, `grpcio-tools` |
| Tests | JUnit 5, Spring Boot Test, `grpc-inprocess` |

---

## Startanleitung

### Build (inklusive Code-Generierung und Tests)

```bash
.\gradlew.bat clean build      # Windows
./gradlew clean build          # Linux / macOS
```

Das Protobuf-Plugin lädt `protoc` und `protoc-gen-grpc-java` automatisch und erzeugt die Klassen aus `src/main/proto/flood_monitor.proto` bei jedem Build. Man muss `protoc` **nicht** manuell aufrufen, und generierter Code liegt nicht im Repository.

```
BUILD SUCCESSFUL in 26s
13 actionable tasks: 12 executed, 1 up-to-date
```

Generierte Klassen unter `build/generated/source/proto/main`:

![Generierte Klassen](docs/screenshots/generated-classes.png)

### Server starten

```bash
.\gradlew.bat bootRun
```

Startet den gRPC-Server auf **Port 9090** und (parallel, wie in der REST-Aufgabe) die REST-API auf Port 8080:

```
o.s.b.w.embedded.tomcat.TomcatWebServer  : Tomcat started on port 8080 (http) with context path ''
c.e.f.grpc.server.GrpcServerRunner       : gRPC-Server läuft auf 0.0.0.0:9090
c.e.f.FloodMonitorApplication            : Started FloodMonitorApplication in 1.714 seconds
c.e.f.service.SimulationService          : ST-001: waterLevel=281.3 cm, flowRate=703.2 m3/s, rainfall=0.9 mm/h, battery=79 %, status=ONLINE, warningLevel=NORMAL
```

Anderen Port verwenden:

```bash
.\gradlew.bat bootRun --args='--grpc.server.port=9191'
```

### Client einrichten und starten (zweites Terminal)

```bash
cd client
python -m venv .venv
.\.venv\Scripts\Activate.ps1          # Linux/macOS: source .venv/bin/activate
pip install -r requirements.txt
python generate_stubs.py              # erzeugt flood_monitor_pb2*.py aus derselben .proto
python flood_client.py stations
```

Die Serveradresse ist über `--target` oder die Umgebungsvariable `FLOOD_GRPC_TARGET` einstellbar (Standard `localhost:9090`).

---

## Konfiguration

`src/main/resources/application.properties` (enthält keine Zugangsdaten):

```properties
server.port=8080

# Simulation
simulation.enabled=true
simulation.interval=10000

# gRPC-Server
grpc.server.enabled=true
grpc.server.host=0.0.0.0
grpc.server.port=9090
```

| Eigenschaft | Bedeutung |
|---|---|
| `simulation.enabled` | Simulator ein/aus (in Tests `false`) |
| `simulation.interval` | Simulationsintervall in ms |
| `grpc.server.enabled` | gRPC-Server ein/aus (in Tests `false`, dort In-Process-Server) |
| `grpc.server.host` / `grpc.server.port` | Adresse und Port des gRPC-Servers |

---

## Architektur

```
src/main/proto/flood_monitor.proto           gRPC-Vertrag

src/main/java/com/example/floodmonitor/
├── model/          Domänenklassen: Station, Location, Measurement, Alert, WarningLevel, StationStatus
├── repository/     StationRepository, MeasurementRepository (thread-sicher, im Speicher)
├── service/        StationService, MeasurementService, WarningLevelService,
│                   SimulationService, MeasurementPublisher
├── config/         ClockConfig (zentrale Uhr), OpenApiConfig
├── grpc/
│   ├── mapper/     GrpcMapper: Domäne <-> Protobuf
│   ├── server/     FloodMonitorGrpcService, MeasurementSubscription, GrpcServerRunner
│   └── error/      GrpcExceptionInterceptor, GrpcStatusMapper
├── controller/     REST-Controller (aus der vorherigen Aufgabe)
└── exception/      NotFoundException, BadRequestException, REST-Fehlerbehandlung

build/generated/source/proto/main/           generiert (nicht im Repo)
└── com/example/floodmonitor/grpc/v1/        Nachrichten, Enums, FloodMonitorServiceGrpc

client/                                      Python-Client
```

| Verantwortung | Klassen |
|---|---|
| Domänenmodell | `model/*` |
| Repository | `StationRepository`, `MeasurementRepository` |
| Service | `StationService`, `MeasurementService`, `WarningLevelService`, `SimulationService`, `MeasurementPublisher` |
| gRPC-Vertrag | `flood_monitor.proto` → generierte Klassen in `grpc.v1` |
| Mapper | `GrpcMapper` |
| gRPC-Implementierung | `FloodMonitorGrpcService`, `MeasurementSubscription`, `GrpcServerRunner` |
| Fehlerbehandlung | `GrpcExceptionInterceptor`, `GrpcStatusMapper` |
| Client | `client/flood_client.py` |

- Die gRPC-Implementierung enthält **keine Geschäftslogik**. Sie liest den Request, ruft die Services auf und wandelt das Ergebnis mit dem Mapper um.
- **REST und gRPC verwenden dieselben Services und Repositories**, also dieselbe Logik und dieselben Daten.
- Domänenklassen und generierte Klassen sind **getrennt**. Nur der `GrpcMapper` kennt beide.
- Spring Boot verwaltet nur den Lebenszyklus und die Dependency Injection. `GrpcServerRunner` (ein `SmartLifecycle`) startet den gRPC-Server beim Hochfahren und stoppt ihn beim Beenden.

**Datenfluss beim Live-Abo:**

```
SimulationService (alle 10 s)
   ├─> MeasurementRepository.save()
   └─> MeasurementPublisher.publish()
          └─> MeasurementSubscription (je Client, gefiltert nach Station/Warnstufe)
                 └─> ServerCallStreamObserver.onNext()  ──HTTP/2──>  Python-Client
```

Es gibt **genau einen Simulator**. Ein neues Abo meldet sich nur beim Publisher an und startet keinen zweiten Simulator. Alle Clients sehen dieselben Messwerte.

---

## Service-Vertrag (API-Dokumentation)

Datei: [`src/main/proto/flood_monitor.proto`](src/main/proto/flood_monitor.proto), `syntax = "proto3"`, Paket `floodmonitor.v1`, `java_package = "com.example.floodmonitor.grpc.v1"`, `java_multiple_files = true`.

| RPC | Request → Response | Art | Filter / Parameter | Mögliche Fehler |
|---|---|---|---|---|
| `ListStations` | `ListStationsRequest` → `ListStationsResponse` | Unary | `river`, `is_active`, `warning_level` (alle optional) | `INVALID_ARGUMENT` |
| `GetStation` | `GetStationRequest` → `Station` | Unary | `station_id` (Pflicht) | `INVALID_ARGUMENT`, `NOT_FOUND` |
| `GetLatestMeasurement` | `GetLatestMeasurementRequest` → `Measurement` | Unary | `station_id` (Pflicht) | `INVALID_ARGUMENT`, `NOT_FOUND` |
| `ListMeasurements` | `ListMeasurementsRequest` → `ListMeasurementsResponse` | Unary | `station_id`, `from_time`, `to_time`, `limit`, `warning_level` | `INVALID_ARGUMENT`, `NOT_FOUND` |
| `ListAlerts` | `ListAlertsRequest` → `ListAlertsResponse` | Unary | `river`, `warning_level` (optional) | `INVALID_ARGUMENT` |
| `SubscribeMeasurements` | `SubscribeMeasurementsRequest` → `stream Measurement` | Server-Streaming | `station_id` (Pflicht), `warning_level` (optional) | `INVALID_ARGUMENT`, `NOT_FOUND`, `RESOURCE_EXHAUSTED`, `CANCELLED`, `DEADLINE_EXCEEDED` |

**Nachrichten:**

| Nachricht | Felder |
|---|---|
| `Station` | `id`, `name`, `river`, `location`, `normal_water_level`, `warning_water_level`, `critical_water_level` (cm), `is_active`, `status`, `current_warning_level` (seit Abschnitt 11) |
| `Location` | `latitude`, `longitude` |
| `Measurement` | `station_id`, `timestamp` (`google.protobuf.Timestamp`), `water_level` (cm), `flow_rate` (m³/s), `rainfall` (mm/h), `temperature` (°C), `battery_level` (%), `status`, `warning_level` |
| `Alert` | `station_id`, `station_name`, `river`, `timestamp`, `water_level`, `warning_level` |

**Regeln für die Parameter:**
- `limit`: 1 bis 1000, ohne Angabe **100**. Geliefert werden die **neuesten** Messwerte.
- `from_time` ≤ `to_time`, sonst `INVALID_ARGUMENT`. Beide Grenzen sind inklusive.
- `from_time` / `to_time` heißen nicht `from` / `to`, weil `from` in Python ein Schlüsselwort ist und das Setzen im Client unnötig umständlich wäre.
- Eine Warnung (`Alert`) ist der neueste Messwert einer Station, wenn dessen aktuelle Warnstufe `WARNING` oder `CRITICAL` ist und er nicht veraltet ist.

**Presence:** Alle Filter, bei denen „nicht angegeben" etwas anderes bedeutet als der Standardwert, sind mit `optional` deklariert. Dadurch erzeugt protoc `has...()`-Methoden. Ein fehlendes `is_active` heißt „kein Filter", `is_active = false` heißt „nur inaktive Stationen". `Timestamp`-Felder haben als Nachrichtenfelder automatisch Presence (`hasFromTime()`).

**Authentifizierung:** Nicht implementiert. Der Dienst liefert nur lesbare Messdaten, Verbindungen sind unverschlüsselt (`plaintext`). Für den produktiven Einsatz wären TLS und ein Token im Metadata-Header (Interceptor, `UNAUTHENTICATED` / `PERMISSION_DENIED`) nötig.

**Inspektion mit [grpcurl](https://github.com/fullstorydev/grpcurl)** (optional, ohne Server-Reflection über die `.proto`-Datei):

```bash
grpcurl -plaintext -import-path src/main/proto -proto flood_monitor.proto localhost:9090 list
grpcurl -plaintext -import-path src/main/proto -proto flood_monitor.proto localhost:9090 describe floodmonitor.v1.FloodMonitorService
grpcurl -plaintext -import-path src/main/proto -proto flood_monitor.proto -d '{"station_id":"ST-001"}' localhost:9090 floodmonitor.v1.FloodMonitorService/GetStation
```

---

## Mapping- und Enum-Konventionen

`GrpcMapper` wandelt zwischen Domäne (`model`) und Protobuf (`grpc.v1`) um.

| Domäne (Java) | Protobuf | Regel |
|---|---|---|
| `Instant` | `google.protobuf.Timestamp` | Sekunden + Nanosekunden 1:1, verlustfrei |
| `WarningLevel.NORMAL` … `UNKNOWN` | `WARNING_LEVEL_NORMAL` … `WARNING_LEVEL_UNKNOWN` | Präfix `WARNING_LEVEL_` |
| `StationStatus.ONLINE` … `OFFLINE` | `STATION_STATUS_ONLINE` … `STATION_STATUS_OFFLINE` | Präfix `STATION_STATUS_` |
| `null` | `..._UNSPECIFIED` (= 0) | kein Wert angegeben |
| Feldnamen camelCase (`waterLevel`) | snake_case (`water_level`) | protoc erzeugt daraus wieder `getWaterLevel()` |

- Alle Enums haben ein Präfix und einen expliziten Wert **0 = `UNSPECIFIED`**. 0 ist in proto3 der Standardwert, also „nicht angegeben".
- `WARNING_LEVEL_UNKNOWN` ist ein **fachlicher Zustand** (keine ausreichend aktuelle Messung). `WARNING_LEVEL_UNSPECIFIED` heißt nur, dass kein Wert mitgeschickt wurde.
- Wird `UNSPECIFIED` oder ein unbekannter Enum-Wert (`UNRECOGNIZED`) als **Filter** geschickt, antwortet der Server mit `INVALID_ARGUMENT`.
- Die generierten Klassen heißen gleich wie die Domänenklassen (`Station`, `Measurement`). Im Mapper werden die Protobuf-Klassen deshalb mit vollem Paketnamen geschrieben.

---

## Simulations- und Warnregeln

Der `SimulationService` aus der REST-Aufgabe wird unverändert wiederverwendet. Neu ist nur, dass jeder gespeicherte Messwert zusätzlich an den `MeasurementPublisher` geht und die Zeit von einer zentralen `Clock` kommt.

| Wert | Regel |
|---|---|
| Stationen | 4 (ST-001 Wien/Donau, ST-002 Linz/Donau, ST-003 Innsbruck/Inn, ST-004 Salzburg/Salzach – inaktiv) |
| Intervall | `simulation.interval` (Standard 10 s) |
| Niederschlag | 60 % des vorherigen Werts + 0–3 mm/h, 10 % Chance auf Starkregen (+10–30 mm/h), begrenzt auf 0–60 |
| Wasserstand | vorheriger Wert + 0,8 × Niederschlag − 5 % der Abweichung zum Normalwert + kleine Schwankung, nie negativ |
| Durchfluss | 2,5 × Wasserstand |
| Akku | sinkt langsam, unter 10 % → `MAINTENANCE`, lädt dann +20 %/Messung, bei 100 % wieder `ONLINE`, immer 0–100 |
| Inaktive / `OFFLINE`-Stationen | keine neuen Messwerte. Ein offenes Abo bleibt bestehen, bekommt aber nichts, bis wieder Werte erzeugt werden |

**Warnstufen** (`WarningLevelService`, nur am Server berechnet, der Client kann sie weder setzen noch überschreiben):

| Bedingung | Warnstufe |
|---|---|
| Wasserstand < Warnwert | `NORMAL` |
| Warnwert ≤ Wasserstand < kritischer Wert | `WARNING` |
| Wasserstand ≥ kritischer Wert | `CRITICAL` |
| keine Messung, ungültiger Wert oder Messung **älter als 5 Minuten** | `UNKNOWN` |

Eine Messung gilt als **veraltet**, wenn ihr Zeitstempel mehr als `MAX_AGE = 5 Minuten` vor „jetzt" liegt. Genau 5 Minuten alt ist noch gültig. Bei 10 s Intervall bedeutet das: Nach etwa 30 ausgefallenen Messungen wird die Station `UNKNOWN`. Niederschlag und Anstiegsgeschwindigkeit fließen nicht zusätzlich ein, weil der Niederschlag in der Simulation bereits den Wasserstand erhöht. Die Grenzfälle sind in `WarningLevelServiceTest` getestet (449,9 / 450 / 599,9 / 600 cm, genau 5 min / 5 min + 1 s).

---

## Fehlerbehandlung

Alle Exceptions werden zentral im **`GrpcExceptionInterceptor`** (ein `ServerInterceptor`) abgefangen und mit **`GrpcStatusMapper`** in einen gRPC-Status umgewandelt. Er ist das Gegenstück zum `GlobalExceptionHandler` der REST-Schnittstelle. Die Exceptions `NotFoundException` und `BadRequestException` aus der REST-Aufgabe werden wiederverwendet.

| Situation | Exception | gRPC-Status |
|---|---|---|
| Erfolg | – | `OK` |
| `station_id` fehlt, ungültiger Zeitraum, ungültiger Filter, `limit` außerhalb 1–1000, ungültiger Zeitstempel | `BadRequestException` | `INVALID_ARGUMENT` |
| Station oder Messwert nicht gefunden | `NotFoundException` | `NOT_FOUND` |
| Client zu langsam (Puffer voll) | – | `RESOURCE_EXHAUSTED` |
| Deadline abgelaufen | (Client/gRPC) | `DEADLINE_EXCEEDED` |
| Client bricht ab | (Client/gRPC) | `CANCELLED` |
| Server nicht erreichbar | (Client/gRPC) | `UNAVAILABLE` |
| unerwarteter Fehler | jede andere Exception | `INTERNAL` mit „Interner Serverfehler" |

Der Client bekommt nur eine verständliche Beschreibung, **keine Stacktraces** und keine internen Details. Bei `INTERNAL` wird der Fehler nur im Server-Log ausgegeben.

---

## Streaming: Deadlines, Abbruch und Aufräumen

**Ablauf von `SubscribeMeasurements`:**
1. Request **zuerst validieren**: `station_id` fehlt → `INVALID_ARGUMENT`, unbekannt → `NOT_FOUND`. Erst danach beginnt das Streaming.
2. `MeasurementSubscription` anlegen, `onReadyHandler` und `onCancelHandler` setzen, beim `MeasurementPublisher` anmelden.
3. Ab jetzt bekommt das Abo **nur neue** Messwerte, die passend zur Station und optional zur Warnstufe gefiltert sind. Historische Werte werden **nicht** nachgeliefert.

**Deadlines:**
- Der Python-Client setzt bei jedem Unary-Aufruf eine **endliche Deadline** (`timeout`, Standard 5 s, `--timeout`).
- Das Abo hat entweder eine Deadline (`--deadline`) oder wird explizit abgebrochen (Strg+C oder `--count N` → `call.cancel()`).
- Läuft die Deadline ab, bricht gRPC den Aufruf auf beiden Seiten ab. Der Client bekommt `DEADLINE_EXCEEDED`, beim Server wird der `onCancelHandler` ausgelöst.

**Abbruch und Aufräumen:**
- Bricht der Client ab oder läuft die Deadline ab, ruft gRPC den **`onCancelHandler`** auf. Das Abo wird dann geschlossen, beim Publisher abgemeldet, aus der Liste der aktiven Abos entfernt, und der Puffer wird geleert.
- Nach dem Abbruch wird **nie wieder `onNext()`** aufgerufen (Flag `closed`).
- Ein Stream endet **entweder** mit `onCompleted()` (Server fährt herunter) **oder** mit `onError()` (`RESOURCE_EXHAUSTED`), nie mit beidem. Nach einem Client-Abbruch wird keines von beiden aufgerufen.
- Alle Methoden von `MeasurementSubscription` sind `synchronized`. So schreibt immer nur ein Thread gleichzeitig in den `StreamObserver`.
- `MeasurementPublisher` und die Abo-Liste verwenden `ConcurrentHashMap.newKeySet()`, das Repository `ConcurrentHashMap` und `CopyOnWriteArrayList`. Damit ist gleichzeitiger Zugriff von Simulator und gRPC-Threads sicher.

**Strategie für langsame Clients:**
Messwerte werden nur gesendet, solange `observer.isReady()` true ist (HTTP/2-Flow-Control). Ist der Client nicht bereit, kommen die Messwerte in einen **begrenzten Puffer mit 100 Einträgen**. Sobald der Client wieder bereit ist (`onReadyHandler`), wird der Puffer geleert. Ist der Puffer voll, wird das Abo mit **`RESOURCE_EXHAUSTED`** beendet. So wächst der Speicher bei einem hängenden Client nie unbegrenzt.

---

## Python-Client und Beispiele

`client/flood_client.py` kommuniziert **direkt** mit dem gRPC-Server, nicht über REST.

- **Unary-Aufrufe:** blockierender Stub über `grpc.insecure_channel`. Ein Channel wird für alle Aufrufe wiederverwendet (auch im interaktiven Modus `shell`) und am Ende mit `close()` geschlossen.
- **Live-Abo:** asynchroner Stub über `grpc.aio.insecure_channel` mit `async for`.

| Befehl | RPC |
|---|---|
| `python flood_client.py stations [--river R] [--active true/false] [--warning W]` | `ListStations` |
| `python flood_client.py station ST-001` | `GetStation` |
| `python flood_client.py latest ST-001` | `GetLatestMeasurement` |
| `python flood_client.py measurements ST-001 [--from T] [--to T] [--limit N] [--warning W]` | `ListMeasurements` |
| `python flood_client.py alerts [--river R] [--warning W]` | `ListAlerts` |
| `python flood_client.py subscribe ST-001 [--warning W] [--count N] [--deadline S]` | `SubscribeMeasurements` |
| `python flood_client.py shell` | interaktiv, ein Channel für alle Befehle |

### Unary-Aufrufe

```
> python flood_client.py stations
ST-001  Wien Reichsbrücke        Donau    aktiv=ja   status=ONLINE      Grenzen 280/450/600 cm
ST-002  Linz Nibelungenbrücke    Donau    aktiv=ja   status=ONLINE      Grenzen 300/550/700 cm
ST-003  Innsbruck Innbrücke      Inn      aktiv=ja   status=ONLINE      Grenzen 200/350/450 cm
ST-004  Salzburg Staatsbrücke    Salzach  aktiv=nein status=OFFLINE     Grenzen 250/450/600 cm
4 Station(en)

> python flood_client.py stations --active false
ST-004  Salzburg Staatsbrücke    Salzach  aktiv=nein status=OFFLINE     Grenzen 250/450/600 cm
1 Station(en)

> python flood_client.py station ST-001
ST-001  Wien Reichsbrücke        Donau    aktiv=ja   status=ONLINE      Grenzen 280/450/600 cm
        Position: 48.2289, 16.4102

> python flood_client.py latest ST-001
Station  Zeitpunkt            Wasserstand     Durchfluss  Niederschlag   Akku  Status       Warnstufe
ST-001   15.12.2026 11:04:23     391.4 cm     978.4 m³/s      4.3 mm/h   78 %  ONLINE       NORMAL

> python flood_client.py measurements ST-001 --limit 3
Station  Zeitpunkt            Wasserstand     Durchfluss  Niederschlag   Akku  Status       Warnstufe
ST-001   15.12.2026 11:04:03     394.2 cm     985.5 m³/s      6.7 mm/h   79 %  ONLINE       NORMAL
ST-001   15.12.2026 11:04:13     393.6 cm     983.9 m³/s      5.8 mm/h   78 %  ONLINE       NORMAL
ST-001   15.12.2026 11:04:23     391.4 cm     978.4 m³/s      4.3 mm/h   78 %  ONLINE       NORMAL
3 Messwert(e)

> python flood_client.py alerts
0 aktive Warnung(en)
```

### Streaming

Abo mit automatischem Abbruch nach 3 Messwerten:

```
> python flood_client.py subscribe ST-001 --count 3
Abo für ST-001 gestartet (Strg+C zum Beenden)
Station  Zeitpunkt            Wasserstand     Durchfluss  Niederschlag   Akku  Status       Warnstufe
ST-001   15.12.2026 11:04:43     387.0 cm     967.4 m³/s      3.4 mm/h   78 %  ONLINE       NORMAL
ST-001   15.12.2026 11:04:53     398.4 cm     996.1 m³/s     21.6 mm/h   78 %  ONLINE       NORMAL
ST-001   15.12.2026 11:05:03     407.2 cm    1017.9 m³/s     15.9 mm/h   78 %  ONLINE       NORMAL
Abo nach 3 Messwert(en) beendet
```

Abbruch mit Strg+C. Der Server läuft danach normal weiter:

```
> python flood_client.py subscribe ST-002
Abo für ST-002 gestartet (Strg+C zum Beenden)
Station  Zeitpunkt            Wasserstand     Durchfluss  Niederschlag   Akku  Status       Warnstufe
ST-002   15.12.2026 11:07:07     303.1 cm     757.7 m³/s      1.5 mm/h   60 %  ONLINE       NORMAL
ST-002   15.12.2026 11:07:17     314.7 cm     786.7 m³/s     13.0 mm/h   60 %  ONLINE       NORMAL
ST-002   15.12.2026 11:07:27     320.5 cm     801.3 m³/s      9.9 mm/h   60 %  ONLINE       NORMAL

Abo abgebrochen nach 3 Messwert(en)

> python flood_client.py station ST-001
ST-001  Wien Reichsbrücke        Donau    aktiv=ja   status=ONLINE      Grenzen 280/450/600 cm
        Position: 48.2289, 16.4102
```

### Fehler

```
> python flood_client.py station ST-999
Fehler [NOT_FOUND]: Station ST-999 wurde nicht gefunden

> python flood_client.py measurements ST-001 --limit 5000
Fehler [INVALID_ARGUMENT]: limit muss zwischen 1 und 1000 liegen

> python flood_client.py measurements ST-001 --from 2026-12-15T12:00:00Z --to 2026-12-15T08:00:00Z
Fehler [INVALID_ARGUMENT]: Ungültiger Zeitraum: from (2026-12-15T12:00:00Z) liegt nach to (2026-12-15T08:00:00Z)

> python flood_client.py stations          (Server gestoppt)
Fehler [UNAVAILABLE]: failed to connect to all addresses; last error: UNAVAILABLE: ipv4:127.0.0.1:9090: WSAGetOverlappedResult: Connection refused (No connection could be made because the target machine actively refused it.
 -- 10061)
```

---

## Abwärtskompatible Vertragsänderung

Der `Station`-Nachricht wurde nachträglich ein Feld hinzugefügt:

```proto
message Station {
  ...
  StationStatus status = 9;
  WarningLevel current_warning_level = 10;  // neu: abwärtskompatibel hinzugefügt
}
```

Der Server füllt es mit der aktuell berechneten Warnstufe der Station (`GrpcMapper.toProto(station, currentWarningLevel)`).

**Demonstration:** Vor der Änderung wurden die alten Python-Stubs nach `client/old_client` kopiert.

Alter Client (alte Stubs) gegen den neuen Server: funktioniert weiter, das unbekannte Feld 10 wird ignoriert:

```
> cd client\old_client
> python flood_client.py station ST-001
ST-001  Wien Reichsbrücke        Donau    aktiv=ja   status=ONLINE      Grenzen 280/450/600 cm
        Position: 48.2289, 16.4102
```

Neuer Client (neu generierte Stubs) zeigt das neue Feld:

```
> python flood_client.py stations
ST-001  Wien Reichsbrücke        Donau    aktiv=ja   status=ONLINE      Grenzen 280/450/600 cm  aktuell=NORMAL
ST-002  Linz Nibelungenbrücke    Donau    aktiv=ja   status=ONLINE      Grenzen 300/550/700 cm  aktuell=NORMAL
ST-003  Innsbruck Innbrücke      Inn      aktiv=ja   status=ONLINE      Grenzen 200/350/450 cm  aktuell=NORMAL
ST-004  Salzburg Staatsbrücke    Salzach  aktiv=nein status=OFFLINE     Grenzen 250/450/600 cm  aktuell=UNKNOWN
4 Station(en)
```

**Warum das kompatibel ist:** Das Feld hat eine neue, bisher unbenutzte Nummer. Keine bestehende Nummer, kein Typ und kein Name wurde geändert. Alte Empfänger überspringen unbekannte Felder. Ein neuer Client, der mit einem alten Server spricht, liest den Standardwert 0 = `WARNING_LEVEL_UNSPECIFIED`.

**Nicht kompatibel** wären: eine Feldnummer ändern, den Typ eines Felds ändern, ein Feld löschen und seine Nummer wiederverwenden, ein `optional`-Feld in ein `repeated`-Feld ändern. Gelöschte Felder werden deshalb mit `reserved` gesperrt. Grundlegend inkompatible Änderungen gehören in ein neues Paket `floodmonitor.v2`.

---

## Tests

```bash
.\gradlew.bat test
```

38 Tests, alle grün:

![Testergebnisse](docs/screenshots/tests.png)

| Testklasse | Art |
|---|---|
| `FloodMonitorGrpcTest` | gRPC-Integrationstests über **generierte Stubs**, In-Process-Server und -Channel (`grpc-inprocess`), inklusive Interceptor |
| `GrpcMapperTest` | Mapping Domäne ↔ Protobuf |
| `WarningLevelServiceTest` | Warnstufen und Grenzwerte mit fester Uhr |
| `FloodMonitorApiTest` | REST-Tests aus der vorherigen Aufgabe |

**Kontrollierbar und nicht zufällig:** Der Simulator ist in allen Tests aus (`simulation.enabled=false`), der echte gRPC-Server ebenfalls (`grpc.server.enabled=false`). Testdaten werden in `@BeforeEach` fest angelegt. Eine **feste Uhr** (`Clock.fixed`, über `@TestConfiguration` mit `@Primary`) macht „veraltet" vorhersagbar. Für das Streaming liefert der Test neue Messwerte selbst über `MeasurementPublisher.publish()`, genau wie der Simulator.

| # | Anforderung aus der Angabe | Test |
|---|---|---|
| 1 | Alle Stationen abrufen | `listAllStations` |
| 2 | Existierende Station | `getExistingStation` |
| 3 | Unbekannte Station → `NOT_FOUND` | `unknownStationReturnsNotFound`, `subscribeToUnknownStationReturnsNotFound` |
| 4 | Aktuellster Messwert | `latestMeasurement` |
| 5 | Filter nach Zeitraum | `filterMeasurementsByTimePeriod` |
| 6 | `from` nach `to` abgelehnt | `fromAfterToIsRejected` |
| 7 | Fehlendes `isActive` ≠ `false` | `omittedIsActiveDiffersFromFalse` |
| 8 | `NORMAL`, `WARNING`, `CRITICAL` inkl. Grenzen | `warningLevelsAreCalculatedOnServer` + `WarningLevelServiceTest` |
| 9 | Standard-Limit und ungültige Limits | `defaultLimitAndLimitRange` |
| 10 | Leere Liste ohne Treffer | `emptyListWhenNothingMatches` |
| 11 | Mehrere neue Messwerte über das Abo | `subscriptionDeliversMultipleNewMeasurements` |
| 12 | Andere Stationen/Warnstufen ausgeschlossen | `subscriptionExcludesOtherStationsAndWarningLevels` |
| 13 | Abo nach Client-Abbruch entfernt | `subscriptionIsRemovedAfterClientCancellation` |
| 14 | `DEADLINE_EXCEEDED` bei verzögerter Anfrage | `deadlineExceededForDelayedStream` |
| 15 | Zeitstempel und Enums beim Mapping erhalten | `GrpcMapperTest` |
| – | Pflichtfeld fehlt → `INVALID_ARGUMENT` | `missingStationIdReturnsInvalidArgument` |
| – | Neues Feld `current_warning_level` | `stationContainsCurrentWarningLevel` |

Test 14: Das Abo wartet absichtlich auf Messwerte, die nie kommen. Die Deadline von 300 ms läuft ab, der Client bekommt `DEADLINE_EXCEEDED`, und der Test prüft zusätzlich, dass das Abo am Server aufgeräumt wurde.

---

## Vergleich mit der REST-Implementierung

| Aspekt | REST (GK7.1) | gRPC (GK7.2) |
|---|---|---|
| Vertrag | implizit, nachträglich mit OpenAPI dokumentiert | explizit in `flood_monitor.proto`, daraus wird Code generiert |
| Datenformat | JSON / XML (Text) | Protocol Buffers (binär, kompakt) |
| Transport | HTTP/1.1 | HTTP/2 (Multiplexing, Streams, Flow-Control) |
| Adressierung | Ressourcen + HTTP-Methoden (`GET /api/v1/stations/ST-001`) | Methodenaufrufe (`GetStation(station_id)`) |
| Client-Code | selbst geschrieben (jQuery, curl) | generierte Stubs, typsicher |
| Live-Daten | Polling alle 10 s im Webclient | Server-Streaming, Server pusht neue Werte |
| Fehler | HTTP-Statuscodes (404, 400, 406) | gRPC-Statuscodes (`NOT_FOUND`, `INVALID_ARGUMENT`) |
| Deadlines/Abbruch | nicht eingebaut (nur Client-Timeouts) | Teil des Protokolls, wird an den Server weitergegeben |
| Browser | direkt nutzbar | nicht direkt, braucht gRPC-Web + Proxy |
| Lesbarkeit / Debugging | im Browser und mit curl lesbar | braucht Tools wie grpcurl oder die `.proto` |
| Formatwahl | Content Negotiation (Accept-Header) | fest Protobuf |

**Fazit:** Für die Python-Anwendung, die laufend neue Messwerte braucht, ist gRPC besser geeignet. Der Server schickt neue Werte sofort, statt dass der Client alle 10 s nachfragt. Die Typen sind durch den Vertrag auf beiden Seiten gleich, und Deadlines und Abbrüche sind eingebaut. REST bleibt die bessere Wahl für den Browser-Client und für einfache, öffentlich lesbare Abfragen. Deshalb laufen in diesem Projekt **beide Schnittstellen parallel** mit derselben Logik.

---

## Reflexion

- **Gleiche Klassennamen:** Die generierten Klassen (`Station`, `Measurement`, `WarningLevel`) heißen gleich wie die Domänenklassen. Im Mapper habe ich die Protobuf-Klassen deshalb mit vollem Paketnamen geschrieben. Dadurch ist auch klar sichtbar, wo zwischen Domäne und Transport umgewandelt wird.
- **`from` als Feldname:** `from` ist in Python ein Schlüsselwort. Ich habe die Felder deshalb `from_time` und `to_time` genannt.
- **Presence:** Ohne `optional` in der `.proto` könnte der Server nicht unterscheiden, ob `is_active` fehlt oder `false` ist. Erst mit `optional` gibt es `hasIsActive()`.
- **Rote Methoden in IntelliJ:** Nach der Änderung an der `.proto` (neues Feld) war `setCurrentWarningLevel()` rot, weil der Code erst beim nächsten Build neu generiert wird. Nach `gradlew clean build` und Neuladen von Gradle war es behoben.
- **`UNAVAILABLE` beim Client:** Der Client meldete `UNAVAILABLE`, weil der Server im anderen Terminal nicht mehr lief. Nach dem Neustart funktionierte alles. Die Meldung ist damit gleichzeitig ein Beispiel für diesen Fehlercode.
- **Umlaute in der Windows-Konsole:** Die Log-Ausgabe „läuft" wurde in der Windows-Konsole falsch angezeigt (`l├╝uft`). Das ist nur ein Anzeigeproblem der Konsole.
- **Leere `.gitignore`:** Die `.gitignore` aus der REST-Aufgabe war leer, und `.DS_Store`-Dateien waren im Repository. Ich habe sie ergänzt (auch für generierte Python-Dateien und `.venv`) und die Dateien entfernt.
- **Zeit in Tests:** „Veraltet nach 5 Minuten" hängt von der aktuellen Zeit ab. Damit die Tests nie zufällig fehlschlagen, verwende ich eine zentrale `Clock`, die in Tests durch eine feste Uhr ersetzt wird.
- **Langsame Clients:** Ohne Begrenzung würde gRPC Nachrichten für einen hängenden Client unbegrenzt puffern. Deshalb wird nur bei `isReady()` gesendet, und der eigene Puffer ist auf 100 Einträge begrenzt.

---

## AI-Prompts

Für diese Aufgabe habe ich Claude (Anthropic) verwendet. Die wichtigsten Prompts waren:

| Nr. | Prompt (sinngemäß) | Verwendung |
|---|---|---|
| 1 | „Wo finde ich die Build-Ausgabe und die generierten Klassen?" | Schritt 2 |
| 2 | Helfe bei der Erstellung von `.proto`, Mapper, Fehlerbehandlung, gRPC-Service, Abo-Verwaltung und Server-Start | Schritte 2–6 |
| 3 | Erstellung des Python-Clients mit blockierendem und asynchronem Stub | Schritt 7 |
| 4 | Erstellung der gRPC-Integrationstests | Schritt 8 |
| 5 | Demonstration einer abwärtskompatiblen Vertragsänderung | Schritt 9 |


Den erzeugten Code habe ich in IntelliJ eingefügt, gebaut, ausgeführt und getestet. Die Ausgaben in dieser README stammen aus meinen eigenen Testläufen.
