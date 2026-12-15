"""Kommandozeilen-Client für den Flood-Monitor-gRPC-Server.

Unary-Aufrufe:  blockierender Stub über einen synchronen Channel (grpc.insecure_channel)
Live-Abo:       asynchroner Stub über einen asyncio-Channel (grpc.aio.insecure_channel)
"""
import argparse
import asyncio
import os
import shlex
import sys
from datetime import datetime, timezone

import grpc
from google.protobuf.timestamp_pb2 import Timestamp

import flood_monitor_pb2 as pb
import flood_monitor_pb2_grpc as pb_grpc

DEFAULT_TARGET = os.environ.get("FLOOD_GRPC_TARGET", "localhost:9090")
DEFAULT_TIMEOUT = 5.0   # Sekunden, Deadline für Unary-Aufrufe
LEVELS = ["NORMAL", "WARNING", "CRITICAL", "UNKNOWN"]


# ---------- Umwandlung und Ausgabe ----------

def level_to_proto(name):
    return pb.WarningLevel.Value("WARNING_LEVEL_" + name)


def level_name(value):
    return pb.WarningLevel.Name(value).removeprefix("WARNING_LEVEL_")


def status_name(value):
    return pb.StationStatus.Name(value).removeprefix("STATION_STATUS_")


def to_timestamp(text):
    """'2026-12-15T10:00:00Z' oder '2026-12-15T11:00:00+01:00' -> Timestamp"""
    try:
        moment = datetime.fromisoformat(text.replace("Z", "+00:00"))
    except ValueError:
        raise argparse.ArgumentTypeError(f"Ungültiges Datum: {text} (Beispiel: 2026-12-15T10:00:00Z)")
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=timezone.utc)
    ts = Timestamp()
    ts.FromDatetime(moment)
    return ts


def format_time(ts):
    return ts.ToDatetime(tzinfo=timezone.utc).astimezone().strftime("%d.%m.%Y %H:%M:%S")


def print_station(s):
    print(f"{s.id:<7} {s.name:<24} {s.river:<8} aktiv={'ja' if s.is_active else 'nein':<4} "
          f"status={status_name(s.status):<11} "
          f"Grenzen {s.normal_water_level:.0f}/{s.warning_water_level:.0f}/{s.critical_water_level:.0f} cm")


MEASUREMENT_HEADER = (f"{'Station':<7}  {'Zeitpunkt':<19}  {'Wasserstand':>11}  {'Durchfluss':>13}  "
                      f"{'Niederschlag':>12}  {'Akku':>5}  {'Status':<11}  Warnstufe")


def print_measurement(m):
    print(f"{m.station_id:<7}  {format_time(m.timestamp):<19}  {m.water_level:>8.1f} cm  "
          f"{m.flow_rate:>8.1f} m³/s  {m.rainfall:>7.1f} mm/h  {m.battery_level:>3} %  "
          f"{status_name(m.status):<11}  {level_name(m.warning_level)}")


def print_error(e):
    print(f"Fehler [{e.code().name}]: {e.details()}", file=sys.stderr)


# ---------- Unary-Aufrufe (blockierender Stub, ein Channel für alle Aufrufe) ----------

class FloodClient:

    def __init__(self, target, timeout):
        self.channel = grpc.insecure_channel(target)
        self.stub = pb_grpc.FloodMonitorServiceStub(self.channel)
        self.timeout = timeout

    def close(self):
        self.channel.close()

    def stations(self, args):
        request = pb.ListStationsRequest()
        if args.river is not None:
            request.river = args.river
        if args.active is not None:                 # nicht gesetzt != false
            request.is_active = args.active == "true"
        if args.warning is not None:
            request.warning_level = level_to_proto(args.warning)
        response = self.stub.ListStations(request, timeout=self.timeout)
        for station in response.stations:
            print_station(station)
        print(f"{len(response.stations)} Station(en)")

    def station(self, args):
        station = self.stub.GetStation(pb.GetStationRequest(station_id=args.station_id), timeout=self.timeout)
        print_station(station)
        print(f"        Position: {station.location.latitude}, {station.location.longitude}")

    def latest(self, args):
        m = self.stub.GetLatestMeasurement(
            pb.GetLatestMeasurementRequest(station_id=args.station_id), timeout=self.timeout)
        print(MEASUREMENT_HEADER)
        print_measurement(m)

    def measurements(self, args):
        request = pb.ListMeasurementsRequest(station_id=args.station_id)
        if args.from_time is not None:
            request.from_time.CopyFrom(args.from_time)
        if args.to_time is not None:
            request.to_time.CopyFrom(args.to_time)
        if args.limit is not None:
            request.limit = args.limit
        if args.warning is not None:
            request.warning_level = level_to_proto(args.warning)
        response = self.stub.ListMeasurements(request, timeout=self.timeout)
        print(MEASUREMENT_HEADER)
        for m in response.measurements:
            print_measurement(m)
        print(f"{len(response.measurements)} Messwert(e)")

    def alerts(self, args):
        request = pb.ListAlertsRequest()
        if args.river is not None:
            request.river = args.river
        if args.warning is not None:
            request.warning_level = level_to_proto(args.warning)
        response = self.stub.ListAlerts(request, timeout=self.timeout)
        for a in response.alerts:
            print(f"{a.station_id:<7} {a.station_name:<24} {a.river:<8} {format_time(a.timestamp)}  "
                  f"{a.water_level:.1f} cm  {level_name(a.warning_level)}")
        print(f"{len(response.alerts)} aktive Warnung(en)")


# ---------- Live-Abo (asynchroner Stub) ----------

async def subscribe(target, args):
    request = pb.SubscribeMeasurementsRequest(station_id=args.station_id)
    if args.warning is not None:
        request.warning_level = level_to_proto(args.warning)

    async with grpc.aio.insecure_channel(target) as channel:
        stub = pb_grpc.FloodMonitorServiceStub(channel)
        # Deadline optional (--deadline), sonst läuft das Abo bis zum Abbruch
        call = stub.SubscribeMeasurements(request, timeout=args.deadline)
        print(f"Abo für {args.station_id} gestartet (Strg+C zum Beenden)")
        print(MEASUREMENT_HEADER)
        received = 0
        try:
            async for m in call:
                print_measurement(m)
                received += 1
                if args.count and received >= args.count:
                    call.cancel()   # expliziter Abbruch durch den Client
                    print(f"Abo nach {received} Messwert(en) beendet")
                    break
        except asyncio.CancelledError:
            call.cancel()
            print(f"\nAbo abgebrochen nach {received} Messwert(en)")
        except grpc.aio.AioRpcError as e:
            if e.code() == grpc.StatusCode.DEADLINE_EXCEEDED:
                print(f"Deadline abgelaufen, Abo beendet nach {received} Messwert(en)")
            else:
                print_error(e)


# ---------- Kommandozeile ----------

def build_parser():
    parser = argparse.ArgumentParser(description="Flood-Monitor gRPC-Client")
    parser.add_argument("--target", default=DEFAULT_TARGET, help="Serveradresse (Standard: %(default)s)")
    parser.add_argument("--timeout", type=float, default=DEFAULT_TIMEOUT,
                        help="Deadline für Unary-Aufrufe in Sekunden (Standard: %(default)s)")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("stations", help="Stationen auflisten")
    p.add_argument("--river")
    p.add_argument("--active", choices=["true", "false"])
    p.add_argument("--warning", choices=LEVELS)

    p = sub.add_parser("station", help="eine Station anzeigen")
    p.add_argument("station_id")

    p = sub.add_parser("latest", help="aktuellsten Messwert anzeigen")
    p.add_argument("station_id")

    p = sub.add_parser("measurements", help="historische Messwerte")
    p.add_argument("station_id")
    p.add_argument("--from", dest="from_time", type=to_timestamp)
    p.add_argument("--to", dest="to_time", type=to_timestamp)
    p.add_argument("--limit", type=int)
    p.add_argument("--warning", choices=LEVELS)

    p = sub.add_parser("alerts", help="aktuelle Warnungen")
    p.add_argument("--river")
    p.add_argument("--warning", choices=LEVELS)

    p = sub.add_parser("subscribe", help="Live-Messwerte abonnieren")
    p.add_argument("station_id")
    p.add_argument("--warning", choices=LEVELS)
    p.add_argument("--count", type=int, help="nach N Messwerten automatisch abbrechen")
    p.add_argument("--deadline", type=float, help="Deadline für das Abo in Sekunden")

    sub.add_parser("shell", help="interaktiver Modus (ein Channel für alle Befehle)")
    return parser


def run(client, target, args):
    if args.command == "subscribe":
        try:
            asyncio.run(subscribe(target, args))
        except KeyboardInterrupt:
            pass
    else:
        getattr(client, args.command)(args)


def shell(client, target, parser):
    print(f"Verbunden mit {target}. Befehle wie: stations --river Donau | latest ST-001 | exit")
    while True:
        try:
            line = input("flood> ").strip()
        except (EOFError, KeyboardInterrupt):
            print()
            break
        if line in ("exit", "quit"):
            break
        if not line:
            continue
        try:
            args = parser.parse_args(["--target", target, "--timeout", str(client.timeout)] + shlex.split(line))
            if args.command == "shell":
                continue
            run(client, target, args)
        except SystemExit:
            pass   # argparse-Fehler: Shell läuft weiter
        except grpc.RpcError as e:
            print_error(e)


def main():
    parser = build_parser()
    args = parser.parse_args()
    client = FloodClient(args.target, args.timeout)
    try:
        if args.command == "shell":
            shell(client, args.target, parser)
        else:
            run(client, args.target, args)
    except grpc.RpcError as e:
        print_error(e)
        sys.exit(1)
    finally:
        client.close()   # Channel sauber schließen


if __name__ == "__main__":
    main()