"""Erzeugt die Python-Klassen und -Stubs aus src/main/proto/flood_monitor.proto."""
import sys
from importlib.resources import files
from pathlib import Path

from grpc_tools import protoc

CLIENT_DIR = Path(__file__).resolve().parent
PROTO_DIR = CLIENT_DIR.parent / "src" / "main" / "proto"
WELL_KNOWN_TYPES = files("grpc_tools") / "_proto"   # für google/protobuf/timestamp.proto

result = protoc.main([
    "grpc_tools.protoc",
    f"-I{PROTO_DIR}",
    f"-I{WELL_KNOWN_TYPES}",
    f"--python_out={CLIENT_DIR}",
    f"--pyi_out={CLIENT_DIR}",
    f"--grpc_python_out={CLIENT_DIR}",
    str(PROTO_DIR / "flood_monitor.proto"),
])
if result == 0:
    print("Stubs erzeugt: flood_monitor_pb2.py, flood_monitor_pb2_grpc.py")
sys.exit(result)