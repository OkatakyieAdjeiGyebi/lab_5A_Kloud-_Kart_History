#!/usr/bin/env python3
"""Open and execute the Spark UI walkthrough notebook in Jupyter."""
from __future__ import annotations

import argparse
import json
import os
import time
import urllib.parse
import urllib.request
from pathlib import Path

import nbformat
from jupyter_client import BlockingKernelClient
from jupyter_core.paths import jupyter_runtime_dir


def api(base_url: str, token: str, method: str, path: str, body=None):
    data = None if body is None else json.dumps(body).encode("utf-8")
    request = urllib.request.Request(
        base_url.rstrip("/") + path,
        data=data,
        method=method,
        headers={
            "Authorization": "token " + token,
            "Content-Type": "application/json",
        },
    )
    with urllib.request.urlopen(request, timeout=30) as response:
        raw = response.read()
        return json.loads(raw) if raw else None


def parse_args():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--notebook",
        default="work/spark_ui_walkthrough.ipynb",
        help="notebook path relative to the Jupyter root",
    )
    parser.add_argument(
        "--base-url",
        default=os.environ.get("JUPYTER_URL", "http://127.0.0.1:8888"),
        help="Jupyter server URL (default: JUPYTER_URL or local port 8888)",
    )
    parser.add_argument(
        "--jupyter-root",
        default=os.environ.get("JUPYTER_ROOT", "/home/jovyan"),
        help="filesystem root used by the Jupyter server",
    )
    parser.add_argument(
        "--replace-existing-session",
        action="store_true",
        help="delete existing sessions for this notebook before opening a new one",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    token = os.environ.get("JUPYTER_TOKEN")
    if not token:
        raise SystemExit("JUPYTER_TOKEN must be set in the environment")

    notebook_path = args.notebook.strip("/")
    if not notebook_path or ".." in Path(notebook_path).parts:
        raise SystemExit("--notebook must be a non-empty path beneath the Jupyter root")

    sessions = api(args.base_url, token, "GET", "/api/sessions")
    matching = [session for session in sessions if session.get("path") == notebook_path]
    if matching and not args.replace_existing_session:
        raise SystemExit(
            f"A session already exists for {notebook_path}; use "
            "--replace-existing-session to replace it"
        )
    for session in matching:
        api(args.base_url, token, "DELETE", "/api/sessions/" + session["id"])

    sessions = api(args.base_url, token, "GET", "/api/sessions")
    session = next(
        (item for item in sessions if item.get("path") == notebook_path), None
    )
    if session is None:
        session = api(args.base_url, token, "POST", "/api/sessions", {
            "path": notebook_path,
            "name": "Kloud Kart Spark UI walkthrough",
            "type": "notebook",
            "kernel": {"name": "python3"},
        })

    kernel_id = session["kernel"]["id"]
    connection_file = Path(jupyter_runtime_dir()) / f"kernel-{kernel_id}.json"
    for _ in range(60):
        if connection_file.exists():
            break
        time.sleep(0.5)
    if not connection_file.exists():
        raise FileNotFoundError(f"Kernel connection file not found for {kernel_id}")

    notebook_file = Path(args.jupyter_root) / notebook_path
    notebook = nbformat.reads(
        notebook_file.read_text(encoding="utf-8-sig"), as_version=4
    )
    for index, cell in enumerate(notebook.cells, start=1):
        if not cell.get("id"):
            cell["id"] = f"cell-{index}"

    client = BlockingKernelClient(connection_file=str(connection_file))
    client.load_connection_file()
    client.start_channels()
    try:
        client.wait_for_ready(timeout=90)
        execution_count = 0
        for cell in notebook.cells:
            if cell.cell_type != "code":
                continue
            execution_count += 1
            message_id = client.execute(
                cell.source, allow_stdin=False, stop_on_error=True
            )
            outputs = []
            while True:
                message = client.get_iopub_msg(timeout=300)
                if message.get("parent_header", {}).get("msg_id") != message_id:
                    continue
                kind = message["header"]["msg_type"]
                content = message["content"]
                if kind == "stream":
                    outputs.append({
                        "output_type": "stream",
                        "name": content["name"],
                        "text": content["text"],
                    })
                elif kind in ("display_data", "execute_result"):
                    output = {
                        "output_type": kind,
                        "data": content["data"],
                        "metadata": content.get("metadata", {}),
                    }
                    if kind == "execute_result":
                        output["execution_count"] = content.get(
                            "execution_count", execution_count
                        )
                    outputs.append(output)
                elif kind == "error":
                    outputs.append({
                        "output_type": "error",
                        "ename": content["ename"],
                        "evalue": content["evalue"],
                        "traceback": content["traceback"],
                    })
                elif kind == "status" and content.get("execution_state") == "idle":
                    break
            cell.execution_count = execution_count
            cell.outputs = outputs
            if any(output.get("output_type") == "error" for output in outputs):
                raise RuntimeError(
                    f"Notebook cell {execution_count} failed; inspect its output."
                )

        api(args.base_url, token, "PUT", "/api/contents/" + urllib.parse.quote(
            notebook_path, safe="/"
        ), {
            "type": "notebook",
            "format": "json",
            "content": notebook,
        })
    finally:
        client.stop_channels()

    print("Notebook session is running with Spark initialized.")
    print(f"Notebook: {args.jupyter_root.rstrip('/')}/{notebook_path}")
    print("Live Spark UI: http://localhost:4040")
    print("Completed-job History Server: http://localhost:18080")


if __name__ == "__main__":
    main()
