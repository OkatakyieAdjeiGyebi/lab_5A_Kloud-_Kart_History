#!/usr/bin/env python3
"""Open the walkthrough notebook session and execute its Spark cells."""
import json
import os
import time
import urllib.request
from pathlib import Path

import nbformat
from jupyter_client import BlockingKernelClient
from jupyter_core.paths import jupyter_runtime_dir

BASE = 'http://127.0.0.1:8888'
TOKEN = os.environ['JUPYTER_TOKEN']
NOTEBOOK_PATH = 'work/spark_ui_walkthrough.ipynb'


def api(method, path, body=None):
    data = None if body is None else json.dumps(body).encode('utf-8')
    req = urllib.request.Request(
        BASE + path, data=data, method=method,
        headers={'Authorization': 'token ' + TOKEN,
                 'Content-Type': 'application/json'},
    )
    with urllib.request.urlopen(req, timeout=30) as response:
        raw = response.read()
        return json.loads(raw) if raw else None


# Remove the first attempt's session, which was attached to the root path.
sessions = api('GET', '/api/sessions')
for stale in sessions:
    if stale.get('path') == 'spark_ui_walkthrough.ipynb':
        api('DELETE', '/api/sessions/' + stale['id'])
        time.sleep(2)
sessions = api('GET', '/api/sessions')
session = next((s for s in sessions if s.get('path') == NOTEBOOK_PATH), None)
if session is None:
    session = api('POST', '/api/sessions', {
        'path': NOTEBOOK_PATH,
        'name': 'Kloud Kart Spark UI walkthrough',
        'type': 'notebook',
        'kernel': {'name': 'python3'},
    })
kernel_id = session['kernel']['id']
connection_file = Path(jupyter_runtime_dir()) / f'kernel-{kernel_id}.json'
for _ in range(60):
    if connection_file.exists():
        break
    time.sleep(0.5)
if not connection_file.exists():
    raise FileNotFoundError(f'Kernel connection file not found for {kernel_id}')

notebook_file = Path('/home/jovyan') / NOTEBOOK_PATH
notebook = nbformat.reads(notebook_file.read_text(encoding='utf-8-sig'), as_version=4)
for i, cell in enumerate(notebook.cells, start=1):
    if not cell.get('id'):
        cell['id'] = f'cell-{i}'
client = BlockingKernelClient(connection_file=str(connection_file))
client.load_connection_file()
client.start_channels()
client.wait_for_ready(timeout=90)

execution_count = 0
for cell in notebook.cells:
    if cell.cell_type != 'code':
        continue
    execution_count += 1
    msg_id = client.execute(cell.source, allow_stdin=False, stop_on_error=True)
    outputs = []
    while True:
        msg = client.get_iopub_msg(timeout=300)
        if msg.get('parent_header', {}).get('msg_id') != msg_id:
            continue
        kind = msg['header']['msg_type']
        content = msg['content']
        if kind == 'stream':
            outputs.append({'output_type': 'stream', 'name': content['name'],
                            'text': content['text']})
        elif kind in ('display_data', 'execute_result'):
            output = {'output_type': kind, 'data': content['data'],
                      'metadata': content.get('metadata', {})}
            if kind == 'execute_result':
                output['execution_count'] = content.get('execution_count', execution_count)
            outputs.append(output)
        elif kind == 'error':
            outputs.append({'output_type': 'error', 'ename': content['ename'],
                            'evalue': content['evalue'], 'traceback': content['traceback']})
        elif kind == 'status' and content.get('execution_state') == 'idle':
            break
    cell.execution_count = execution_count
    cell.outputs = outputs
    if any(output.get('output_type') == 'error' for output in outputs):
        raise RuntimeError(f'Notebook cell {execution_count} failed; see its saved output.')

api('PUT', '/api/contents/' + NOTEBOOK_PATH, {
    'type': 'notebook', 'format': 'json', 'content': notebook,
})
client.stop_channels()
print('Notebook session is running with Spark initialized.')
print('Notebook: /home/jovyan/' + NOTEBOOK_PATH)
print('Live Spark UI: http://localhost:4040')
print('Completed-job History Server: http://localhost:18080')
