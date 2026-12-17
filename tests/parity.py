"""Writes tests/parity.json for tests/parity.html: each lead's score and reason as the chat sees them."""
import json, sys
from pathlib import Path
HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE.parent / 'api'))
import _gtm as G
out = {x['id']: [G.score(x), G.reason(x), list(G.swing(x) or [])] for x in G.LEADS}
out['_hot'] = [x['id'] for x, _ in G.find(stage='Hot')]
(HERE / 'parity.json').write_text(json.dumps(out, ensure_ascii=False), encoding='utf-8')
