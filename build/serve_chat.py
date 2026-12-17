"""Preview the site with the chat on this computer:
uv run --no-project --python 3.12 --with-requirements requirements.txt --with uvicorn python build/serve_chat.py [port]
Without ANTHROPIC_API_KEY the chat says it is off and Ask answers from the site's own data."""
import os, sys
from pathlib import Path

import uvicorn
from starlette.staticfiles import StaticFiles

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / 'api'))
from index import app   # noqa: E402


class Fresh(StaticFiles):
    async def get_response(self, path, scope):
        r = await super().get_response(path, scope)
        r.headers['Cache-Control'] = 'no-store'
        return r


app.mount('/', Fresh(directory=ROOT, html=True))
if __name__ == '__main__':
    uvicorn.run(app, host='127.0.0.1', port=int(sys.argv[1]) if len(sys.argv) > 1 else 8791, log_level='warning')
