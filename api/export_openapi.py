import json
from pathlib import Path
from api.app import create_app


def main():
    path = Path(__file__).resolve().parents[1] / 'docs' / 'api' / 'openapi.json'
    path.write_text(json.dumps(create_app().openapi(), ensure_ascii=False, indent=2)+'\n', encoding='utf-8')


if __name__ == '__main__':
    main()
