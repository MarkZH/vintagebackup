echo install testing dependencies
python3 -m pip install -U pip
python3 -m pip install -r testing/requirements.txt

echo ruff
python3 -m ruff check --config=testing/ruff.toml || exit 1

echo mypy
python3 -m mypy --strict . || exit 1

echo unittest
python3 -m unittest testing/test.py || exit 1
