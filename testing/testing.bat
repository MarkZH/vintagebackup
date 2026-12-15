@echo off

echo install testing dependencies
py -m pip install -U pip
py -m pip install -r testing\requirements.txt

echo ruff
py -m ruff check --config=testing\ruff.toml || exit /b

echo mypy
py -m mypy --strict . || exit /b

echo unittest
py -m unittest testing\test.py || exit /b
