## Agents

## Objective

* Upgrade project to be compatible with Celery 5
* Preserve compatibility with Celery 3 & 4
* Drop compatibility with Python <3.10 and Celery <3
* Replace unittest with pytest

## Tools

* use poetry for package management
* transform existing setup.py to pyproject.toml
* transform existing requirements/default.txt to pyproject.toml
* transform existing requirements/test.txt to pyproject.toml

## Code style

* use Ruff for linting, formatting and import sorting
* ensure code is type checked with mypy
* ensure docstring are present and in Google format

## Testing

* use pytest
* use tox for testing multiple python versions
* ensure tests are run with coverage
* ensure tests are fully isolated
* coverage objective is 100%