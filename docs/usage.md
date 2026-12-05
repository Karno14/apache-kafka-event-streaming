# Usage Guide

## Getting Started

1. Clone this repository
2. Create a virtual environment:
   ```bash
   conda create --name boilerplate python=3.11.11
   ```
3. Activate the virtual environment:
   - On Linux/Mac:
     ```bash
     conda activate boilerplate
     ```
   - On Windows:
     ```bash
     
     ```
4. Install dependencies:
   ```bash
   pip install -r requirements.txt   
   ```
5. Copy `.env.example` to `.env` and adjust values as needed:
   ```bash
   cp .env.example .env
   ```
6. Run the application:
   ```bash
   python -m src.main
   ```

## Running Tests

Run all tests with pytest:
```bash
pytest
```

Run tests with coverage:
```bash
pytest --cov=src tests/
```

## Configuration

The application supports two environments:
- Local Development (`dev`)
- Production (`prod`)

Set the environment using the `ENVIRONMENT` variable in your `.env` file.

Configuration files are now in YAML format:
- `config/config/local.yaml` for local development
- `config/config/prod.yaml` for production

## Jupyter Notebook Workflow

1. Start Jupyter Notebook:
   ```bash
   jupyter notebook
   ```
2. Open notebooks from the `notebooks/` directory
3. When you've developed logic you want to migrate to production:
   - Identify core logic that should be moved to `src/`
   - Create appropriate `.py` files in `src/`
   - Add proper error handling and logging
   - Add unit tests in `tests/`
   - Remove exploratory code and visualizations
   - Ensure code follows PEP 8 standards

## Creating a Shared Library

To create a shared library from this boilerplate:

1. Modify `setup.py` with your library details
2. Move reusable code to the `src/` directory
3. Package and distribute with:
   ```bash
   python -m build
   ```
4. Install in other projects with:
   ```bash
    pip install your-library-name
    ```

## Build Wheel (Artifact)

Build a wheel for CI/CD artifact storage:
```bash
python -m build --wheel
```

If the build isolation step cannot download dependencies (offline CI), use:
```bash
python -m build --wheel --no-isolation
```

Look for the wheel file in `dist/` directory.
```bash
python -m zipfile -l dist/boilerplate_python-0.1.0-py3-none-any.whl
```

Wheel output is created in `dist/`.

## Export requirements.txt
```sh
conda activate boilerplate
## FOR LINUX
pip list --format=freeze > requirements.txt
/repository/conda_env/miniconda3/envs/azure-metric/bin/pip install -r requirements.txt

## FOR WINDOWS
pip freeze | findstr /V "file:///" > C:\path\requirements_boilerplate.txt
```

## How to Run
```sh
python -m src.main --job-code SAMPLE_PUSH_ORDERS
```
